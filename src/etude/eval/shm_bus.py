"""Shared-memory forwards over a private Unix control socket.

The game owns each arena and lends one aligned span per flight. The agent
maps announced segments and borrows read-only input views until forward returns.
Both endpoints use incremental, non-blocking reads and writes. Every read uses
recvmsg. The first byte of each frame is received separately, so a descriptor
belongs to exactly that frame, even when several frames are ready. Only a
segment frame carries a descriptor, sent once on the first successful write.
"""

from __future__ import annotations

import asyncio
import errno
import fcntl
import mmap
import os
import pickle
import socket
import struct
import sys
import time
from array import array as fd_array
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial
from math import prod
from multiprocessing.shared_memory import SharedMemory
from typing import TYPE_CHECKING, cast

from etude.checkpoints import CheckpointRef
from etude.errors import RetryRequested, explain
from etude.eval.agents import ForwardError, LoadFailure
from etude.eval.bus import (
    BusReport,
    Flight,
    ForwardCall,
    ForwardOutcome,
    Normalized,
    PackedCall,
    _BusClosed,
    _FlightBook,
    _numpy,
    normalize_outputs,
)
from etude.eval.resources import seconds_left

if TYPE_CHECKING:
    from numpy import ndarray


_ALIGNMENT = 64
_MIN_SEGMENT = 2 * 1024**2
_REFUSED = {errno.ENOMEM, errno.ENOSPC, errno.EFBIG, errno.ENOSYS, errno.EPERM}
_MAX_REPLY_PER_ROW = 8 * 1024**2
_MAX_RESERVATION = 64 * 1024**2

# Linux uapi/linux/fcntl.h defines these even when Python omits the constants.
_F_ADD_SEALS = 1024 + 9
_F_SEAL_SHRINK = 0x0002
_F_SEAL_GROW = 0x0004


def _align(size: int) -> int:
    return (size + _ALIGNMENT - 1) & -_ALIGNMENT


def _open_segment(size: int) -> int:
    if sys.platform == "darwin":
        shared = SharedMemory(create=True, size=size)
        try:
            shared.unlink()
            # CPython provides no public descriptor API for POSIX SharedMemory.
            return os.dup(shared._fd)  # type: ignore[attr-defined]
        finally:
            shared.close()
    if sys.platform != "linux":
        raise OSError(errno.ENOSYS, "anonymous shared memory is unavailable")
    fd = os.memfd_create("etude-eval", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        os.posix_fallocate(fd, 0, size)
        fcntl.fcntl(fd, _F_ADD_SEALS, _F_SEAL_SHRINK | _F_SEAL_GROW)
        return fd
    except BaseException:
        os.close(fd)
        raise


@dataclass(frozen=True)
class Span:
    segment: int
    offset: int
    size: int


@dataclass
class _Segment:
    fd: int
    mapping: mmap.mmap
    free: list[tuple[int, int]]
    announced: bool = False


class Arena:
    """The game-side owner of descriptors, mappings and free spans."""

    def __init__(self) -> None:
        self.segments: dict[int, _Segment] = {}
        self.live_bytes = 0

    def claim(self, size: int) -> Span:
        assert size > 0 and size == _align(size)
        for segment_id, segment in self.segments.items():
            for index, (start, end) in enumerate(segment.free):
                if end - start >= size:
                    if start + size == end:
                        del segment.free[index]
                    else:
                        segment.free[index] = (start + size, end)
                    self.live_bytes += size
                    return Span(segment_id, start, size)
        segment_id = len(self.segments) + 1
        capacity = max(_MIN_SEGMENT, 1 << (2 * (self.live_bytes + size) - 1).bit_length())
        fd = _open_segment(capacity)
        try:
            mapping = mmap.mmap(fd, capacity)
        except BaseException:
            os.close(fd)
            raise
        self.segments[segment_id] = _Segment(fd, mapping, [(size, capacity)])
        self.live_bytes += size
        return Span(segment_id, 0, size)

    def release(self, span: Span) -> None:
        self.live_bytes -= span.size
        free = self.segments[span.segment].free
        start, end = span.offset, span.offset + span.size
        index = 0
        while index < len(free) and free[index][0] < start:
            index += 1
        if index and free[index - 1][1] == start:
            index -= 1
            start, _ = free.pop(index)
        if index < len(free) and free[index][0] == end:
            _, end = free.pop(index)
        free.insert(index, (start, end))

    def close(self) -> None:
        for segment in self.segments.values():
            os.close(segment.fd)
        self.segments.clear()


# Control frames have a byte tag, length, and routing fields independent of
# the value codec. Segment frames use the ID field for the segment number.
_SEGMENT, _CALL, _REPLY, _ERROR = range(1, 5)
_HEADER = struct.Struct("!BQQI")  # tag, body length, id, key length
_SIZE = struct.Struct("!Q")
_REQUEST = struct.Struct("!QIQQQQ")  # rows, bind bytes, segment, input start, reply start, capacity
_REPLY_INFO = struct.Struct("!QQB")  # padded size needed, shared bytes written, overflow
_IO_BYTES = 64 * 1024
_IO_READS = 128
_FD_SIZE = fd_array("i").itemsize


@dataclass(frozen=True)
class _Frame:
    tag: int
    id: int
    key: str
    body: bytes
    fd: int | None


def _frame(tag: int, id: int, key: str, *body: bytes) -> bytes:
    encoded_key = key.encode()
    size = len(encoded_key) + sum(map(len, body))
    return b"".join((_HEADER.pack(tag, size, id, len(encoded_key)), encoded_key, *body))


@dataclass
class _Write:
    data: bytes
    fd: int | None
    offset: int = 0


class _Channel:
    """One connection's partial frame, descriptor and queued writes."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.sock.setblocking(False)
        self._incoming = bytearray()
        self._expected = _HEADER.size
        self._fd: int | None = None
        self._outgoing: deque[_Write] = deque()
        self.queued_bytes = 0
        self.wire_bytes = 0

    def queue(self, data: bytes, fd: int | None = None) -> None:
        self._outgoing.append(_Write(data, fd))
        self.queued_bytes += len(data)

    def write(self) -> None:
        budget = _IO_BYTES
        while self._outgoing and budget:
            item = self._outgoing[0]
            view = memoryview(item.data)[item.offset : item.offset + budget]
            try:
                if item.fd is None:
                    size = self.sock.send(view)
                else:
                    size = self.sock.sendmsg(
                        [view], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, fd_array("i", [item.fd]))]
                    )
            except BlockingIOError:
                return
            if not size:
                raise EOFError("peer closed during write")
            item.fd = None
            item.offset += size
            budget -= size
            self.queued_bytes -= size
            self.wire_bytes += size
            if item.offset == len(item.data):
                self._outgoing.popleft()

    def _read(self, size: int, *, first: bool) -> bytes:
        data, ancillary, flags, _ = self.sock.recvmsg(size, socket.CMSG_SPACE(_FD_SIZE))
        self.wire_bytes += len(data)
        fds = fd_array("i")
        for level, kind, raw in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                fds.frombytes(raw[: len(raw) - len(raw) % _FD_SIZE])
        try:
            if flags & socket.MSG_CTRUNC:
                raise ValueError("truncated forward descriptor")
            expected = int(first and bool(data) and data[0] == _SEGMENT)
            if len(fds) != expected:
                raise ValueError("unexpected forward descriptor count")
            if fds:
                os.set_inheritable(fds[0], False)
                self._fd = fds.pop()
        finally:
            for fd in fds:
                os.close(fd)
        if not data:
            raise EOFError("forward peer closed")
        return data

    def read(self, receive: Callable[[_Frame], None]) -> None:
        budget = _IO_BYTES
        for _ in range(_IO_READS):
            if not budget:
                return
            first = not self._incoming
            remaining = self._expected - len(self._incoming)
            try:
                data = self._read(1 if first else min(remaining, budget), first=first)
            except BlockingIOError:
                return
            self._incoming.extend(data)
            budget -= len(data)
            if len(self._incoming) != self._expected:
                continue
            tag, length, id, key_size = _HEADER.unpack_from(self._incoming)
            if key_size > length:
                raise ValueError("forward key exceeds frame")
            self._expected = _HEADER.size + length
            if len(self._incoming) != self._expected:
                continue
            end = _HEADER.size + key_size
            fd, self._fd = self._fd, None
            try:
                frame = _Frame(
                    tag,
                    id,
                    str(self._incoming[_HEADER.size : end], "utf-8"),
                    bytes(memoryview(self._incoming)[end:]),
                    fd,
                )
                self._incoming.clear()
                self._expected = _HEADER.size
                receive(frame)
            finally:
                if fd is not None:
                    os.close(fd)

    def close(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None
        self._outgoing.clear()
        self._incoming.clear()
        self.queued_bytes = 0
        self.sock.close()


_TYPED = b"A"
_SHARED_PICKLE = b"P"
_INLINE_PICKLE = b"I"
_ARRAY = struct.Struct("!BB")  # dtype length, rank
_PICKLE = struct.Struct("!II")  # buffer count, pickle length


@dataclass(frozen=True)
class _Payload:
    """Typed descriptors or one protocol-5 pickle, and buffers awaiting placement."""

    control: bytes
    buffers: Sequence[ndarray | memoryview]
    size: int
    nbytes: int

    def write(self, mapping: mmap.mmap, start: int) -> None:
        for source in self.buffers:
            if isinstance(source, memoryview):
                mapping[start : start + source.nbytes] = source
            else:
                np = _numpy()
                assert np is not None
                target = np.ndarray(source.shape, dtype=source.dtype, buffer=mapping, offset=start)
                np.copyto(target, source)
            start += _align(source.nbytes)

    def inline(self) -> bytes:
        if self.control.startswith(_TYPED):
            return _inline_pickle(list(self.buffers))
        return b"".join((_INLINE_PICKLE, self.control[1:], *self.buffers))


def _inline_pickle(values: object) -> bytes:
    body = pickle.dumps(values, protocol=5)
    return _INLINE_PICKLE + _PICKLE.pack(0, len(body)) + body


def _stage(values: list[object]) -> _Payload:
    np = _numpy()
    if (
        np is not None
        and values
        and all(
            type(item) is np.ndarray
            and cast("ndarray", item).dtype.kind in "biufc"
            and cast("ndarray", item).dtype.metadata is None
            for item in values
        )
    ):
        arrays = cast("list[ndarray]", values)
        table = [_TYPED]
        for value in arrays:
            dtype = value.dtype.str.encode("ascii")
            table.extend((_ARRAY.pack(len(dtype), value.ndim), dtype))
            table.extend(_SIZE.pack(dim) for dim in value.shape)
        control = b"".join(table)
        buffers: Sequence[ndarray | memoryview] = arrays
    else:
        views: list[memoryview] = []

        def collect(buffer: pickle.PickleBuffer) -> None:
            views.append(buffer.raw())

        body = pickle.dumps(values, protocol=5, buffer_callback=collect)
        control = b"".join(
            (
                _SHARED_PICKLE,
                _PICKLE.pack(len(views), len(body)),
                *(_SIZE.pack(view.nbytes) for view in views),
                body,
            )
        )
        buffers = views
    return _Payload(
        control,
        buffers,
        sum(_align(value.nbytes) for value in buffers),
        sum(value.nbytes for value in buffers),
    )


@dataclass(frozen=True)
class _Region:
    mapping: mmap.mmap | None = None
    start: int = 0
    end: int = 0

    def __post_init__(self) -> None:
        extent = len(self.mapping) if self.mapping is not None else 0
        if not 0 <= self.start <= self.end <= extent or any(
            offset % _ALIGNMENT for offset in (self.start, self.end)
        ):
            raise ValueError("invalid forward span")

    def read(self, offset: int, size: int) -> memoryview:
        if not self.start <= offset <= offset + size <= self.end:
            raise ValueError("forward buffer exceeds its span")
        if self.mapping is None:
            return memoryview(b"")
        # frombuffer holds an exported view, so retained arrays keep the mmap alive.
        return memoryview(self.mapping)[offset : offset + size].toreadonly()


def _unpack(
    control: bytes, region: _Region = _Region(), *, own_buffers: bool = False
) -> list[object]:
    tag = control[:1]
    if tag == _TYPED:
        # An array can first appear in a reply from the model.
        import numpy as np  # noqa: PLC0415

        values: list[object] = []
        offset = region.start
        pos = 1
        while pos < len(control):
            dtype_size, rank = _ARRAY.unpack_from(control, pos)
            pos += _ARRAY.size
            end = pos + dtype_size
            if not dtype_size or end + rank * _SIZE.size > len(control):
                raise ValueError("truncated forward array descriptor")
            dtype = np.dtype(control[pos:end].decode("ascii"))
            if dtype.kind not in "biufc" or dtype.itemsize <= 0 or dtype.metadata is not None:
                raise ValueError("invalid typed forward dtype")
            shape = tuple(
                _SIZE.unpack_from(control, end + axis * _SIZE.size)[0] for axis in range(rank)
            )
            count = prod(shape)
            size = dtype.itemsize * count
            if any(dim > sys.maxsize for dim in shape) or size > sys.maxsize:
                raise ValueError("forward array shape is too large")
            values.append(np.frombuffer(region.read(offset, size), dtype=dtype).reshape(shape))
            offset += _align(size)
            pos = end + rank * _SIZE.size
        return values
    if tag not in (_INLINE_PICKLE, _SHARED_PICKLE):
        raise ValueError("unknown forward payload layout")
    count, body_size = _PICKLE.unpack_from(control, 1)
    start = 1 + _PICKLE.size + count * _SIZE.size
    end = start + body_size
    if end > len(control):
        raise ValueError("truncated forward pickle")
    source = memoryview(control)
    buffers: list[memoryview] = []
    offset = end if tag == _INLINE_PICKLE else region.start
    for (size,) in _SIZE.iter_unpack(source[1 + _PICKLE.size : start]):
        if tag == _INLINE_PICKLE:
            if offset + size > len(source):
                raise ValueError("truncated inline forward buffer")
            buffers.append(source[offset : offset + size])
            offset += size
        else:
            borrowed = region.read(offset, size)
            # A value rebuilt by pickle may hide a view inside an opaque
            # object that the array normalizer cannot inspect.
            buffers.append(memoryview(bytearray(borrowed)) if own_buffers else borrowed)
            offset += _align(size)
    if (offset if tag == _INLINE_PICKLE else end) != len(control):
        raise ValueError("trailing bytes in forward pickle")
    result = pickle.loads(source[start:end], buffers=buffers)
    if not isinstance(result, list):
        raise ValueError("expected a list of forward values")
    return result


@dataclass(frozen=True)
class _Request:
    id: int
    checkpoint: CheckpointRef
    rows: int
    span: Span | None
    input_size: int
    refused: bool
    body: bytes


@dataclass(frozen=True)
class _Reservation:
    key: str
    rows: int
    region: _Region
    refused: bool


@dataclass(frozen=True)
class _ReceivedCall:
    id: int
    checkpoint: CheckpointRef
    rows: int
    inputs: list[object]
    reply: _Region

    def encode(self, id: int, outcome: ForwardOutcome) -> bytes:
        assert id == self.id
        if not isinstance(outcome.result, list):
            return _error_frame(id, outcome)
        payload = _stage(outcome.result)
        capacity = self.reply.end - self.reply.start
        if payload.size <= capacity:
            if self.reply.mapping is not None:
                payload.write(self.reply.mapping, self.reply.start)
            shared_bytes = payload.nbytes
            body = payload.control
        else:
            shared_bytes = 0
            body = payload.inline()
        return _frame(
            _REPLY,
            id,
            outcome.checkpoint,
            _REPLY_INFO.pack(payload.size, shared_bytes, 0 < capacity < payload.size),
            body,
        )


def _error_frame(id: int, outcome: ForwardOutcome) -> bytes:
    error = outcome.result
    assert isinstance(error, (ForwardError, RetryRequested))
    tag = (
        b"R"
        if isinstance(error, RetryRequested)
        else b"L"
        if isinstance(error, LoadFailure)
        else b"F"
    )
    return _frame(_ERROR, id, outcome.checkpoint, tag, str(error).encode("utf-8"))


class _Peer:
    """Agent-side bindings and mappings for one game connection."""

    def __init__(self, sock: socket.socket) -> None:
        self.channel = _Channel(sock)
        self.segments: dict[int, mmap.mmap] = {}
        self.checkpoints: dict[str, CheckpointRef] = {}

    def receive(self, frame: _Frame) -> _ReceivedCall | bytes | None:
        if frame.tag == _SEGMENT:
            if (
                frame.id in self.segments
                or not frame.id
                or frame.key
                or frame.fd is None
                or len(frame.body) != _SIZE.size
            ):
                raise ValueError("invalid forward segment announcement")
            (size,) = _SIZE.unpack(frame.body)
            if size <= 0 or os.fstat(frame.fd).st_size < size:
                raise ValueError("invalid forward segment extent")
            self.segments[frame.id] = mmap.mmap(frame.fd, size)
            return None
        if frame.tag != _CALL or not frame.id or not frame.key:
            raise ValueError("invalid forward request envelope")
        try:
            rows, bind_size, segment, start, reply_start, capacity = _REQUEST.unpack_from(
                frame.body
            )
            end = _REQUEST.size + bind_size
            if not rows or end >= len(frame.body):
                raise ValueError("invalid forward request metadata")
            # Validate the binding independently of the call. A failed author
            # unpickle must not invalidate later requests for the same key.
            if bind_size:
                binding = CheckpointRef.model_validate_json(frame.body[_REQUEST.size : end])
                if binding.key != frame.key or frame.key in self.checkpoints:
                    raise ValueError("invalid forward checkpoint binding")
                self.checkpoints[frame.key] = binding
            checkpoint = self.checkpoints[frame.key]
            mapping = self.segments[segment] if segment else None
            inputs = _unpack(frame.body[end:], _Region(mapping, start, reply_start))
            if not inputs:
                raise ValueError("forward request contains no inputs")
            reservation = _Region(mapping, reply_start, reply_start + capacity)
        except Exception as error:
            return _error_frame(
                frame.id,
                ForwardOutcome(
                    frame.key,
                    ForwardError(frame.key, f"agent request failed to decode: {explain(error)}"),
                ),
            )
        return _ReceivedCall(frame.id, checkpoint, rows, inputs, reservation)

    def close(self) -> None:
        self.channel.close()
        # A model may have retained a read-only array. Its exported view keeps
        # the mapping alive even after the transport releases its reference.
        self.segments.clear()


class ShmForwardBus:
    """Game-loop client. Only a verified reply or teardown releases a flight."""

    def __init__(self, sock: socket.socket) -> None:
        self._loop = asyncio.get_running_loop()
        self._channel = _Channel(sock)
        self._book = _FlightBook(ForwardError)
        self._arena = Arena()
        self._bound: set[str] = set()
        self._reply_per_row: dict[str, int] = {}
        self._pending: dict[int, _Reservation] = {}
        self.failure: Exception | None = None
        self._loop.add_reader(sock, self._read)

    @classmethod
    async def connect(cls, address: str) -> ShmForwardBus:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.setblocking(False)
        try:
            async with asyncio.timeout(seconds_left()):
                await asyncio.get_running_loop().sock_connect(sock, address)
            return cls(sock)
        except BaseException as error:
            sock.close()
            if isinstance(error, TimeoutError):
                raise RetryRequested("agent connection exceeded the evaluation deadline") from error
            if isinstance(error, OSError):
                raise RetryRequested("agent process is unavailable") from error
            raise

    @property
    def flight(self) -> Flight:
        return self._book.flight

    def bind(self, checkpoint: CheckpointRef) -> None:
        self._book.bind(checkpoint)

    def submit(self, calls: Sequence[ForwardCall]) -> list[asyncio.Future[list[object]]]:
        return self._book.submit(calls, self._pack, self._send)

    def _pack(
        self, id: int, checkpoint: CheckpointRef, inputs: Normalized, rows: int
    ) -> PackedCall[_Request]:
        payload = _stage(inputs.values)
        reply_size = min(_MAX_RESERVATION, self._reply_per_row.get(checkpoint.key, 0) * rows)
        size = payload.size + reply_size
        span = None
        refused = False
        if size:
            try:
                span = self._arena.claim(size)
            except OSError as error:
                if error.errno not in _REFUSED:
                    raise
                refused = True
        try:
            if span is None and size:
                body = payload.inline()
            else:
                body = payload.control
                if span is not None:
                    payload.write(self._arena.segments[span.segment].mapping, span.offset)
            return PackedCall(
                payload=_Request(
                    id, checkpoint, rows, span, payload.size if span else 0, refused, body
                ),
                arrays_copied=len(inputs.owned_ids),
                copied_bytes=inputs.copied_bytes,
                pickled_bytes=None if body.startswith(_TYPED) else len(body),
                shared_bytes=payload.nbytes if span else 0,
                release=None if span is None else partial(self._arena.release, span),
            )
        except BaseException:
            if span is not None:
                self._arena.release(span)
            raise

    def _send(self, requests: list[_Request]) -> None:
        try:
            for request in requests:
                self._queue(request)
            self._write()
        except Exception as error:
            self.failure = RuntimeError(f"game could not send forward: {explain(error)}")
            self._stop(self.failure)
        except BaseException:
            self._stop(_BusClosed())
            raise

    def _queue(self, request: _Request) -> None:
        span = request.span
        segment_id = start = 0
        reply = _Region()
        if span is not None:
            segment_id, start = span.segment, span.offset
            segment = self._arena.segments[segment_id]
            if not segment.announced:
                announcement = _frame(_SEGMENT, segment_id, "", _SIZE.pack(len(segment.mapping)))
                self._channel.queue(announcement, segment.fd)
                segment.announced = True
            reply = _Region(segment.mapping, start + request.input_size, start + span.size)
        key = request.checkpoint.key
        binding = b"" if key in self._bound else request.checkpoint.model_dump_json().encode()
        header = _REQUEST.pack(
            request.rows, len(binding), segment_id, start, reply.start, reply.end - reply.start
        )
        frame = _frame(_CALL, request.id, key, header, binding, request.body)
        self._bound.add(key)
        self._pending[request.id] = _Reservation(key, request.rows, reply, request.refused)
        self._channel.queue(frame)

    def _write(self) -> None:
        try:
            self._channel.write()
        except (OSError, EOFError):
            self._stop(RetryRequested("agent process exited before answering"))
            return
        if self._channel.queued_bytes:
            self._loop.add_writer(self._channel.sock, self._write)
        else:
            self._loop.remove_writer(self._channel.sock)

    def _read(self) -> None:
        try:
            self._channel.read(self._receive)
        except (OSError, EOFError):
            self._stop(RetryRequested("agent process exited before answering"))
        except Exception as error:
            self.failure = RuntimeError(f"game could not receive forward: {explain(error)}")
            self._stop(self.failure)

    def _receive(self, frame: _Frame) -> None:
        pending = self._pending.get(frame.id)
        if pending is None or pending.key != frame.key or frame.tag not in (_REPLY, _ERROR):
            raise ValueError("forward reply does not match an outstanding request")
        started = time.monotonic()
        size = shared_bytes = overflow = 0
        key = frame.key
        result: list[object] | ForwardError | RetryRequested
        try:
            if frame.tag == _ERROR:
                tag, message = frame.body[:1], frame.body[1:].decode("utf-8")
                if tag == b"R":
                    result = RetryRequested(message)
                elif tag == b"L":
                    result = LoadFailure(key, message)
                elif tag == b"F":
                    result = ForwardError(key, message)
                else:
                    raise ValueError("invalid forward error tag")
            else:
                size, shared_bytes, overflow = _REPLY_INFO.unpack_from(frame.body)
                result = normalize_outputs(
                    _unpack(frame.body[_REPLY_INFO.size :], pending.region, own_buffers=True),
                    copy_arrays=True,
                )
        except Exception as error:
            result = ForwardError(key, f"agent reply failed to decode: {explain(error)}")
        if size:
            per_row = _align((size + pending.rows - 1) // pending.rows)
            self._reply_per_row[key] = max(
                self._reply_per_row.get(key, 0), min(_MAX_REPLY_PER_ROW, per_row)
            )
        self._book.add_handoff(
            time.monotonic() - started,
            shared_bytes=shared_bytes,
            fallback=pending.refused or bool(overflow),
        )
        del self._pending[frame.id]
        self._book.deliver(frame.id, ForwardOutcome(key, result))

    def _stop(self, error: Exception) -> None:
        sock = self._channel.sock
        if sock.fileno() >= 0:
            self._loop.remove_reader(sock)
            self._loop.remove_writer(sock)
            self._channel.close()
        self._book.fail_all(error)
        self._pending.clear()
        self._arena.close()

    async def close(self) -> BusReport:
        self._stop(_BusClosed())
        return self.report()

    def report(self) -> BusReport:
        return self._book.report(wire_bytes=self._channel.wire_bytes)
