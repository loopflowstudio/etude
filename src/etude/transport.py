"""Streaming HTTP observation, also usable before client dependencies install.

Events describe bytes read by this process and bodies supplied to urllib, never
provider billing. The sink receives JSON for validation by the retaining owner.
"""

from __future__ import annotations

import io
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.client import HTTPResponse
from uuid import uuid4

from etude.deadline import call, remaining
from etude.errors import sanitize
from etude.storage_timeout import StorageUnavailable, socket_timeout
from etude.tls import describe_tls_error, open_http

_sink: ContextVar[Callable[[str], None] | None] = ContextVar("transfer_sink", default=None)
_diagnostics: ContextVar[Callable[[str, str], None] | None] = ContextVar(
    "storage_diagnostics", default=None
)
_context: ContextVar[dict[str, str]] = ContextVar("transfer_context", default={})
_size_bytes: ContextVar[int | None] = ContextVar("transfer_size_bytes", default=None)


@dataclass(frozen=True)
class HTTPReply:
    """One HTTP response, read whole: its status, body and lower-cased headers."""

    status: int
    body: bytes
    headers: dict[str, str] = field(default_factory=dict)


# Sends one request within the enclosing deadline. I/O failures raise OSError.
# TLS connection failures raise StorageUnavailable for storage requests and
# ProviderUnavailable for provider requests.
Send = Callable[[str, str, bytes | None, dict[str, str]], HTTPReply]


@contextmanager
def observe(sink: Callable[[str], None], *, fallback: bool = False) -> Iterator[None]:
    token = _sink.set((_sink.get() or sink) if fallback else sink)
    try:
        yield
    finally:
        _sink.reset(token)


@contextmanager
def log_diagnostics(sink: Callable[[str, str], None]) -> Iterator[None]:
    token = _diagnostics.set(sink)
    try:
        yield
    finally:
        _diagnostics.reset(token)


def diagnose(operation: str, message: str) -> None:
    sink = _diagnostics.get()
    if sink is not None:
        sink(operation, message)
    else:
        try:
            print(f"{operation}: {message}", file=sys.stderr)
        except (OSError, ValueError):
            pass


@contextmanager
def attribute(
    *,
    session: str | None = None,
    machine: str | None = None,
    run: str | None = None,
    attempt: str | None = None,
    purpose: str | None = None,
    transfer: str | None = None,
    key: str | None = None,
    sha256: str | None = None,
    size_bytes: int | None = None,
) -> Iterator[None]:
    fields = {
        "session": session,
        "machine": machine,
        "run": run,
        "attempt": attempt,
        "purpose": purpose,
        "transfer": transfer,
        "key": key,
        "sha256": sha256,
    }
    token = _context.set({**_context.get(), **{k: v for k, v in fields.items() if v is not None}})
    size = _size_bytes.set(_size_bytes.get() if size_bytes is None else size_bytes)
    try:
        yield
    finally:
        _size_bytes.reset(size)
        _context.reset(token)


def emit(
    method: str,
    url: str,
    *,
    received: int = 0,
    supplied: int = 0,
    status: int | None = None,
    request_id: str | None = None,
    range_start: int | None = None,
    elapsed: float = 0,
    completed: bool = False,
    reused: int = 0,
) -> None:
    if _sink.get() is None:
        return
    parts = urllib.parse.urlsplit(url)
    context = _context.get()
    event = {
        "id": uuid4().hex,
        "observed_at": datetime.now(UTC).isoformat(),
        "backend": sanitize(parts.hostname or "") + (f":{parts.port}" if parts.port else ""),
        "key": sanitize(context.get("key") or urllib.parse.unquote(parts.path)),
        "operation": method,
        "purpose": context.get("purpose", "control"),
        "session": context.get("session", os.environ.get("ETUDE_SESSION")),
        "machine": context.get("machine"),
        "run": context.get("run"),
        "attempt": context.get("attempt"),
        "transfer": context.get("transfer"),
        "sha256": context.get("sha256"),
        "size_bytes": _size_bytes.get(),
        "status": status,
        "request_id": request_id,
        "range_start": range_start,
        "received_bytes": received,
        "supplied_bytes": supplied,
        "elapsed_seconds": elapsed,
        "completed": completed,
        "reused_bytes": reused,
    }
    deliver(json.dumps(event, separators=(",", ":")))


def deliver(raw: str) -> None:
    """Hand one observation to this thread's retaining owner, if present."""
    sink = _sink.get()
    if sink is not None:
        sink(raw)


def send_http(
    method: str,
    url: str,
    body: bytes | None,
    headers: dict[str, str],
    *,
    proxy: bool = True,
    redirect: bool = False,
) -> HTTPReply:
    """Read incrementally, retaining partial counts even when a read fails.

    No URL, headers, response body or exception text enters an event. Upload
    counts mean supplied body bytes; urllib does not expose partial socket sends.
    """
    started = time.monotonic()
    status: int | None = None
    request_id: str | None = None
    received = 0
    complete = False

    def read() -> HTTPReply:
        nonlocal status, request_id, received
        outgoing = urllib.request.Request(
            url, data=body, headers={"User-Agent": "etude-sdk", **headers}, method=method
        )
        reply: HTTPResponse | urllib.error.HTTPError
        try:
            reply = open_http(
                outgoing,
                timeout=remaining(socket_timeout(len(body or b""))),
                redirect=redirect,
                proxy=proxy,
            )
        except urllib.error.HTTPError as error:
            reply = error
            status = error.code
        except ssl.SSLError as error:
            raise StorageUnavailable(describe_tls_error(error)) from None
        except urllib.error.URLError as error:
            if isinstance(error.reason, TimeoutError):
                raise TimeoutError("storage socket timed out") from None
            raise
        else:
            status = reply.status
        with reply:
            fields = {k.lower(): v for k, v in reply.headers.items()}
            request_id = fields.get("x-amz-request-id")
            _check_range(headers, status, fields)
            output = io.BytesIO()
            timeout = socket_timeout()
            while True:
                left = remaining(timeout)
                # HTTPResponse clears fp when the final bytes close its socket;
                # look it up on each read rather than retain a closed socket.
                raw = getattr(getattr(reply, "fp", None), "raw", None)
                connection = getattr(raw, "_sock", None)
                if connection is not None:
                    connection.settimeout(left)
                chunk = reply.read1(65536)
                if not chunk:
                    break
                received += len(chunk)
                output.write(chunk)
            length = fields.get("content-length")
            if (
                method != "HEAD"
                and status not in (204, 304)
                and length is not None
                and received != int(length)
            ):
                raise OSError("HTTP response ended before its declared length")
            return HTTPReply(status, output.getvalue(), fields)

    # Bound the complete read, but retain its observation on the invoking thread.
    # In particular, a SQLite sink must not run on the deadline worker thread.
    try:
        result = call(read)
        complete = True
        return result
    finally:
        emit(
            method,
            url,
            received=received,
            supplied=len(body or b""),
            status=status,
            request_id=request_id,
            range_start=_range_start(headers),
            elapsed=time.monotonic() - started,
            completed=complete,
        )


def _range_start(headers: Mapping[str, str]) -> int | None:
    """The first byte a single `Range: bytes=START-END` request asks for."""
    requested = headers.get("Range", headers.get("range"))
    if requested is None:
        return None
    start = requested.removeprefix("bytes=").partition("-")[0]
    return int(start) if start.isdigit() else None


def _check_range(headers: Mapping[str, str], status: int, fields: Mapping[str, str]) -> None:
    """Refuse an ignored or mismatched byte range before buffering its body."""
    requested = headers.get("Range", headers.get("range"))
    if requested is None or not 200 <= status < 300:
        return
    if status != 206:
        raise StorageUnavailable(f"range request refused (status {status})")
    start, _, end = requested.removeprefix("bytes=").partition("-")
    given = re.fullmatch(r"bytes (\d+)-(\d+)/(?:\d+|\*)", fields.get("content-range", ""))
    if given is None or int(given[1]) != int(start) or int(given[2]) < int(start):
        raise StorageUnavailable("download returned an unexpected range")
    if end and int(given[2]) > int(end):
        raise StorageUnavailable("download range is longer than requested")
    if fields.get("content-length") != str(int(given[2]) - int(start) + 1):
        raise StorageUnavailable("download range has the wrong length")
    match = headers.get("If-Match", headers.get("if-match"))
    if match is not None and fields.get("etag") != match:
        raise StorageUnavailable("download source identity changed")
