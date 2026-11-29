"""Log snapshots and plain-text views, independent of execution decisions."""

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import ClassVar, Self, cast

from etude.launch.logging import CLOSED, TRUNCATED, bound, parse_log_line
from etude.launch.records import Diagnostic, LogChunk, LogProducer, LogSnapshot, LogStream, Status
from etude.spec import Record


class ConsoleTail(Record):
    """The end of the CLI transcript sent with a live run observation."""

    max_lines: ClassVar[int] = 500
    body: str
    collected: datetime | None
    gaps: bool
    final_attempt: int | None

    @classmethod
    def from_snapshot(cls, snapshot: LogSnapshot, status: Status) -> Self:
        return cls(
            body="\n".join(render(snapshot).splitlines()[-cls.max_lines :]),
            collected=max((s.observed_at for s in snapshot.streams if s.observed_at), default=None),
            # An older stream can have a gap before the visible tail.
            gaps=any(s.truncated or not s.received or s.retrieval_error for s in snapshot.streams),
            final_attempt=status.attempts if status.done and snapshot.settled else None,
        )


def snapshot_stream(
    session: str, attempt: str | None, producer: str, raw: bytes | None, closed: bool
) -> LogStream:
    if producer not in {"bootstrap", "worker", "job"}:
        raise ValueError("unknown log producer")
    kept = bound(raw.decode(errors="replace") if raw is not None else "")
    opening, omitted, tail = kept.opening, kept.omitted, kept.tail
    # Captured child output may itself mention closure. Only the owning producer
    # can close this stream, using its own timestamped operational line.
    last = parse_log_line(tail.removesuffix("\n").rsplit("\n", 1)[-1])
    diagnostics: list[Diagnostic] = []
    chunks: list[LogChunk] = []
    for offset, body in ((0, opening), (len(opening) + omitted, tail)):
        if not body:
            continue
        if producer != "worker":
            chunks.append(LogChunk(offset=offset, text=body))
            continue
        start = position = 0
        for line in body.splitlines(keepends=True):
            diagnostic = None
            parsed = parse_log_line(line)
            if parsed is not None and parsed.operation == "diagnostic":
                try:
                    diagnostic = Diagnostic.model_validate_json(parsed.message)
                except ValueError:
                    pass  # a truncated record is explicitly incomplete evidence
            if diagnostic is not None:
                diagnostics.append(diagnostic)
                if position > start:
                    chunks.append(LogChunk(offset=offset + start, text=body[start:position]))
                start = position + len(line)
            position += len(line)
        if start < len(body):
            chunks.append(LogChunk(offset=offset + start, text=body[start:]))
    return LogStream(
        id=f"{session}/{attempt or producer}",
        diagnostics=tuple(diagnostics),
        producer=cast(LogProducer, producer),  # validated at this transport boundary above
        session=session,
        attempt=attempt,
        chunks=tuple(chunks),
        position=len(opening) + omitted + len(tail),
        received=raw is not None,
        observed_at=datetime.now(UTC) if raw is not None else None,
        complete=raw is not None
        and (
            closed
            or (
                producer != "job"
                and last is not None
                and (last.operation, last.message) == (producer, CLOSED)
            )
        ),
        truncated=omitted > 0 or TRUNCATED in opening + tail,
    )


def _render_diagnostic(diagnostic: Diagnostic) -> str:
    labels = " ".join(
        f"{name}={value}"
        for name, value in (
            ("launch", diagnostic.launch),
            ("session", diagnostic.session),
            ("attempt", diagnostic.attempt),
        )
        if value
    )
    return (
        f"{diagnostic.observed_at.isoformat()} {labels} "
        f"{diagnostic.operation}: {diagnostic.message}\n"
    )


def _render_stream_header(stream: LogStream) -> str:
    state = "collected final output" if stream.complete else "incomplete"
    if not stream.received:
        state = "output not received"
    elif not stream.text:
        state += "; silent producer" if stream.complete else "; no output yet"
    if stream.truncated:
        state += "; retention truncated"
    return (
        f"[{stream.producer} machine={stream.machine} session={stream.session} "
        f"attempt={stream.attempt or '-'}; {state}; collected={stream.observed_at}]\n"
    )


def render(snapshot: LogSnapshot, *, job_only: bool = False) -> str:
    lines: list[str] = []
    if not job_only:
        for launch in snapshot.launches:
            lines.append(f"launch {launch.id}: {snapshot.launch_state(launch)}\n")
        lines.extend(_render_diagnostic(diagnostic) for diagnostic in snapshot.diagnostics)
    for stream in snapshot.streams:
        if job_only and stream.producer != "job":
            continue
        lines.append(_render_stream_header(stream))
        lines.append(stream.text)
        if stream.retrieval_error:
            lines.append(f"\nretrieval failed: {stream.retrieval_error}\n")
    lines.append(
        f"[snapshot {'complete' if snapshot.complete else 'incomplete'}; observed={snapshot.observed_at.isoformat()}]\n"
    )
    return "".join(lines)


class LogCursor:
    """Positions in sanitized producer text; no cross-producer clock ordering."""

    def __init__(self) -> None:
        self._positions: dict[str, int] = {}
        self._diagnostics: set[str] = set()
        self._launches: dict[str, str] = {}
        self._states: dict[str, tuple[bool, bool, bool, str | None]] = {}

    def changes(self, stream: LogStream) -> Iterator[str]:
        """New retained text, with a marker for skipped output."""
        cursor = self._positions.get(stream.id, 0)
        for chunk in stream.chunks:
            if chunk.offset + len(chunk.text) <= cursor:
                continue
            if stream.truncated and chunk.offset > cursor:
                yield "\n[retention truncated; some output not received]\n"
            yield chunk.text[max(0, cursor - chunk.offset) :]
            cursor = chunk.offset + len(chunk.text)
        self._positions[stream.id] = max(cursor, stream.position)

    def render(self, snapshot: LogSnapshot, *, job_only: bool = False) -> str:
        output: list[str] = []
        if not job_only:
            for launch in snapshot.launches:
                launch_state = snapshot.launch_state(launch)
                if self._launches.get(launch.id) != launch_state:
                    output.append(f"launch {launch.id}: {launch_state}\n")
                    self._launches[launch.id] = launch_state
            fresh = tuple(d for d in snapshot.diagnostics if d.id not in self._diagnostics)
            output.extend(_render_diagnostic(diagnostic) for diagnostic in fresh)
            self._diagnostics.update(d.id for d in fresh)
        for stream in snapshot.streams:
            if job_only and stream.producer != "job":
                continue
            cursor = self._positions.get(stream.id, 0)
            end = stream.position
            state = (stream.received, stream.complete, stream.truncated, stream.retrieval_error)
            if end > cursor or self._states.get(stream.id) != state:
                output.append(_render_stream_header(stream))
                output.extend(self.changes(stream))
                if stream.retrieval_error:
                    output.append(f"retrieval failed: {stream.retrieval_error}\n")
            self._states[stream.id] = state
        return "".join(output)
