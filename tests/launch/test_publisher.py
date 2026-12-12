import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

from etude import publisher
from etude.block_file import tail_key
from etude.carriage import publication
from etude.launch.schemas import ConsoleTail, Finished
from etude.launch.worker.attempts import AttemptJournal, publish_attempt
from etude.publisher import AttemptPublisher
from etude.push import (
    MAX_FILE_BYTES,
    AttemptContext,
    AttemptObservation,
    ServerGrantTarget,
)
from etude.records import RESULT, RunCounters, RunOutcome, RunProgress, RunRecord, RunWriter, Tally


class _Receiver(ThreadingHTTPServer):
    """Record the attempts and evidence accepted by the three push routes."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.unavailable_finishes = 0
        self.offline = False
        self.superseded = False
        self.superseded_routes: list[str] = []
        self.observations: list[AttemptObservation] = []
        self.evidence: list[str] = []
        self.final_evidence: tuple[str, ...] = ()
        # Replies queued for a file or block index key before it is accepted.
        self.replies: dict[str, list[tuple[int, str]]] = {}
        self.posted: list[str] = []  # Every file and block index key posted, accepted or not.


class _Handler(BaseHTTPRequestHandler):
    server: _Receiver

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.server.superseded:
            self.server.superseded_routes.append(self.path)
            self.send_response(409)
            self.end_headers()
            self.wfile.write(b"superseded_attempt")
            return
        if self.path == "/api/attempts":
            observation = AttemptObservation.model_validate_json(body)
            closing_offline = observation.phase == "done" and self.server.unavailable_finishes > 0
            if closing_offline:
                self.server.unavailable_finishes -= 1
            if self.server.offline or closing_offline:
                self.send_response(503)
                self.end_headers()
                return
            self.server.observations.append(observation)
            if observation.phase == "done":
                self.server.final_evidence = tuple(self.server.evidence)
        elif self.path == "/api/files":
            key = self.headers["X-Etude-Key"]
            self.server.posted.append(key)
            if queued := self.server.replies.get(key):
                status, code = queued.pop(0) if len(queued) > 1 else queued[0]
                if status != 200:
                    self.send_response(status)
                    self.end_headers()
                    self.wfile.write(code.encode())
                    return
            self.server.evidence.append(key)
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        pass


@contextmanager
def _receiver() -> Iterator[_Receiver]:
    server = _Receiver()
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_successful_exit_follows_its_files_through_a_brief_receiver_outage(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    session = tmp_path / "sessions" / "s"
    journal = session / "attempts" / "a"
    journal.mkdir(parents=True)
    started = datetime.now(UTC)
    (journal / "claim").write_text(started.isoformat())
    address = "lab/coin@0"
    root = tmp_path / "track" / address
    root.mkdir(parents=True)
    (root / "run.json").write_text(RunRecord(id=address, experiment="lab").model_dump_json())
    writer = RunWriter(writer="0123456789ab", started_ms=1, host="local")
    (root / "outcome.json").write_text(
        RunOutcome(state="finished", counters=RunCounters(), writer=writer.writer).model_dump_json()
    )
    (journal / "finished.json").write_text(
        Finished(
            finished_at=started,
            outcome="succeeded",
            cause=None,
            clocks={},
            outputs=(),
            exit_code=0,
            writers=(writer,),
        ).model_dump_json()
    )
    with _receiver() as receiver:
        receiver.unavailable_finishes = 2
        ServerGrantTarget(
            origin=f"http://127.0.0.1:{receiver.server_port}",
            token="t",
            context=AttemptContext(
                machine="local", hardware=None, max_attempts=1, until=None, source=None, config=None
            ),
        ).place(session, "a")
        with publish_attempt(session, "a", address, threading.Event(), None):
            pass
        assert receiver.observations[-1].phase == "done"
        assert receiver.final_evidence == ("run.json", "outcome.json")
    assert capsys.readouterr().err.splitlines() == [
        "Etude Server: OSError: Etude Server returned HTTP 503"
    ]


def test_publisher_sends_sealed_evidence_through_linked_host_paths(tmp_path: Path) -> None:
    host = tmp_path / "host"
    host.mkdir()
    alias = tmp_path / "host-alias"
    alias.symlink_to(host, target_is_directory=True)
    track = tmp_path / "data"
    track.mkdir()
    (host / "track").symlink_to(track, target_is_directory=True)
    session = alias / "sessions" / "s"
    session.mkdir(parents=True)
    address = "lab/coin@0"
    with _receiver() as receiver:
        ServerGrantTarget(
            origin=f"http://127.0.0.1:{receiver.server_port}",
            token="t",
            context=AttemptContext(
                machine="local", hardware=None, max_attempts=1, until=None, source=None, config=None
            ),
        ).place(session, "a")

        journal = session / "attempts" / "a"
        journal.mkdir(parents=True)
        (journal / "claim").write_text(datetime.now(UTC).isoformat())
        root = track / address
        (root / "metrics").mkdir(parents=True)
        (root / "run.json").write_text(
            RunRecord(
                id=address, experiment="lab", kind="evaluation", members=("group/member",)
            ).model_dump_json()
        )
        block = tail_key(1, "0123456789ab")
        (root / block).write_bytes(b"sealed block")

        outside = tmp_path / "outside"
        (outside / "member").mkdir(parents=True)
        (outside / "member" / "run.json").write_text("must stay outside the view")
        (root / "group").symlink_to(outside, target_is_directory=True)
        (root / "environment.json").symlink_to(outside / "member" / "run.json")

        with publish_attempt(session, "a", address, threading.Event(), None):
            pass
        assert receiver.evidence == ["run.json", block]


def test_publisher_dates_progress_independently_of_heartbeats_and_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tick = 1.0

    def monotonic() -> float:
        return tick

    monkeypatch.setattr(publisher, "time", SimpleNamespace(monotonic=monotonic))
    journal = tmp_path / "attempts" / "a"
    outputs = journal / "outputs"
    outputs.mkdir(parents=True)
    result = outputs / RESULT
    context = AttemptContext(
        machine="local", hardware=None, max_attempts=1, until=None, source=None, config=None
    )
    with _receiver() as receiver:
        target = ServerGrantTarget(
            origin=f"http://127.0.0.1:{receiver.server_port}", token="t", context=context
        )
        journal_read = AttemptJournal(journal).read
        attempt = AttemptPublisher(tmp_path / "track", lambda: target, journal_read)

        def observe() -> None:
            attempt._observe(journal_read())

        observe()
        setup = receiver.observations[-1]
        assert setup.phase == "setting_up"
        assert setup.progress_idle_seconds is None
        (journal / "claim").write_text(datetime.now(UTC).isoformat())
        observe()
        claimed = receiver.observations[-1]
        assert claimed.phase == "running"
        assert claimed.progress_idle_seconds is None

        writer = RunWriter(writer="0123456789ab", started_ms=0, host="local")
        result.write_text(RunProgress(writers=(writer,)).model_dump_json())
        receiver.offline = True
        with pytest.raises(OSError, match="Etude Server returned HTTP 503"):
            observe()
        receiver.offline = False
        tick += 60
        observe()
        armed = receiver.observations[-1]
        assert armed.progress_idle_seconds == 60

        tick += 1
        observe()
        assert receiver.observations[-1] == armed
        tick += 60
        observe()
        heartbeat = receiver.observations[-1]
        assert heartbeat.producer_seq > armed.producer_seq
        assert heartbeat.progress_idle_seconds == 121
        (journal / "log").write_text("Still working\n")
        observe()
        console = receiver.observations[-1]
        assert console.console and console.console.body == "Still working\n"
        assert console.progress_idle_seconds == 121

        result.write_text(RunProgress(writers=(writer,), clocks={"steps": 1}).model_dump_json())
        observe()
        assert receiver.observations[-1].progress_idle_seconds == 0

        tick += 60
        tally = Tally(unit="matches", done=0, total=2)
        result.write_text(RunProgress(tally=tally).model_dump_json())
        observe()
        assert receiver.observations[-1].progress_idle_seconds == 0
        tick += 60
        result.write_text(
            RunProgress(tally=Tally(unit="matches", done=1, total=2)).model_dump_json()
        )
        observe()
        assert receiver.observations[-1].progress_idle_seconds == 0


def test_console_tail_drops_a_partial_first_line_and_keeps_the_final_line() -> None:
    tail = ConsoleTail()
    tail.write(b"first\n")
    first = tail.observation(complete=False)
    tail.skip_to(17)
    tail.write(b"partial ")
    tail.write(b"line\nready\nwork")
    live = tail.observation(complete=False)
    assert live.body == "ready\n" and live.gaps and not live.complete
    tail.write(b" done")
    final = tail.observation(complete=True)
    assert final.body == "ready\nwork done\n" and final.gaps and final.complete
    assert final.position == 17 + len(b"partial line\nready\nwork done")
    assert live.text_offset == final.text_offset == len(first.body) + 1


@pytest.mark.parametrize(("max_bytes", "body", "offset"), [(4, "x\n", 3), (None, "��\nx\n", 0)])
def test_console_byte_limit_counts_retained_text(
    max_bytes: int | None, body: str, offset: int
) -> None:
    tail = ConsoleTail(max_bytes=max_bytes)
    tail.write(b"\xff\xff\nx")
    seen = tail.observation(complete=True)
    assert seen.body == body and seen.position == 4
    assert seen.text_offset == offset
    assert seen.gaps == (max_bytes is not None)


def test_courier_waits_for_the_delivery_that_selected_the_new_outcome(tmp_path: Path) -> None:
    journal = tmp_path / "attempts" / "a"
    outputs = journal / "outputs"
    outputs.mkdir(parents=True)
    writer = RunWriter(writer="0123456789ab", started_ms=1, host="local")
    (outputs / RESULT).write_text(RunProgress(writers=(writer,)).model_dump_json())
    root = tmp_path / "track" / "lab/games@0"
    root.mkdir(parents=True)
    (root / "run.json").write_text(
        RunRecord(id="lab/games@0", experiment="lab", kind="evaluation").model_dump_json()
    )
    outcome = root / "outcome.json"
    outcome.write_text(
        RunOutcome(state="failed", counters=RunCounters(), writer="abcdef123456").model_dump_json()
    )
    before = publication(root, tail_seconds=0)
    outcome.write_text(
        RunOutcome(state="finished", counters=RunCounters(), writer=writer.writer).model_dump_json()
    )
    after = publication(root, tail_seconds=0)
    with _receiver() as receiver:
        target = ServerGrantTarget(
            origin=f"http://127.0.0.1:{receiver.server_port}",
            token="t",
            context=AttemptContext(
                machine="local", hardware=None, max_attempts=2, until=None, source=None, config=None
            ),
        )
        attempt = AttemptPublisher(root, lambda: target, AttemptJournal(journal).read, courier=True)
        assert attempt._publish(final=False) == (False, None)
        assert receiver.evidence == ["run.json"]
        assert attempt._publish(final=True) == (False, None)
        assert receiver.evidence == ["run.json"]
        attempt.delivered(before)
        assert attempt._publish(final=True) == (False, None)
        assert receiver.evidence == ["run.json"]
        attempt.delivered(after)
        assert attempt._publish(final=True) == (False, None)
        assert receiver.evidence == ["run.json", "outcome.json"]
        assert all(o.finished_at is None for o in receiver.observations)


def _evaluation(tmp_path: Path) -> tuple[Path, Path, ServerGrantTarget]:
    """A finished evaluation with one local block, ready to send from disk."""
    address = "lab/games@0"
    session = tmp_path / "sessions" / "s"
    journal = session / "attempts" / "a"
    journal.mkdir(parents=True)
    started = datetime.now(UTC)
    (journal / "claim").write_text(started.isoformat())
    (journal / "log").write_text("Scored\n")
    root = tmp_path / "track" / address
    block = root / "blocks" / "00000000000000000001.ab"
    block.mkdir(parents=True)
    (root / "run.json").write_text(
        RunRecord(id=address, experiment="lab", kind="evaluation").model_dump_json()
    )
    (block / "block.json").write_text("{}")
    (block / "scores.parquet").write_bytes(b"scores")
    writer = RunWriter(writer="0123456789ab", started_ms=1, host="local")
    (root / "outcome.json").write_text(
        RunOutcome(state="finished", counters=RunCounters(), writer=writer.writer).model_dump_json()
    )
    (journal / "finished.json").write_text(
        Finished(
            finished_at=started,
            outcome="succeeded",
            cause=None,
            clocks={},
            outputs=(),
            exit_code=0,
            writers=(writer,),
        ).model_dump_json()
    )
    target = ServerGrantTarget(
        origin="http://127.0.0.1:1",
        token="t",
        context=AttemptContext(
            machine="local", hardware=None, max_attempts=1, until=None, source=None, config=None
        ),
    )
    return session, root, target


def test_a_refused_evaluation_block_keeps_the_successful_exit_visible(tmp_path: Path) -> None:
    session, root, target = _evaluation(tmp_path)
    index = "blocks/00000000000000000001.ab/block.json"
    with _receiver() as receiver:
        receiver.replies[index] = [(409, "invalid_server_file")]
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        target.place(session, "a")
        with publish_attempt(session, "a", "lab/games@0", threading.Event(), None):
            pass
        final = receiver.observations[-1]
        assert final.phase == "done" and final.console and "Scored" in final.console.body
        assert final.outcome == "succeeded"
        assert receiver.posted.count(index) == 1 and index not in receiver.evidence
        assert "outcome.json" in receiver.evidence


def test_oversized_parquet_skips_only_its_block(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    session, root, target = _evaluation(tmp_path)
    folder = "blocks/00000000000000000001.ab"
    with (root / folder / "scores.parquet").open("wb") as table:
        table.truncate(MAX_FILE_BYTES + 1)
    second = root / "blocks" / "00000000000000000002.cd"
    second.mkdir()
    (second / "block.json").write_text("{}")
    (second / "scores.parquet").write_bytes(b"more scores")
    (second / "blobs.zip").write_bytes(b"pack")
    with _receiver() as receiver:
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        attempt = AttemptPublisher(
            root, lambda: target, AttemptJournal(session / "attempts" / "a").read
        )
        for _ in range(2):
            assert attempt._publish(final=True) == (False, None)
        assert [key for key in receiver.posted if key.startswith("blocks/")] == [
            "blocks/00000000000000000002.cd/scores.parquet",
            "blocks/00000000000000000002.cd/block.json",
        ]
        assert receiver.observations[-1].outcome == "succeeded"
        assert "outcome.json" in receiver.evidence
        diagnostic = capsys.readouterr().err
        assert diagnostic.count("file is 32.1 MiB (limit 32 MiB)") == 1
        assert f"{folder}/scores.parquet" in diagnostic

        (root / folder / "scores.parquet").write_bytes(b"replacement scores")
        assert attempt._publish(final=True) == (False, None)
        assert receiver.evidence[-2:] == [f"{folder}/scores.parquet", f"{folder}/block.json"]


def test_superseded_attempt_stops_publishing(tmp_path: Path) -> None:
    session, root, target = _evaluation(tmp_path)
    with _receiver() as receiver:
        receiver.superseded = True
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        target.place(session, "a")
        with publish_attempt(session, "a", "lab/games@0", threading.Event(), None):
            pass
        assert receiver.superseded_routes == ["/api/attempts"]
        assert not receiver.evidence and not receiver.observations


def test_an_evaluation_index_retries_when_the_server_needs_prerequisites(tmp_path: Path) -> None:
    session, root, target = _evaluation(tmp_path)
    index = "blocks/00000000000000000001.ab/block.json"
    with _receiver() as receiver:
        receiver.replies[index] = [(409, "server_block_prerequisites_pending"), (200, "")]
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        attempt = AttemptPublisher(
            root,
            lambda: target,
            AttemptJournal(session / "attempts" / "a").read,
        )
        assert attempt._publish(final=False) == (True, None)
        assert index not in receiver.evidence
        assert attempt._publish(final=False) == (False, None)
        assert index in receiver.evidence
