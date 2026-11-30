import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

from etude.carriage import publication
from etude.launch.schemas import Finished
from etude.launch.storage.files import RESULT
from etude.launch.worker import publisher
from etude.launch.worker.publisher import AttemptPublisher, EvidencePublisher, publish_attempt
from etude.observations import AttemptObservation, ViewContext, ViewGrantTarget
from etude.records import RunCounters, RunOutcome, RunProgress, RunRecord, RunWriter, Tally


class _Receiver(ThreadingHTTPServer):
    """A view that is restarting when the attempt ends: it refuses its first final observations."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.refused = 0
        self.offline = False
        self.observations: list[AttemptObservation] = []
        self.evidence: list[str] = []


class _Handler(BaseHTTPRequestHandler):
    server: _Receiver

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/api/observations":
            observation = AttemptObservation.model_validate_json(body)
            if self.server.offline or observation.phase == "done" and self.server.refused < 2:
                self.server.refused += 1
                self.send_response(503)
                self.end_headers()
                return
            self.server.observations.append(observation)
        else:
            self.server.evidence.append(self.headers["X-Etude-Key"])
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


def test_final_observation_survives_a_brief_receiver_outage(tmp_path: Path) -> None:
    session = tmp_path / "sessions" / "s"
    journal = session / "attempts" / "a"
    journal.mkdir(parents=True)
    (journal / "claim").write_text(datetime.now(UTC).isoformat())
    with _receiver() as receiver:
        context = ViewContext(
            machine="local", hardware=None, max_attempts=1, until=None, source=None, config=None
        )
        origin = f"http://127.0.0.1:{receiver.server_address[1]}"
        ViewGrantTarget(origin=origin, token="t", context=context).place(session, "a")
        with publish_attempt(session, "a", "lab/coin@0", threading.Event(), None):
            finished = Finished(
                finished_at=datetime.now(UTC),
                outcome="succeeded",
                cause=None,
                clocks={},
                outputs=(),
                exit_code=0,
            )
            (journal / "finished.json").write_text(finished.model_dump_json())
        assert receiver.observations[-1].phase == "done"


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
    context = ViewContext(
        machine="local", hardware=None, max_attempts=1, until=None, source=None, config=None
    )
    with _receiver() as receiver:
        target = ViewGrantTarget(
            origin=f"http://127.0.0.1:{receiver.server_port}", token="t", context=context
        )
        attempt = AttemptPublisher(
            EvidencePublisher(tmp_path / "track", target, journal),
            journal,
            threading.Event(),
            courier=False,
        )
        attempt._observe()
        setup = receiver.observations[-1]
        assert setup.phase == "setting_up"
        assert setup.progress_idle_seconds is None
        (journal / "claim").write_text(datetime.now(UTC).isoformat())
        attempt._observe()
        claimed = receiver.observations[-1]
        assert claimed.phase == "running"
        assert claimed.progress_idle_seconds is None

        writer = RunWriter(writer="0123456789ab", started_ms=0, host="local")
        result.write_text(RunProgress(writers=(writer,)).model_dump_json())
        receiver.offline = True
        with pytest.raises(HTTPException):
            attempt._observe()
        receiver.offline = False
        tick += 60
        attempt._observe()
        armed = receiver.observations[-1]
        assert armed.progress_idle_seconds == 60

        tick += 1
        attempt._observe()
        assert receiver.observations[-1] == armed
        attempt.heartbeat = 0
        attempt._observe()
        heartbeat = receiver.observations[-1]
        assert heartbeat.producer_seq > armed.producer_seq
        assert heartbeat.progress_idle_seconds == 61
        (journal / "log").write_text("Still working\n")
        attempt._observe()
        console = receiver.observations[-1]
        assert console.console and console.console.body == "Still working"
        assert console.progress_idle_seconds == 61

        result.write_text(RunProgress(writers=(writer,), clocks={"steps": 1}).model_dump_json())
        attempt._observe()
        assert receiver.observations[-1].progress_idle_seconds == 0

        tick += 60
        tally = Tally(unit="matches", done=0, total=2)
        result.write_text(RunProgress(tally=tally).model_dump_json())
        attempt._observe()
        assert receiver.observations[-1].progress_idle_seconds == 0
        tick += 60
        result.write_text(
            RunProgress(tally=Tally(unit="matches", done=1, total=2)).model_dump_json()
        )
        attempt._observe()
        assert receiver.observations[-1].progress_idle_seconds == 0


def test_bucketless_publisher_skips_evaluation_blocks(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = "lab/games@0"
    session = tmp_path / "sessions" / "s"
    journal = session / "attempts" / "a"
    journal.mkdir(parents=True)
    (journal / "claim").write_text(datetime.now(UTC).isoformat())
    block = tmp_path / "track" / run / "blocks" / "00000000000000000001.ab"
    block.mkdir(parents=True)
    (block / "block.json").write_text("{}")
    (block / "scores.parquet").write_bytes(b"scores")
    with _receiver() as receiver:
        origin = f"http://127.0.0.1:{receiver.server_port}"
        ViewGrantTarget(
            origin=origin,
            token="t",
            context=ViewContext(
                machine="ssh", hardware=None, max_attempts=1, until=None, source=None, config=None
            ),
        ).place(session, "a")
        with publish_attempt(session, "a", run, threading.Event(), None):
            pass
        assert [o.phase for o in receiver.observations] == ["running"] and not receiver.evidence
    assert capsys.readouterr().err.count("no storage root for evaluation blocks") == 1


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
        target = ViewGrantTarget(
            origin=f"http://127.0.0.1:{receiver.server_port}",
            token="t",
            context=ViewContext(
                machine="local", hardware=None, max_attempts=2, until=None, source=None, config=None
            ),
        )
        evidence = EvidencePublisher(root, target, journal)
        evidence.publish_evaluation(before, final=False)
        assert receiver.evidence == ["run.json"]
        evidence.publish_evaluation(after, final=True)
        assert receiver.evidence == ["run.json", "outcome.json"]
