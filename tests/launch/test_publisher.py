import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

from etude import publisher
from etude.block_file import tail_key
from etude.carriage import publication
from etude.launch.schemas import Finished
from etude.launch.worker.attempts import AttemptJournal, open_evidence, publish_attempt
from etude.observations import (
    AttemptContext,
    AttemptObservation,
    BlockObservation,
    ServerGrantTarget,
)
from etude.publisher import AttemptPublisher, EvidencePublisher
from etude.records import RESULT, RunCounters, RunOutcome, RunProgress, RunRecord, RunWriter, Tally


class _Receiver(ThreadingHTTPServer):
    """A view that is restarting when the attempt ends: it refuses its first final observations."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.refused = 0
        self.offline = False
        self.observations: list[AttemptObservation] = []
        self.evidence: list[str] = []
        self.final_evidence: tuple[str, ...] = ()
        # Replies queued for a file or block index key before it is accepted.
        self.replies: dict[str, list[tuple[int, str]]] = {}
        self.posted: list[str] = []  # Every file and block index key posted, accepted or not.
        self.blocks: list[BlockObservation] = []  # Every block posted, accepted or not.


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
            if observation.phase == "done":
                self.server.final_evidence = tuple(self.server.evidence)
        else:
            if self.path == "/api/observations/block":
                self.server.blocks.append(BlockObservation.model_validate_json(body))
            key = self.headers["X-Etude-Key"] or json.loads(body)["key"]
            self.server.posted.append(key)
            if queued := self.server.replies.get(key):
                status, code = queued.pop(0) if len(queued) > 1 else queued[0]
                if status != 200:
                    self.send_response(status)
                    self.end_headers()
                    self.wfile.write(code.encode())
                    return
            self.server.evidence.append(key)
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


def test_successful_exit_follows_its_files_through_a_brief_receiver_outage(tmp_path: Path) -> None:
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
        evidence = open_evidence(session, "a", address)
        assert evidence is not None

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

        assert AttemptPublisher(evidence, AttemptJournal(journal).read)._publish(final=False) == (
            False,
            None,
        )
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
        attempt = AttemptPublisher(
            EvidencePublisher(tmp_path / "track", lambda: target), journal_read
        )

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
        with pytest.raises(HTTPException):
            observe()
        receiver.offline = False
        tick += 60
        observe()
        armed = receiver.observations[-1]
        assert armed.progress_idle_seconds == 60

        tick += 1
        observe()
        assert receiver.observations[-1] == armed
        attempt.heartbeat = 0
        observe()
        heartbeat = receiver.observations[-1]
        assert heartbeat.producer_seq > armed.producer_seq
        assert heartbeat.progress_idle_seconds == 61
        (journal / "log").write_text("Still working\n")
        observe()
        console = receiver.observations[-1]
        assert console.console and console.console.body == "Still working"
        assert console.progress_idle_seconds == 61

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
        ServerGrantTarget(
            origin=origin,
            token="t",
            context=AttemptContext(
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
        target = ServerGrantTarget(
            origin=f"http://127.0.0.1:{receiver.server_port}",
            token="t",
            context=AttemptContext(
                machine="local", hardware=None, max_attempts=2, until=None, source=None, config=None
            ),
        )
        evidence = EvidencePublisher(root, lambda: target)
        attempt = AttemptPublisher(evidence, AttemptJournal(journal).read, courier=True)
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


def _evaluation(tmp_path: Path) -> tuple[Path, Path, ServerGrantTarget]:
    """A finished evaluation with one local block, published to a receiver with storage."""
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
        storage_root=(tmp_path / "bucket").as_uri(),
    )
    return session, root, target


def test_a_refused_evaluation_block_keeps_the_successful_exit_visible(tmp_path: Path) -> None:
    session, root, target = _evaluation(tmp_path)
    index = "blocks/00000000000000000001.ab/block.json"
    with _receiver() as receiver:
        receiver.replies[index] = [(409, "server_block_pack_mismatch")]
        receiver.refused = 2  # The view is not restarting.
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        evidence = EvidencePublisher(root, lambda: target)
        # Nothing is left in flight, so the publisher keeps its ordinary cadence.
        assert AttemptPublisher(evidence, AttemptJournal(session / "attempts" / "a").read)._publish(
            final=False
        ) == (False, None)
        target.place(session, "a")
        with publish_attempt(session, "a", "lab/games@0", threading.Event(), None):
            pass
        final = receiver.observations[-1]
        assert final.phase == "done" and final.console and "Scored" in final.console.body
        assert final.outcome == "succeeded" and final.delivery and final.delivery.selected
        assert [(gap.key, gap.refused) for gap in final.delivery.missing] == [(index, True)]
        assert "outcome.json" in receiver.evidence


@pytest.mark.parametrize("bad", ["refused", "empty"])
def test_a_bad_evaluation_object_holds_back_only_its_block(tmp_path: Path, bad: str) -> None:
    session, root, target = _evaluation(tmp_path)
    folder = "blocks/00000000000000000001.ab"
    if bad == "empty":
        (root / folder / "scores.parquet").write_bytes(b"")
    second = root / "blocks" / "00000000000000000002.cd"
    second.mkdir()
    (second / "block.json").write_text("{}")
    (second / "scores.parquet").write_bytes(b"more scores")
    (second / "blobs.zip").write_bytes(b"pack")
    with _receiver() as receiver:
        if bad == "refused":
            receiver.replies[folder + "/block.json"] = [(422, "server_block_objects_mismatch")]
        receiver.refused = 2  # The view is not restarting.
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        attempt = AttemptPublisher(
            EvidencePublisher(root, lambda: target),
            AttemptJournal(session / "attempts" / "a").read,
        )
        # Nothing is left in flight, so the publisher keeps its ordinary cadence.
        assert attempt._publish(final=True) == (False, None)
        assert (folder + "/block.json" in receiver.posted) == (bad == "refused")
        # One request carries the later block's index and both of its objects.
        later = [b for b in receiver.blocks if b.key.startswith("blocks/00000000000000000002")]
        assert [[o.key for o in b.objects] for b in later] == [
            [
                "blocks/00000000000000000002.cd/blobs.zip",
                "blocks/00000000000000000002.cd/scores.parquet",
            ]
        ]
        assert "outcome.json" in receiver.evidence
        final = receiver.observations[-1]
        assert final.phase == "done" and final.delivery and final.delivery.selected
        assert [(gap.key, gap.refused) for gap in final.delivery.missing] == [
            (folder + "/block.json", True)
        ]
        assert final.console and final.console.complete and "Scored" in final.console.body
        # A refused block is not sent again until its files change.
        posted = len(receiver.posted)
        assert attempt._publish(final=True) == (False, None)
        assert len(receiver.posted) == posted

        (root / folder / "scores.parquet").unlink()
        (root / folder / "scores.parquet").write_bytes(b"replacement scores")
        receiver.replies.clear()
        assert attempt._publish(final=True) == (False, None)
        assert receiver.evidence[-1] == folder + "/block.json"
        repaired = receiver.observations[-1].delivery
        assert repaired and repaired.selected and not repaired.missing


def test_superseded_attempt_finishes_sending_its_sealed_blocks(tmp_path: Path) -> None:
    session, root, target = _evaluation(tmp_path)
    index = "blocks/00000000000000000001.ab/block.json"
    with _receiver() as receiver:
        receiver.replies["run.json"] = [(409, "superseded_attempt")]
        receiver.replies[index] = [(409, "server_block_objects_undelivered"), (200, "")]
        receiver.refused = 2
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        target.place(session, "a")
        with publish_attempt(session, "a", "lab/games@0", threading.Event(), None):
            pass
        assert receiver.evidence == [index]
        assert "outcome.json" not in receiver.posted
        # The old publisher reports the gap and then its repair even after a replacement starts.
        receipts = [observation.delivery for observation in receiver.observations]
        assert any(
            receipt and [(gap.key, gap.refused) for gap in receipt.missing] == [(index, False)]
            for receipt in receipts
        )
        confirmation = receipts[-1]
        assert confirmation and confirmation.selected and not confirmation.missing


def test_an_evaluation_block_commits_once_its_objects_reach_storage(tmp_path: Path) -> None:
    session, root, target = _evaluation(tmp_path)
    index = "blocks/00000000000000000001.ab/block.json"
    with _receiver() as receiver:
        receiver.replies[index] = [(409, "server_block_objects_undelivered"), (200, "")]
        receiver.refused = 2  # The view is not restarting.
        target = target.model_copy(update={"origin": f"http://127.0.0.1:{receiver.server_port}"})
        attempt = AttemptPublisher(
            EvidencePublisher(root, lambda: target),
            AttemptJournal(session / "attempts" / "a").read,
        )
        assert attempt._publish(final=False) == (True, None)
        assert index not in receiver.evidence
        assert attempt._publish(final=False) == (False, None)
        assert index in receiver.evidence
