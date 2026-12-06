"""Durable diagnosis without consuming scientific identities or acquiring extra machines."""

from __future__ import annotations

import hashlib
import io
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.request import Request

import pytest

from etude.launch import logging
from etude.launch.environment import install
from etude.launch.logging import CLOSED, LIMIT, bound, bounded
from etude.launch.logs import LogCursor, render, snapshot_stream
from etude.launch.provisioner.providers import bootstrap
from etude.launch.provisioner.providers.package import program_archive
from etude.launch.provisioner.providers.runpod import pod
from etude.launch.records import Diagnostic, LogSnapshot, LogStream
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import (
    OUTBOX_PATH,
    Outbox,
    Packet,
    StorageDelivery,
)
from etude.launch.storage.files import write
from etude.launch.worker import courier as courier_module
from etude.launch.worker.courier import Courier
from etude.spec import RunRequest
from etude.transport import HTTPReply
from tests.launch.counting import Counting, Counts, job_text
from tests.launch.fake import bench, open_store, submit
from tests.launch.test_scheduler import job
from tests.launch.test_source import repository  # noqa: F401


def test_all_attempts_retained_after_cleanup_and_storage_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b = bench()
    (run,) = submit(b.scheduler, job(), rent="l4")
    cursor = LogCursor()
    snapshots = [b.scheduler.logs(refresh=True, run=run)]
    followed = [cursor.render(snapshots[-1])]
    assert not snapshots[-1].complete and not snapshots[-1].streams
    b.scheduler.tick()
    snapshots.append(b.scheduler.logs(refresh=True, run=run))
    followed.append(cursor.render(snapshots[-1]))
    b.run(1)
    assert b.scheduler.read(run).phase == "running"
    snapshots.append(b.scheduler.logs(refresh=True, run=run))
    followed.append(cursor.render(snapshots[-1]))
    b.service.kill(b.scheduler.attempts(run)[0].session)
    b.run(1)
    snapshots.append(b.scheduler.logs(refresh=True, run=run))
    followed.append(cursor.render(snapshots[-1]))
    b.run(700)
    assert len(b.scheduler.attempts(run)) == 2
    before = b.scheduler.logs(refresh=True, run=run)
    snapshots.append(before)
    followed.append(cursor.render(before))
    assert before.complete
    assert len([s for s in before.streams if s.producer == "job"]) == 2
    store = open_store(b.url)
    scheduler = Scheduler(store, {"runpod": lambda held: b.service}, clock=b.clock)

    def unavailable(*args: object, **kwargs: object) -> LogStream:
        raise OSError("storage denied")

    monkeypatch.setattr(b.service, "logs", unavailable)
    after = scheduler.logs(refresh=True, run=run)
    snapshots.append(after)
    followed.append(cursor.render(after))
    assert job_text(after) == job_text(before)
    assert "machine deletion confirmed" in render(after)
    for previous, current in zip(snapshots, snapshots[1:]):
        assert {d.id for d in previous.diagnostics} <= {d.id for d in current.diagnostics}
        for old in previous.streams:
            new = next(stream for stream in current.streams if stream.id == old.id)
            assert new.text.startswith(old.text)
    for attempt in scheduler.attempts(run):
        assert "".join(followed).count(f"log of {attempt.id}") == 1
    assert followed[-1] == ""
    assert b.service.creates == 2


def test_missing_and_silent_streams_render_distinct_states() -> None:
    missing = snapshot_stream("s", "a", "job", None, False)
    silent = snapshot_stream("s", "a", "job", b"", False)
    final = snapshot_stream("s", "a", "job", b"", True)
    assert not missing.received and not missing.complete
    assert silent.received and not silent.complete and silent.text == ""
    assert final.received and final.complete and final.text == ""
    cursor = LogCursor()
    for stream, state in (
        (missing, "output not received"),
        (silent, "no output yet"),
        (final, "silent producer"),
    ):
        snapshot = LogSnapshot(observed_at=datetime.now(UTC), streams=(stream,))
        for text in (render(snapshot), cursor.render(snapshot)):
            assert state in text and "session=s" in text
            assert f"collected={stream.observed_at}" in text
        assert cursor.render(snapshot) == ""


@pytest.mark.parametrize("timeout", [False, True])
def test_installer_retains_sanitized_stderr_and_original_exception(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    timeout: bool,
) -> None:
    log = tmp_path / "bootstrap.log"
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.setenv("ETUDE_LOG_PATH", str(log))
    monkeypatch.setenv("FIXTURE_TOKEN", "fixture-sensitive-value")
    uv = tmp_path / "uv"
    uv.write_text(
        "#!/bin/sh\necho 'download failed: fixture-sensitive-value https://host/?signature=secret' >&2\n"
        + ("sleep 30\n" if timeout else "exit 17\n")
    )
    uv.chmod(0o700)
    monkeypatch.setattr("shutil.which", lambda name: str(uv))
    monkeypatch.setenv(
        "ETUDE_STARTUP_DEADLINE", (datetime.now(UTC) + timedelta(seconds=600)).isoformat()
    )
    elapsed = 0.0
    original_write = logging.Console.write

    def collect(self: logging.Console, body: bytes, *, final: bool = False) -> None:
        nonlocal elapsed
        original_write(self, body, final=final)
        if timeout and b"download failed" in body:
            elapsed = 601

    monkeypatch.setattr("etude.launch.environment.time.monotonic", lambda: elapsed)
    monkeypatch.setattr(logging.Console, "write", collect)
    with pytest.raises(TimeoutError if timeout else subprocess.CalledProcessError):
        install(program_archive())
    text = log.read_text()
    assert "download failed" in text and "[redacted]" in text
    assert "fixture-sensitive-value" not in text and "signature=secret" not in text
    assert ("startup deadline reached" if timeout else "17") in text


def test_console_redacts_credentials_split_across_pipe_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FIXTURE_TOKEN", "fixture-sensitive-value")
    path = tmp_path / "bootstrap.log"
    fragments = [
        b"entry failed fixture-sensitive-",
        b"value https://host/?sign",
        b"ature=private token=un",
        b"known Authorization: Bearer un",
        b"listed-credential\n",
    ]
    code = (
        "import sys\n"
        f"for fragment in {fragments!r}:\n"
        "    sys.stdout.buffer.write(fragment)\n"
        "    sys.stdout.buffer.flush()\n"
        "    sys.stdin.buffer.read(1)\n"
    )
    with (
        logging.log_to(path),
        subprocess.Popen(
            [sys.executable, "-S", "-c", code],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            bufsize=0,
        ) as process,
    ):
        assert process.stdin is not None and process.stdout is not None
        console = logging.Console("worker console")
        for index, fragment in enumerate(fragments):
            body = process.stdout.read(len(fragment))
            assert body == fragment
            console.write(body)
            if index < len(fragments) - 1:
                assert not path.exists()
            process.stdin.write(b"x")
        console.write(b"", final=True)
        assert process.wait(timeout=5) == 0
    text = path.read_text()
    assert "entry failed [redacted] [redacted URL] token=[redacted]" in text
    assert "sensitive" not in text and "private" not in text and "unknown" not in text
    assert "unlisted-credential" not in text


@pytest.mark.parametrize("oversized", [False, True])
def test_courier_redacts_across_console_refreshes_before_retention(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, oversized: bool
) -> None:
    monkeypatch.setenv("FIXTURE_TOKEN", "fixture-sensitive-value")
    console = tmp_path / "session.log"
    retained = tmp_path / "worker.log"
    courier = Courier(tmp_path, {})
    with logging.log_to(retained):
        console.write_bytes((b"x" * LIMIT if oversized else b"error ") + b"fixture-sensitive-")
        courier.carry_out()
        assert not retained.exists()
        with console.open("ab") as output:
            output.write(b"value\nlast line without newline")
        courier.carry_out()
        assert "last line" not in retained.read_text()
        courier.carry_out(final=True)  # the session's tails, not its console's
        assert "last line" not in retained.read_text()
        courier.carry_console(final=True)  # once the session has exited
        courier.carry_out(final=True)
    text = retained.read_text()
    assert "fixture-sensitive" not in text and "value" not in text
    assert text.count("last line without newline") == 1
    assert ("oversized console line omitted" if oversized else "error [redacted]") in text


def test_follow_positions_survive_truncation_without_repeating_text() -> None:
    initial = "opening\n" + "x" * (LIMIT + 100)
    kept = bound(initial)
    text = kept.text()
    assert len(text.encode()) <= LIMIT and kept.omitted > 0
    cursor = LogCursor()
    first = snapshot_stream("s", "a", "job", text.encode(), False)
    assert first.observed_at is not None
    snapshot = LogSnapshot(observed_at=first.observed_at, streams=(first,))
    output = cursor.render(snapshot)
    assert "opening" in output and "retention truncated" in output
    assert cursor.render(snapshot) == ""
    second = snapshot_stream("s", "a", "job", bounded(text + "new output\n").encode(), False)
    output = cursor.render(snapshot.model_copy(update={"streams": (second,)}))
    assert "new output" in output and "opening" not in output
    assert "x" * 100 not in output
    assert len(kept.opening) + len(kept.tail) + kept.omitted == len(initial)


def test_log_reads_never_drive_execution(tmp_path: Path) -> None:
    b = bench()
    (run,) = submit(b.scheduler, job(), rent="l4", place=True)
    counting = Counting(b.store, b.service)
    with counting.record():
        b.scheduler.logs(refresh=True, run=run)
        count = counting.snapshot()
    assert count == Counts(bucket=3, database=17)
    with counting.record():
        assert b.scheduler.diagnostics(run=run)
        count = counting.snapshot()
    assert (
        Counts(provider=count.provider, bucket=count.bucket, ssh=count.ssh, git=count.git)
        == Counts()
    )
    assert b.service.creates == 1


def test_machine_view_excludes_job_output(tmp_path: Path) -> None:
    b = bench()
    machine = b.scheduler.rent("l4", 2)
    (first,) = submit(b.scheduler, RunRequest(id="first", job=job()), rent="l4", place=True)
    b.run(601)
    (second,) = submit(b.scheduler, RunRequest(id="second", job=job()), rent="l4", place=True)
    assert "log of" not in render(b.scheduler.logs(refresh=True, machine=machine))
    assert b.scheduler.attempts(first)[0].id not in job_text(
        b.scheduler.logs(refresh=True, run=second)
    )
    assert b.scheduler.attempts(second)[0].id not in job_text(
        b.scheduler.logs(refresh=True, run=first)
    )


def test_closed_bootstrap_is_final_even_without_receipt() -> None:
    stream = snapshot_stream(
        "s",
        None,
        "bootstrap",
        f"install failed\n{datetime.now(UTC).isoformat()} bootstrap: {CLOSED}\n".encode(),
        False,
    )
    assert stream.complete and stream.received


def test_child_console_cannot_close_its_parents_stream(tmp_path: Path) -> None:
    path = tmp_path / "bootstrap.log"
    with logging.log_to(path):
        logging.Console("worker console").write(f"bootstrap: {CLOSED}\n".encode())
        assert not snapshot_stream("s", None, "bootstrap", path.read_bytes(), False).complete
        logging.write_log("bootstrap", CLOSED)
    assert snapshot_stream("s", None, "bootstrap", path.read_bytes(), False).complete


def test_cached_partial_output_and_refresh_error_are_both_visible(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b = bench()
    (identity,) = submit(b.scheduler, job(), rent="l4", place=True)
    before = b.scheduler.logs(refresh=True, run=identity)

    def unavailable(*args: object, **kwargs: object) -> LogStream:
        raise OSError("storage denied")

    monkeypatch.setattr(b.service, "logs", unavailable)
    after = b.scheduler.logs(refresh=True, run=identity)
    assert job_text(after) == job_text(before)
    assert all(stream.retrieval_error == "OSError: storage denied" for stream in after.streams)
    assert [stream.observed_at for stream in after.streams] == [
        stream.observed_at for stream in before.streams
    ]
    assert not after.complete


def test_queue_is_not_mistaken_for_complete_logs(tmp_path: Path) -> None:
    b = bench()
    (identity,) = submit(b.scheduler, job(), rent="l4")
    snapshot = b.scheduler.logs(refresh=True, run=identity)
    assert snapshot.streams == () and not snapshot.complete
    assert b.service.creates == 0


@pytest.mark.parametrize("closed", [False, True])
def test_diagnostics_use_positions_without_showing_another_attempts_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    closed: bool,
) -> None:
    b = bench()
    b.scheduler.rent("l4", 2)
    (first,) = submit(b.scheduler, job(), rent="l4", place=True)
    b.run(601)
    (second,) = submit(b.scheduler, job(), rent="l4", place=True)
    previous = b.scheduler.attempts(first)[0]
    error = Diagnostic(
        id="previous-error",
        observed_at=b.clock(),
        operation="source fetch",
        message="other job's source failure",
        attempt=previous.id,
    )
    body = (
        f"startup\n{b.clock().isoformat()} diagnostic: {error.model_dump_json()}\nready\n"
    ).encode()

    def read(session_id: str, attempt: str | None = None, *, producer: str = "job") -> LogStream:
        return snapshot_stream(
            session_id, attempt, producer, body if producer == "worker" else b"", closed
        )

    monkeypatch.setattr(b.service, "logs", read)
    b.clock.advance(1)
    snapshot = b.scheduler.logs(refresh=True, run=second)
    assert "other job" not in render(snapshot)
    assert all(error.id != d.id for d in snapshot.diagnostics)
    assert all(not stream.diagnostics for stream in snapshot.streams)
    store = open_store(b.url)
    scheduler = Scheduler(store, {"runpod": lambda held: b.service}, clock=b.clock)
    after = scheduler.logs(refresh=True, run=first)
    assert "other job" in render(after)
    (retained,) = (d for d in after.diagnostics if d.id == error.id)
    assert retained.produced_at == error.observed_at
    assert retained.observed_at == b.clock()
    assert "other job" not in render(scheduler.logs(refresh=True, run=second))


def test_bootstrap_publication_is_one_bounded_request_and_keeps_local_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "bootstrap.log"
    path.write_text("install failed\n")
    received: list[bytes] = []
    monkeypatch.setenv("ETUDE_LOG_SECONDS", "2")
    allowances: list[float] = []

    def denied(request: Request, *, timeout: float) -> io.BytesIO:
        assert isinstance(request.data, bytes)
        received.append(request.data)
        allowances.append(timeout)
        raise OSError("storage unavailable")

    monkeypatch.setattr(logging, "open_http", denied)
    logging.publish(path, "https://fixture/write-only")
    assert received == [b"install failed\n"]
    assert len(allowances) == 1 and 0 < allowances[0] <= 2
    assert path.read_text() == "install failed\n"


def test_client_chosen_id_freezes_source_before_admission(
    tmp_path: Path,
    repository: tuple[Path, Path],  # noqa: F811
) -> None:
    repo, _ = repository
    b = bench()
    (identity,) = submit(
        b.scheduler, RunRequest(id="my-scientific-id", job=job(repo=str(repo))), rent="l4"
    )
    record = b.scheduler._store.run(identity)
    assert record.id == f"{record.experiment}/my-scientific-id"
    assert (
        record.launch.source is not None
        and record.launch.spec.revision == record.launch.source.commit
    )
    assert record.launch.spec.revision != "HEAD"


@pytest.mark.parametrize("failure", ["install", "spawn", "import", "entry"])
@pytest.mark.parametrize("storage_denied", [False, True])
def test_bootstrap_failure_remains_readable_after_deletion_and_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    storage_denied: bool,
) -> None:
    b = bench()
    (identity,) = submit(
        b.scheduler,
        RunRequest(id="install-failure", job=job(max_attempts=1)),
        rent="l4",
        place=True,
    )
    session = b.scheduler.session(b.scheduler.attempts(identity)[0].session)
    marker = tmp_path / "guardian-started"
    monkeypatch.setattr(bootstrap, "GUARDIAN_MARKER", marker)
    for name, value in {
        "RUNPOD_POD_ID": "fixture-pod",
        "RUNPOD_API_KEY": "fixture-key",
        "ETUDE_SESSION": session.id,
        "ETUDE_PACKAGE_URL": "https://fixture/package",
        "ETUDE_PACKAGE_SHA256": hashlib.sha256(b"package").hexdigest(),
        "ETUDE_BOOTSTRAP_LOG_URL": "https://fixture/bootstrap.log",
        "ETUDE_JOIN_TOKEN": "etudejoin_fixture",
        "FIXTURE_TOKEN": "fixture-sensitive-value",
    }.items():
        monkeypatch.setenv(name, value)

    class Timer:
        def __init__(self, *args: object, **kwargs: object) -> None:
            marker.write_text("guardian active")

        def poll(self) -> int | None:
            return None

    def download(
        method: str, url: str, body: bytes | None, headers: dict[str, str], *, redirect: bool
    ) -> HTTPReply:
        return HTTPReply(200, b"package")

    def install(code: bytes) -> Path:
        if failure == "install":
            raise subprocess.CalledProcessError(
                17, ["uv"], stderr=b"fixture dependency unavailable"
            )
        return tmp_path

    def delete(api: pod.GuardianAPI, machine: str) -> None:
        b.service.kill(session.id)

    uploaded: list[bytes] = []
    monkeypatch.setenv("ETUDE_LOG_SECONDS", "2")
    allowances: list[float] = []

    def upload(request: Request, *, timeout: float) -> io.BytesIO:
        assert isinstance(request.data, bytes)
        allowances.append(timeout)
        if storage_denied:
            raise OSError("log storage denied")
        uploaded.append(request.data)
        return io.BytesIO()

    def read(session_id: str, attempt: str | None = None, *, producer: str = "job") -> LogStream:
        return snapshot_stream(
            session_id,
            attempt,
            producer,
            uploaded[-1] if uploaded and producer == "bootstrap" else None,
            False,
        )

    popen = subprocess.Popen
    cursor = LogCursor()
    earlier = ""

    def start(command: list[str], **kwargs: object) -> Timer | subprocess.Popen[bytes]:
        nonlocal earlier
        if command[-1] == "guard":
            return Timer()
        log = marker.parent / "sessions" / session.id / "bootstrap.log"
        logging.publish(log, "https://fixture/bootstrap.log")
        snapshot = b.scheduler.logs(refresh=True, run=identity)
        assert not snapshot.streams[0].complete
        earlier = cursor.render(snapshot)
        if failure == "spawn":
            raise FileNotFoundError("installed worker unavailable fixture-sensitive-value")
        code = (
            "import missing_worker_dependency"
            if failure == "import"
            else "import sys; sys.stderr.write('worker entry failed fixture-sensitive-value'); "
            "sys.exit(23)"
        )
        return popen(
            [sys.executable, "-S", "-c", code],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=0,
        )

    monkeypatch.setattr(b.service, "logs", read)
    monkeypatch.setattr(subprocess, "Popen", start)
    monkeypatch.setattr(pod, "_start_ssh", lambda: None)
    monkeypatch.setattr(bootstrap, "ensure_uv", lambda: None)
    monkeypatch.setattr(bootstrap, "send_http", download)
    monkeypatch.setattr(bootstrap, "install", install)
    monkeypatch.setattr(pod.GuardianAPI, "delete_self", delete)
    monkeypatch.setattr(logging, "open_http", upload)
    assert pod.main(["pod", "boot"]) == (23 if failure == "entry" else 1)
    assert len(allowances) == (1 if failure == "install" else 2)
    assert all(0 < allowance <= 2 for allowance in allowances)
    b.run(1)
    assert b.store.machine(session.machine).deleted_at is not None
    store = open_store(b.url)
    scheduler = Scheduler(store, {"runpod": lambda held: b.service}, clock=b.clock)

    def unavailable(*args: object, **kwargs: object) -> LogStream:
        raise OSError("storage now unavailable")

    monkeypatch.setattr(b.service, "logs", unavailable)
    snapshot = scheduler.logs(refresh=True, run=identity)
    output = render(snapshot)
    expected = {
        "install": "fixture dependency unavailable",
        "spawn": "installed worker unavailable",
        "import": "ModuleNotFoundError: No module named 'missing_worker_dependency'",
        "entry": "worker entry failed",
    }[failure]
    local = (marker.parent / "sessions" / session.id / "bootstrap.log").read_text()
    assert expected in local and "fixture-sensitive-value" not in local
    assert (expected in output) is not storage_denied
    if failure in {"install", "import", "entry"}:
        status = {"install": 17, "import": 1, "entry": 23}[failure]
        assert f"exit status {status}" in local
    assert "fixture-sensitive-value" not in output
    assert "machine deletion confirmed" in output and "output not received" in output
    assert snapshot.streams[0].complete is not storage_denied
    fresh = cursor.render(snapshot)
    assert (expected in fresh) is not storage_denied
    if earlier and not storage_denied:
        assert "starting installed client" in earlier and "starting installed client" not in fresh
    assert b.service.creates == 1


def test_cleanup_failure_retains_reason_and_never_claims_deletion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b = bench()
    (identity,) = submit(b.scheduler, job(), rent="l4", place=True)

    def unavailable(session: str) -> None:
        raise OSError("deletion endpoint unavailable")

    monkeypatch.setattr(b.service, "end", unavailable)
    b.run(601)
    snapshot = b.scheduler.logs(refresh=True, run=identity)
    assert "deletion endpoint unavailable" in render(snapshot)
    assert all(session.ended_at is None for session in b.store.sessions())
    assert b.service.creates == 1


def test_expired_log_read_uses_cache_without_starting_another_request(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b = bench()
    (identity,) = submit(b.scheduler, job(), rent="l4", place=True)
    before = b.scheduler.logs(refresh=True, run=identity)
    clock = iter([0.0, 2.0, 2.0, 2.0])
    monkeypatch.setattr("etude.deadline.time.monotonic", lambda: next(clock))
    counting = Counting(b.store, b.service)
    with counting.record():
        after = b.scheduler.logs(refresh=True, run=identity, timeout=1)
        count = counting.snapshot()
    assert job_text(before) == job_text(after)
    assert all(
        stream.retrieval_error and "time limit" in stream.retrieval_error
        for stream in after.streams
    )
    assert count.provider == 0 and count.bucket == 0


def test_courier_leaves_collection_incomplete_when_child_exit_is_unconfirmed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    packet = Packet(session="unconfirmed", deadline=None, work=())
    home = tmp_path / packet.session
    outbox = home / OUTBOX_PATH
    outbox.parent.mkdir(parents=True)
    outbox.write_text(Outbox(packet=packet, storage=StorageDelivery()).model_dump_json())
    monkeypatch.setenv("ETUDE_SESSION", packet.session)
    monkeypatch.setenv("ETUDE_DEADLINE", (datetime.now(UTC) + timedelta(seconds=1)).isoformat())
    monotonic = time.monotonic
    elapsed = 0.0
    monkeypatch.setattr(time, "monotonic", lambda: monotonic() + elapsed)
    waits: list[float] = []
    signals: list[str] = []

    class Unconfirmed:
        pid = 123

        def poll(self) -> None:
            return None

        def terminate(self) -> None:
            signals.append("terminate")

        def kill(self) -> None:
            signals.append("kill")

        def wait(self, timeout: float) -> int:
            waits.append(timeout)
            raise subprocess.TimeoutExpired(["fixture-sensitive-argv"], timeout)

    def start(*args: object, **kwargs: object) -> Unconfirmed:
        nonlocal elapsed
        elapsed = 2.0
        (tmp_path / packet.session / "session.log").write_bytes(
            b"last available line\npending credential fragment"
        )
        return Unconfirmed()

    original = OSError("local pid unavailable")

    def persist(path: Path, text: str) -> None:
        if path.name == "pid":
            raise original
        write(path, text)

    monkeypatch.setattr(subprocess, "Popen", start)
    monkeypatch.setattr(courier_module, "write", persist)
    log = home / "courier.log"
    with logging.log_to(log), pytest.raises(OSError) as caught:
        courier_module.run(home)
    assert caught.value is original
    assert signals == ["terminate", "kill"] and waits == [0, 0]
    assert not (home / "ended").exists()
    text = log.read_text()
    assert "final collection" in text and "exit status" not in text
    assert "last available line" in text and "pending credential fragment" not in text
    assert "fixture-sensitive-argv" not in text
