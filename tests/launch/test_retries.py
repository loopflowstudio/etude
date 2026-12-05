"""Count physical storage reads and preserve permanent failures and caller deadlines."""

from datetime import UTC, datetime, timedelta, tzinfo
from pathlib import Path
from typing import Self

import pytest

from etude.deadline import limit_time, remaining
from etude.launch.logging import log_to
from etude.launch.schemas import OUTBOX_PATH, Fetch, Outbox, Packet, StorageDelivery, Work
from etude.launch.storage.download import Download
from etude.launch.worker.courier import _serve
from etude.s3 import Bucket, BucketAccess, Grant, read
from etude.storage_timeout import StorageUnavailable
from etude.transport import HTTPReply, Send
from tests.launch.test_storage_s3 import KEYS


class Transport:
    def __init__(self, replies: list[tuple[int, bytes] | OSError]) -> None:
        self.replies = replies
        self.requests = 0

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        self.requests += 1
        reply = self.replies.pop(0)
        if isinstance(reply, OSError):
            raise reply
        return HTTPReply(status=reply[0], body=reply[1])


@pytest.mark.parametrize("linked", [True, False])
def test_transient_reads_recover_with_one_retry_owner(tmp_path: Path, linked: bool) -> None:
    transport = Transport([OSError("must-not-retain-this-text"), (503, b""), (200, b"checkpoint")])
    path = tmp_path / "log"
    with log_to(path):
        result = (
            read("https://storage.invalid/object?token=private", transport)
            if linked
            else Bucket("b", "r", KEYS, transport).get("object")
        )
    assert result == b"checkpoint" and transport.requests == 3
    text = path.read_text()
    assert "attempt 1/3" in text and "attempt 2/3" in text
    assert "private" not in text and "must-not-retain" not in text


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
def test_permanent_replies_are_not_retried(status: int) -> None:
    transport = Transport([(status, b"")])
    if status == 404:
        assert read("https://storage.invalid", transport) is None
    else:
        with pytest.raises(StorageUnavailable, match=str(status)):
            read("https://storage.invalid", transport)
    assert transport.requests == 1


def test_exhausted_reads_and_ambiguous_writes_stop_retrying() -> None:
    transport = Transport([(429, b""), (502, b""), (504, b"")])
    with pytest.raises(StorageUnavailable, match="504"):
        read("https://storage.invalid", transport)
    assert transport.requests == 3
    writing = Transport([(503, b""), (200, b"")])
    Bucket("b", "r", KEYS, writing).put("object", b"data")
    assert writing.requests == 2
    for once, reply in ((True, (503, b"")), (False, TimeoutError("reply lost"))):
        writing = Transport([reply])
        with pytest.raises(StorageUnavailable):
            Bucket("b", "r", KEYS, writing).put("object", b"data", once=once)
        assert writing.requests == 1


def test_retry_backoff_and_nested_reads_share_callers_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    monkeypatch.setattr("etude.deadline.time.monotonic", lambda: now[0])
    monkeypatch.setattr("etude.s3.time.sleep", sleep)
    transport = Transport([(503, b""), (503, b"")])
    with limit_time(0.15):
        with limit_time(100):
            assert remaining() == 0.15
            with pytest.raises(StorageUnavailable, match="timed out"):
                read("https://storage.invalid", transport)
    assert transport.requests == 2 and now[0] == 0.15


def _fetching(home: Path) -> Outbox:
    """A storage-backed session whose one source must be fetched before its worker starts."""
    work = Work(
        attempt="a1",
        command="true",
        limit_seconds=30,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=None,
        commit="c0ffee",
        run="run1",
    )
    access = BucketAccess(name="b", region="r", host="b.storage.invalid", keys=KEYS)
    source = Download(url="https://storage.invalid/source", sha256="0" * 64, size_bytes=1)
    home.mkdir()
    return Outbox(
        packet=Packet(session=home.name, deadline=None, work=(work,)),
        storage=StorageDelivery(
            runs={work.run: Grant(prefix="etude/run1/", bucket=access)},
            fetch=Fetch(sources={"c0ffee": source}),
        ),
    )


def _start(home: Path, outbox: Outbox, send: Send) -> None:
    _serve(home, outbox, home / OUTBOX_PATH, (0, 0), None, send, 0.1, lambda: False)


def test_source_retries_cannot_renew_startup_allowance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [0.0]
    start = datetime.now(UTC)

    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> Self:
            return cls.fromtimestamp(start.timestamp() + now[0], tz)

    def sleep(seconds: float) -> None:
        now[0] += seconds

    requests: list[float] = []

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        left = remaining()
        assert left is not None
        requests.append(left)
        now[0] += 0.15  # a slow reply: the retry starts with less than its own allowance
        return HTTPReply(status=503, body=b"")

    monkeypatch.setattr("etude.launch.environment.datetime", Clock)
    monkeypatch.setattr("etude.deadline.time.monotonic", lambda: now[0])
    monkeypatch.setattr("etude.s3.time.sleep", sleep)
    monkeypatch.setenv("ETUDE_STARTUP_DEADLINE", (start + timedelta(seconds=0.2)).isoformat())
    monkeypatch.delenv("ETUDE_DEADLINE", raising=False)
    home = tmp_path / "session"
    with log_to(tmp_path / "log"), pytest.raises(TimeoutError, match="time limit"):
        _start(home, _fetching(home), send)
    assert len(requests) == 2 and max(requests) <= 0.2
    assert not (home / "pid").exists()


def test_a_cancelled_owned_start_fetches_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cancel = tmp_path / "cancel-start"
    cancel.touch()
    monkeypatch.setenv("ETUDE_STARTUP_CANCEL", str(cancel))
    monkeypatch.delenv("ETUDE_STARTUP_DEADLINE", raising=False)
    monkeypatch.delenv("ETUDE_DEADLINE", raising=False)
    transport = Transport([])
    home = tmp_path / "session"
    with log_to(tmp_path / "log"), pytest.raises(InterruptedError, match="cancelled"):
        _start(home, _fetching(home), transport)
    assert transport.requests == 0
    assert not (home / "pid").exists()


@pytest.mark.parametrize("status", [403, 503])
def test_source_fetch_does_not_add_an_outer_retry_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    monkeypatch.delenv("ETUDE_STARTUP_DEADLINE", raising=False)
    monkeypatch.delenv("ETUDE_DEADLINE", raising=False)
    monkeypatch.setattr("etude.s3.time.sleep", lambda seconds: None)
    transport = Transport([(status, b"")] * 3)
    home = tmp_path / "session"
    with log_to(tmp_path / "log"), pytest.raises(StorageUnavailable, match=str(status)):
        _start(home, _fetching(home), transport)
    assert transport.requests == (1 if status == 403 else 3)
    assert not (home / "pid").exists()


def test_retry_diagnostics_leave_result_stdout_clean(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ETUDE_LOG_PATH", raising=False)
    transport = Transport([(503, b""), (200, b"result")])
    body = read("https://storage.invalid", transport)
    assert body is not None
    print(body.decode())
    captured = capsys.readouterr()
    assert captured.out == "result\n"
    assert "attempt 1/3" in captured.err and transport.requests == 2
