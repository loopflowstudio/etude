"""Real local HTTP proves observed bytes, resumable reuse and offline accounting."""

from __future__ import annotations

import fcntl
import hashlib
import io
import os
import shutil
import subprocess
import tarfile
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email import policy
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import urlsplit

import pytest
from moto import mock_aws

from etude import cache as engine
from etude.cache import Artifact, Cache, Content, Fetched
from etude.deadline import limit_time, remaining
from etude.errors import LauncherError
from etude.launch import client
from etude.launch.aws import Keys
from etude.launch.database import launcher_file
from etude.launch.logging import log_to
from etude.launch.provisioner.providers import bootstrap
from etude.launch.records import Output, Storage
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import (
    WORKER_LOG,
    AttemptRecord,
    Delivery,
    Fetch,
    Finished,
    Inbox,
    WorkerLog,
    attempt_log,
    log_piece,
)
from etude.launch.storage import download as downloads
from etude.launch.storage.bucket import BucketJournal
from etude.launch.storage.disk import DirectoryJournal
from etude.launch.storage.download import Download, download
from etude.launch.storage.files import RESULT, select_output
from etude.launch.storage.s3 import Bucket, Grant, PostForm, _send, read
from etude.launch.storage.transport import HTTPReply, attribute, observe
from etude.launch.usage import Transfer, Usage
from etude.launch.worker.courier import Courier, _cache
from etude.out import OutFile, OutFiles
from etude.records import RunProgress as Result
from etude.records import RunRecord
from etude.run import RunFiles, StorageDestination, ship
from etude.spec import Job
from etude.storage import S3Storage
from etude.storage_timeout import StorageUnavailable, socket_timeout
from tests.launch.counting import Counting, Counts, query_plan
from tests.launch.fake import bench, open_database
from tests.run.storage import CountedClient


class HTTP:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {"/payload": b"abcdefghijkl"}
        self.uploads: dict[str, bytes] = {}
        self.received = 0
        self.requests = 0
        self.posts = 0
        self.ranges: list[str] = []
        self.fault = ""
        self.release = threading.Event()
        self.etag = '"version-one"'
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                pass

            def do_GET(self) -> None:
                owner.requests += 1
                if owner.fault == "silent-headers":
                    owner.release.wait()
                    return
                path = urlsplit(self.path).path
                body = owner.objects.get(path)
                status = 200 if body is not None else 404
                body = body or b""
                # Like S3's, an ETag changes with the object's bytes.
                etag = f'{owner.etag[:-1]}-{hashlib.md5(body).hexdigest()}"'
                requested = self.headers.get("Range")
                content_range = None
                if status == 200 and self.headers.get("If-None-Match") == etag:
                    status, body = 304, b""  # as S3 answers a current version
                if requested:
                    owner.ranges.append(requested)
                    start, end = map(int, requested.removeprefix("bytes=").split("-"))
                    content_range = f"bytes {start}-{end}/{len(body)}"
                    body = body[start : end + 1]
                    status = 206
                    if owner.fault == "ignored":
                        status = 200
                    elif owner.fault == "wrong-range":
                        content_range = "bytes 1-4/12"
                    elif owner.fault == "denied":
                        status = 403
                        body = b""
                    elif owner.fault == "timeout":
                        time.sleep(0.1)
                    elif owner.fault == "transient":
                        status = 503
                        body = b"busy"
                        owner.fault = ""
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("ETag", etag)
                self.send_header("x-amz-request-id", f"request-{owner.requests}")
                if content_range:
                    self.send_header("Content-Range", content_range)
                self.end_headers()
                if owner.fault == "silent-body":
                    self.wfile.write(body[:1])
                    self.wfile.flush()
                    owner.release.wait()
                    return
                if owner.fault == "interrupted-body" or (
                    owner.fault == "interrupted" and requested == "bytes=4-7"
                ):
                    body = body[:2]
                    self.close_connection = True
                try:
                    owner.received += len(body)
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_POST(self) -> None:
                owner.posts += 1
                body = self.rfile.read(int(self.headers["Content-Length"]))
                if owner.fault == "silent-upload":
                    owner.release.wait()
                    return
                owner.uploads[self.path] = body
                message = BytesParser(policy=policy.default).parsebytes(
                    f"Content-Type: {self.headers['Content-Type']}\r\n\r\n".encode() + body
                )
                fields = {
                    part.get_param("name", header="content-disposition"): part.get_payload(
                        decode=True
                    )
                    for part in message.iter_parts()
                }
                key, payload = fields.get("key"), fields.get("file")
                if isinstance(key, bytes) and isinstance(payload, bytes):
                    owner.objects["/" + key.decode()] = payload
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_PUT(self) -> None:
                owner.posts += 1
                body = self.rfile.read(int(self.headers["Content-Length"]))
                if owner.fault == "silent-upload":
                    owner.release.wait()
                    return
                owner.objects[self.path] = body
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = False  # teardown joins every controlled stalled request
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def source(self, path: str = "/payload") -> Download:
        body = self.objects[path]
        return Download(
            url=self.url + path + "?X-Amz-Signature=fixture-private-query",
            sha256=hashlib.sha256(body).hexdigest(),
            size_bytes=len(body),
        )

    def send(self, method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        return _send(method, self.url + urlsplit(url).path, body, headers)


@pytest.fixture
def http(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[HTTP]:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    fixture = HTTP()
    try:
        yield fixture
    finally:
        fixture.release.set()
        fixture.server.shutdown()
        fixture.server.server_close()
        fixture.thread.join()


def test_ranges_are_read_as_concurrent_parts_and_ahead_observed_on_the_calling_thread(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 8)
    monkeypatch.setattr(downloads, "PART_BYTES", 4)
    observed: list[tuple[int, str]] = []
    cache = Cache(tmp_path / "cache")  # the second range is read ahead
    with observe(lambda raw: observed.append((threading.get_ident(), raw))):
        result = download(http.source(), tmp_path / "result", cache=cache)
    assert result.read_bytes() == b"abcdefghijkl"
    assert sorted(http.ranges) == ["bytes=0-3", "bytes=4-7", "bytes=8-11"]
    assert {thread for thread, _ in observed} == {threading.get_ident()}
    assert sum(Transfer.model_validate_json(raw).received_bytes for _, raw in observed) == 12


def test_cold_warm_concurrent_and_new_process_retrieval(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    cache = Cache(tmp_path / "cache")
    events: list[Transfer] = []
    with observe(lambda raw: events.append(Transfer.model_validate_json(raw))):
        download(http.source(), tmp_path / "first", cache=cache)
        download(http.source(), tmp_path / "second", cache=cache)
    assert (sum(e.received_bytes for e in events), sum(e.reused_bytes for e in events)) == (12, 12)
    assert (http.requests, http.received) == (3, 12)
    script = """from pathlib import Path
import sys
from etude.cache import Cache
from etude.records import RunProgress as Result
from etude.launch.storage import download as downloads
from etude.launch.storage.download import Download, download
download(Download.model_validate_json(sys.argv[2]), Path(sys.argv[3]), cache=Cache(Path(sys.argv[1])))
"""
    subprocess.run(
        [
            "uv",
            "run",
            "--offline",
            "python",
            "-c",
            script,
            str(cache.root),
            http.source().model_dump_json(),
            str(tmp_path / "third"),
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    assert (tmp_path / "third").read_bytes() == b"abcdefghijkl"
    assert (http.requests, http.received) == (3, 12)
    another = Cache(tmp_path / "concurrent")
    with ThreadPoolExecutor(max_workers=2) as pool:
        paths = list(
            pool.map(lambda n: download(http.source(), tmp_path / str(n), cache=another), [1, 2])
        )
    assert [p.read_bytes() for p in paths] == [b"abcdefghijkl"] * 2
    assert (http.requests, http.received) == (6, 24)
    assert (
        "fixture-private-query"
        not in Usage(events=tuple(events), observed_at=None).model_dump_json()
    )


def test_interrupted_ranges_count_partial_bytes_and_resume(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    monkeypatch.setattr(downloads, "_RETRIES", 0)
    cache = Cache(tmp_path / "cache")
    events: list[Transfer] = []
    http.fault = "interrupted"
    with observe(lambda raw: events.append(Transfer.model_validate_json(raw))):
        with pytest.raises(StorageUnavailable):
            download(http.source(), tmp_path / "result", cache=cache)
        assert not (tmp_path / "result").exists()
        assert sum(e.received_bytes for e in events) == 6
        assert not events[-1].completed
        http.fault = ""
        download(http.source(), tmp_path / "result", cache=cache)
    assert (tmp_path / "result").read_bytes() == b"abcdefghijkl"
    assert http.ranges == ["bytes=0-3", "bytes=4-7", "bytes=4-7", "bytes=8-11"]
    assert sum(e.received_bytes for e in events) == 14
    assert sum(e.reused_bytes for e in events) == 4
    assert Usage(events=tuple(events), observed_at=None).retransferred_bytes == 2
    assert (http.requests, http.received) == (4, 14)


@pytest.mark.parametrize("fault", ["ignored", "wrong-range", "denied", "timeout", "digest"])
def test_failures_preserve_existing_destination(
    http: HTTP, tmp_path: Path, fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    monkeypatch.setattr(downloads, "_RETRIES", 0)
    source = http.source()
    target = tmp_path / "result"
    target.write_bytes(b"previous verified result")
    http.fault = fault
    if fault == "digest":
        source = source.model_copy(update={"sha256": "0" * 64})
    with pytest.raises((StorageUnavailable, TimeoutError)):
        download(source, target, timeout=0.05, cache=Cache(tmp_path / "cache"))
    assert target.read_bytes() == b"previous verified result"


def test_changed_identity_and_corrupt_retained_range_fail(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    monkeypatch.setattr(downloads, "_RETRIES", 0)
    cache = Cache(tmp_path / "cache")
    http.fault = "interrupted"
    with pytest.raises(StorageUnavailable):
        download(http.source(), tmp_path / "result", cache=cache)
    http.fault = ""
    http.etag = '"version-two"'
    with pytest.raises(StorageUnavailable, match="identity"):
        download(http.source(), tmp_path / "result", cache=cache)
    partial = next(cache.root.glob("*.partial"))
    with partial.open("r+b") as stream:
        stream.write(b"corrupt")
    with pytest.raises(StorageUnavailable, match="corrupt"):
        download(http.source(), tmp_path / "result", cache=cache)
    assert not (tmp_path / "result").exists()


def test_bounded_cache_and_oversized_download(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    cache = Cache(tmp_path / "cache", max_bytes=12)
    download(http.source(), tmp_path / "a", cache=cache)
    http.objects["/other"] = b"mnopqrstuvwx"
    download(http.source("/other"), tmp_path / "b", cache=cache)
    payloads = [
        p for p in cache.root.iterdir() if p.is_file() and "-" in p.name and p.suffix != ".json"
    ]
    assert sum(p.stat().st_size for p in payloads) <= 12
    http.objects["/large"] = b"z" * 25
    destination = tmp_path / "large"
    destination.write_bytes(b"previous verified result")
    assert download(http.source("/large"), destination, cache=cache).read_bytes() == b"z" * 25
    assert destination.stat().st_mode & 0o777 == 0o600
    # Uncacheable, yet fetched again to where it already is, it is not downloaded again.
    received = http.received
    assert download(http.source("/large"), destination, cache=cache).read_bytes() == b"z" * 25
    assert http.received == received
    assert not list(tmp_path.glob(".*.partial"))
    assert not list(tmp_path.glob(".*.json"))


def test_download_inherits_caller_allowance(http: HTTP, tmp_path: Path) -> None:
    allowances: list[float | None] = []

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        allowances.append(remaining())
        return http.send(method, url, body, headers)

    cache = Cache(tmp_path / "cache")
    assert (
        download(http.source(), tmp_path / "unlimited", send=send, cache=cache).read_bytes()
        == b"abcdefghijkl"
    )
    home = tmp_path / "sessions" / "session-one"
    home.mkdir(parents=True)
    with limit_time(600):
        courier = Courier(
            home,
            Grant(prefix="out/", form=PostForm(url=http.url + "/upload", fields={})),
            "unused",
            send,
        )
        courier.fetch(Fetch(sources={"source": http.source()}))
    assert allowances[0] is None
    assert all(left is not None and 300 < left <= 600 for left in allowances[1:])


def test_outer_deadline_cannot_be_extended(http: HTTP, tmp_path: Path) -> None:
    http.fault = "timeout"
    with limit_time(0.02), pytest.raises((StorageUnavailable, TimeoutError)):
        download(http.source(), tmp_path / "result", timeout=30, cache=Cache(tmp_path / "cache"))
    assert not (tmp_path / "result").exists()


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("phase", ["digest", "copy"])
def test_local_expiry_preserves_destination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, warm: bool, phase: str
) -> None:
    payload = b"verified payload"
    source = Download(
        url="https://fixture/payload",
        sha256=hashlib.sha256(payload).hexdigest(),
        size_bytes=len(payload),
    )
    cache = Cache(tmp_path / "cache")

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        return HTTPReply(
            status=206,
            body=payload,
            headers={
                "content-range": f"bytes 0-{len(payload) - 1}/{len(payload)}",
                "content-length": str(len(payload)),
                "etag": '"one"',
            },
        )

    if warm:
        download(source, tmp_path / "first", send=send, cache=cache)
    target = tmp_path / "result"
    target.write_bytes(b"previous result")
    clock = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    if phase == "digest":
        digest = engine._digest

        def expire_digest(path: Path) -> str:
            result = digest(path)
            clock[0] = 2.0
            return result

        monkeypatch.setattr(engine, "_digest", expire_digest)
    else:
        fsync = os.fsync

        def expire_copy(fd: int) -> None:
            fsync(fd)
            # Only the destination-side temporary file expires, after a real copy.
            inode = os.fstat(fd).st_ino
            if any(p.is_file() and p.stat().st_ino == inode for p in tmp_path.iterdir()):
                clock[0] = 2.0

        monkeypatch.setattr(os, "fsync", expire_copy)
    with pytest.raises(TimeoutError):
        download(source, target, timeout=1, send=send, cache=cache)
    assert target.read_bytes() == b"previous result"
    assert {p.name for p in tmp_path.iterdir()} == (
        {"cache", "result", "first"} if warm else {"cache", "result"}
    )


def test_transient_range_http_retains_both_attempts(http: HTTP, tmp_path: Path) -> None:
    http.fault = "transient"
    events: list[Transfer] = []
    with observe(lambda raw: events.append(Transfer.model_validate_json(raw))):
        result = download(http.source(), tmp_path / "result", cache=Cache(tmp_path / "cache"))
    assert result.read_bytes() == b"abcdefghijkl"
    assert (http.requests, http.received) == (2, 16)
    assert [(e.status, e.received_bytes, e.request_id) for e in events] == [
        (503, 4, "request-1"),
        (206, 12, "request-2"),
    ]


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_transient_range_retries_share_one_budget(
    tmp_path: Path, status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    monkeypatch.setattr(downloads, "_RETRIES", 2)
    payload = b"abcdefghijkl"
    source = Download(
        url="https://fixture/payload", sha256=hashlib.sha256(payload).hexdigest(), size_bytes=12
    )
    ranges: list[str] = []

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        ranges.append(headers["Range"])
        if len(ranges) % 2:
            return HTTPReply(status=status, body=b"busy")
        start, end = map(int, headers["Range"].removeprefix("bytes=").split("-"))
        return HTTPReply(
            status=206,
            body=payload[start : end + 1],
            headers={
                "content-range": f"bytes {start}-{end}/12",
                "content-length": str(end - start + 1),
                "etag": '"one"',
            },
        )

    target = tmp_path / "result"
    with pytest.raises(StorageUnavailable):
        download(source, target, send=send, cache=Cache(tmp_path / "cache"))
    assert ranges == ["bytes=0-3", "bytes=0-3", "bytes=4-7", "bytes=4-7", "bytes=8-11"]
    assert not target.exists()


def test_a_warm_download_makes_no_request(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    events: list[Transfer] = []
    cache = Cache(tmp_path / "cache")
    with (
        observe(lambda raw: events.append(Transfer.model_validate_json(raw))),
        attribute(purpose="result"),
    ):
        download(http.source(), tmp_path / "cold", cache=cache)
        cold = Usage(events=tuple(events), observed_at=datetime.now(UTC))
        events.clear()
        download(http.source(), tmp_path / "warm", cache=cache)
    warm = Usage(events=tuple(events), observed_at=datetime.now(UTC))
    assert (cold.received_bytes, cold.requests, warm.received_bytes, warm.requests) == (12, 3, 0, 0)


def test_runtime_bootstrap_failure_reaches_retained_session_usage(
    http: HTTP,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b = bench(tmp_path)
    (run,) = b.scheduler.launch(Job(command="true", max_hours=1, max_usd=Decimal(1)), rent="l4")
    session = b.scheduler.attempts(run)[0].session
    monkeypatch.setattr("shutil.which", lambda name: None)
    monkeypatch.setattr(bootstrap, "UV_URL", http.url + "/payload")
    log = tmp_path / "bootstrap.log"
    with log_to(log), attribute(session=session), pytest.raises(ValueError, match="checksum"):
        bootstrap.ensure_uv()
    http.objects[f"/p/sessions/{session}/out/bootstrap.log"] = log.read_bytes()
    journal = BucketJournal(
        Storage(name="test", bucket="test", provider="s3", region="r", prefix="p"),
        Bucket("test", "r", Keys(access_key="a", secret_key="s"), http.send),
    )
    monkeypatch.setattr(b.service, "observe", journal.observe)
    b.run(1)
    report = b.scheduler.usage(run=run)
    assert sum(e.received_bytes for e in report.shared_events if e.purpose == "runtime") == 12
    assert len([e for e in b.store.transfers() if e.purpose == "runtime"]) == 1
    b.run(1)
    assert len([e for e in b.store.transfers() if e.purpose == "runtime"]) == 1


def test_completed_workload_before_and_after(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Real transport and publication; only provisioning and job execution are fake.
    b = bench(tmp_path, max_machines=1)
    b.scheduler.rent("l4", 1)
    runs = b.scheduler.queue(
        Job(command="true", max_hours=0.25, max_usd=Decimal(1)).runs(1, 2), rent="l4"
    )
    b.scheduler.tick()
    first = b.scheduler.attempts(runs[0])[0]
    session = first.session
    packet = b.service.sessions[session].packet.model_copy(
        update={"work": tuple(w for w, _ in b.service.sessions[session].work())}
    )
    root = f"p/sessions/{session}/"
    http.objects["/" + root + "packet.json"] = packet.model_dump_json().encode()
    http.objects["/" + root + "out/receipt"] = b"started"
    http.objects["/source"] = b"source" * (1024**2 // 3)
    http.objects["/checkpoint"] = b"c" * 1024**2
    payload = b"x" * (24 * 1024**2)

    # Exercise the stock-image runtime path without writing to /usr/local/bin.
    archive = io.BytesIO()
    executable = b"synthetic uv executable"
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        member = tarfile.TarInfo("uv-x86_64-unknown-linux-gnu/uv")
        member.size = len(executable)
        tar.addfile(member, io.BytesIO(executable))
    http.objects["/runtime"] = archive.getvalue()
    bootstrap_log = tmp_path / "bootstrap.log"
    with monkeypatch.context() as runtime:
        runtime.setattr("shutil.which", lambda name: None)
        runtime.setattr(bootstrap, "UV_URL", http.url + "/runtime")
        runtime.setattr(bootstrap, "UV_SHA256", hashlib.sha256(archive.getvalue()).hexdigest())
        runtime.setattr(bootstrap, "Path", lambda name: tmp_path / "uv")
        with log_to(bootstrap_log), attribute(session=session):
            bootstrap.ensure_uv()
    assert (tmp_path / "uv").read_bytes() == executable
    http.objects["/" + root + "out/bootstrap.log"] = bootstrap_log.read_bytes()

    # A failed startup input is published before recovery. The two allocations
    # share one source destination; identical checkpoint inputs reuse one digest.
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "worker-cache"))
    home = tmp_path / "worker/sessions" / session
    home.mkdir(parents=True)
    courier = Courier(
        home,
        Grant(prefix=root + "out/", form=PostForm(url=http.url + "/upload", fields={})),
        http.url + "/inbox",
        runs={
            run: Grant(prefix=f"p/{run}/", form=PostForm(url=http.url + "/upload", fields={}))
            for run in runs
        },
    )
    http.fault = "denied"
    with pytest.raises(StorageUnavailable):
        courier.fetch(Fetch(sources={"shared": http.source("/source")}))
    journal = BucketJournal(
        Storage(name="test", bucket="test", provider="s3", region="r", prefix="p"),
        Bucket("test", "r", Keys(access_key="a", secret_key="s"), http.send),
    )
    monkeypatch.setattr(b.service, "observe", journal.observe)
    monkeypatch.setattr(b.service, "fetch", journal.fetch)
    b.run(1)
    failed = b.scheduler.usage()
    assert [(e.status, e.received_bytes) for e in failed.events if e.purpose == "source"] == [
        (403, 0)
    ]
    http.fault = ""
    attempts = []
    for run in runs:
        a = b.scheduler.attempts(run)[0]
        attempts.append(a)
        assert a.session == session
        # The kept worker receives the next allocation through its control inbox.
        http.objects["/" + root + "inbox.json"] = (
            Inbox(
                work=tuple(
                    Delivery(
                        work=work,
                        access=Grant(
                            prefix=f"p/{work.run}/",
                            form=PostForm(url=http.url + "/upload", fields={}),
                        ),
                    )
                    for work, _ in b.service.sessions[session].added
                )
            )
            .model_dump_json(round_trip=True)
            .encode()
        )
        checkpoint = http.source("/checkpoint")
        courier.fetch(Fetch(sources={"shared": http.source("/source")}, inputs=(checkpoint,)))
        assert (home / "sources/shared.tar").read_bytes() == http.objects["/source"]
        # Held in the cache for the session's attempts to link, not copied beside it.
        assert not (home / "inputs" / checkpoint.sha256).exists()
        held = Cache().held(Content.of(http.objects["/checkpoint"]))
        assert held is not None and held.read_bytes() == http.objects["/checkpoint"]
        outputs = home / "attempts" / a.id / "outputs"
        outputs.mkdir(parents=True)
        (outputs.parent / "run").write_text(a.run)
        (outputs.parent / "claim").write_text(b.clock().isoformat())
        (outputs / "checkpoint.pt").write_bytes(payload)
        output = Output(
            name="checkpoint.pt",
            sha256=hashlib.sha256(payload).hexdigest(),
            size_bytes=len(payload),
        )
        (outputs / RESULT).write_text(Result().model_dump_json())
        finished = Finished(
            finished_at=b.clock(),
            outcome="succeeded",
            cause=None,
            clocks={},
            outputs=(output,),
            exit_code=0,
        )
        (outputs.parent / "finished.json").write_text(finished.model_dump_json())
        courier.carry_out()
        b.run(1)
    published = http.objects["/" + root + "out/usage.jsonl"]
    # Collection must cross the ordinary scheduler observation path, twice.
    b.run(1)
    collected = b.scheduler.usage()
    b.run(1)
    replayed = b.scheduler.usage()
    assert len(replayed.events) == len({e.id for e in replayed.events})
    assert {e.id for e in collected.events} <= {e.id for e in replayed.events}
    collected_ids = {e.id for e in collected.events}
    assert all(e.purpose == "control" for e in replayed.events if e.id not in collected_ids)
    assert all(b.scheduler.read(run).outcome == "succeeded" for run in runs)
    worker_events = tuple(Transfer.model_validate_json(line) for line in published.splitlines())
    assert {e.id for e in worker_events} <= {e.id for e in collected.events}
    assert all(e.machine == attempts[0].machine for e in collected.events)

    # A different machine's cache cannot make the first server download warm.
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "server-cache"))
    for index, run in enumerate(runs):
        assert (
            b.scheduler.fetch(run, "checkpoint.pt", tmp_path / f"cold-{index}").read_bytes()
            == payload
        )
    cold = b.scheduler.usage()
    replayed_ids = {e.id for e in replayed.events}
    cold_reads = Usage(
        observed_at=cold.observed_at,
        events=tuple(e for e in cold.events if e.id not in replayed_ids),
    )
    # The payload alone: the records fetch consults are already held, and unchanged.
    assert (cold_reads.received_bytes, cold_reads.requests) == (len(payload), 6)
    assert cold_reads.reused_bytes == len(payload)
    for index, run in enumerate(runs):
        assert (
            b.scheduler.fetch(run, "checkpoint.pt", tmp_path / f"warm-{index}").read_bytes()
            == payload
        )
    after = b.scheduler.usage()
    cold_ids = {e.id for e in cold.events}
    warm = Usage(
        observed_at=after.observed_at,
        events=tuple(e for e in after.events if e.id not in cold_ids),
    )
    bulk = Usage(
        observed_at=after.observed_at,
        events=tuple(e for e in after.events if e.purpose != "control"),
    )
    control = Usage(
        observed_at=after.observed_at,
        events=tuple(e for e in after.events if e.purpose == "control"),
    )
    # Inbox + completion per run, each answered "not modified" without a body.
    assert (warm.received_bytes, warm.requests) == (0, 4)
    assert sum(e.received_bytes for e in warm.events if e.purpose == "result") == 0
    assert (bulk.received_bytes, bulk.reused_bytes) == (
        len(archive.getvalue()) + len(http.objects["/source"]) + 1024**2 + len(payload),
        len(http.objects["/source"]) + 1024**2 + 3 * len(payload),
    )
    assert {e.purpose for e in after.events} >= {
        "source",
        "runtime",
        "input",
        "result",
        "control",
    }
    assert sum(e.status == 403 for e in after.events) == 1
    assert control.requests > 0 and control.supplied_bytes > 0
    assert bulk.requests == 8  # runtime, failed source, source, input, 2 uploads, 2 parts
    # Worker publication (each attempt says how it ended before its files), scheduler
    # collection, a running log and public fetches; a start receipt is read once. Each
    # observation of a run also asks, conditionally, whether its out membership changed
    # (`BucketJournal._clear_state`): 8 of these.
    assert control.requests == 50

    assert sum(e.operation == "GET" for e in after.events) == http.requests
    assert after.received_bytes == http.received
    # Usage journal deliveries are not journaled: each would change the journal.
    assert http.posts - sum(e.operation == "POST" for e in after.events) == 5

    # Measure the predecessor's repeated full payload reads. Preserve the same
    # observed control/upload trace so the comparison changes only payload reuse.
    baseline: list[Transfer] = []
    with observe(lambda raw: baseline.append(Transfer.model_validate_json(raw))):
        for path in ("/runtime", "/source", "/source", "/checkpoint", "/checkpoint"):
            assert _send("GET", http.url + path, None, {}).body == http.objects[path]
        http.objects["/result"] = payload
        for _ in range(4):
            assert _send("GET", http.url + "/result", None, {}).body == payload
    unchanged = tuple(
        e for e in after.events if e.operation != "GET" or e.purpose == "control" or e.status == 403
    )
    before = Usage(events=(*baseline, *unchanged), observed_at=after.observed_at)
    assert before.received_bytes - after.received_bytes == len(
        http.objects["/source"]
    ) + 1024**2 + 3 * len(payload)
    assert (before.requests, after.requests) == (62, 58)
    assert after.requests == control.requests + bulk.requests
    own = [b.scheduler.usage(run=run) for run in runs]
    shared = {e.id: e for report in own for e in report.shared_events}
    assert after.received_bytes == sum(report.received_bytes for report in own) + sum(
        e.received_bytes for e in shared.values()
    )
    assert set(shared).isdisjoint(e.id for report in own for e in report.events)
    assert len(shared) == len(own[0].shared_events) == len(own[1].shared_events)

    # Delete the simulated worker and reopen the database: reports need only
    # retained evidence, with no provider/SSH/git/artifact effects.
    b.service.sessions.clear()
    store = open_database(launcher_file(tmp_path))
    counting = Counting(store, b.service)
    restored = Scheduler(store, {})
    requests_before = http.requests
    with counting.record():
        offline = restored.usage()
        offline_run = restored.usage(run=runs[0])
        offline_machine = restored.usage(machine=first.machine)
    assert counting.snapshot() == Counts(database=7)
    assert offline_run == own[0]
    assert offline_machine == after
    assert http.requests == requests_before
    assert offline == after
    assert "unobserved" in " ".join(offline.coverage)
    assert "fixture-private-query" not in offline.model_dump_json()


def test_the_launcher_fetches_a_multipart_output_and_retains_each_part(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The launcher a command opens, with its own bucket send and database; only
    # provisioning, job execution and the bucket's host are fixtures.
    monkeypatch.setattr(downloads, "PART_BYTES", 16)
    b = bench(tmp_path)
    b.scheduler.rent("l4", 1)
    (run,) = b.scheduler.queue(Job(command="true", max_hours=0.25, max_usd=Decimal(1)), rent="l4")
    b.scheduler.tick()
    attempt = b.scheduler.attempts(run)[0]
    session = attempt.session
    root = f"prefix/sessions/{session}/"
    given = b.service.sessions[session]
    packet = given.packet.model_copy(update={"work": tuple(w for w, _ in given.work())})
    http.objects["/" + root + "packet.json"] = packet.model_dump_json().encode()
    http.objects["/" + root + "out/receipt"] = b"started"
    upload = PostForm(url=http.url + "/upload", fields={})
    home = tmp_path / "worker" / session
    courier = Courier(
        home,
        Grant(prefix=root + "out/", form=upload),
        http.url + "/inbox",
        runs={run: Grant(prefix=f"prefix/{run}/", form=upload)},
    )
    payload = b"0123456789" * 4  # three parts
    outputs = home / "attempts" / attempt.id / "outputs"
    outputs.mkdir(parents=True)
    (outputs.parent / "run").write_text(run)
    (outputs.parent / "claim").write_text(b.clock().isoformat())
    (outputs / "checkpoint.pt").write_bytes(payload)
    (outputs / RESULT).write_text(Result().model_dump_json())
    output = Output(
        name="checkpoint.pt", sha256=hashlib.sha256(payload).hexdigest(), size_bytes=len(payload)
    )
    finished = Finished(
        finished_at=b.clock(),
        outcome="succeeded",
        cause=None,
        clocks={},
        outputs=(output,),
        exit_code=0,
    )
    (outputs.parent / "finished.json").write_text(finished.model_dump_json())
    courier.carry_out()
    journal = BucketJournal(
        Storage(name="test", bucket="bucket", prefix="prefix", provider="s3", region="us-west-2"),
        Bucket("bucket", "us-west-2", Keys(access_key="a", secret_key="s"), http.send),
    )
    monkeypatch.setattr(b.service, "observe", journal.observe)
    b.run(1)
    assert b.scheduler.read(run).outcome == "succeeded"

    monkeypatch.setenv("RUNPOD_API_KEY", "fixture")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "a")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    monkeypatch.setattr(client, "_send", http.send)
    before = {e.id for e in b.store.transfers()}
    fetched = client._open(tmp_path).fetch(run, "checkpoint.pt", tmp_path / "fetched")
    assert fetched.read_bytes() == payload
    parts = [e for e in b.store.transfers() if e.id not in before and e.purpose == "result"]
    assert sorted(e.range_start or 0 for e in parts) == [0, 16, 32]
    assert sum(e.received_bytes for e in parts) == len(payload)
    assert {(e.run, e.attempt) for e in parts} == {(run, attempt.id)}
    out_payload = b"published checkpoint"
    member = OutFile(
        key="out/coin.json",
        sha256=hashlib.sha256(out_payload).hexdigest(),
        size_bytes=len(out_payload),
    )
    http.objects[f"/prefix/{run}/out.json"] = OutFiles(files=(member,)).model_dump_json().encode()
    http.objects[f"/prefix/{run}/out/coin.json"] = out_payload
    monkeypatch.setattr(downloads, "PART_BYTES", 1024)
    scheduler = client._open(tmp_path)
    # Warm control records, then count just membership and file retrieval.
    scheduler.fetch(run, "checkpoint.pt", tmp_path / "again")
    before_requests = http.requests
    assert scheduler.fetch(run, "coin.json", tmp_path / "out-member").read_bytes() == out_payload
    # Two control freshness checks, one membership read and one object read.
    assert http.requests - before_requests == 4
    with pytest.raises(
        LauncherError, match="has no output 'missing'; it has: checkpoint.pt, coin.json"
    ):
        scheduler.fetch(run, "missing", tmp_path / "missing")
    http.objects[f"/prefix/{run}/out/coin.json"] = b"wrong"
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "empty-cache"))
    with pytest.raises(StorageUnavailable):
        scheduler.fetch(run, "coin.json", tmp_path / "wrong")


def test_active_cache_capacity_streams_another_digest_without_overfilling(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 4)
    cache = Cache(tmp_path / "cache", max_bytes=12)
    cache.root.mkdir()
    active = cache.root / ("f" * 64 + "-12.partial")
    active.write_bytes(b"reservedsize")
    (cache.root / "locks").mkdir()
    with (cache.root / "locks" / "fff.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = download(http.source(), tmp_path / "result", cache=cache)
        assert result.read_bytes() == b"abcdefghijkl"
        assert list(cache.root.glob("*.partial")) == [active]
    assert active.read_bytes() == b"reservedsize"


class _Bucket:
    """Presigned reads served by a moto bucket, so a job's fetch and a report's read
    reach the same object, counted by one client. Links are the launcher's own."""

    def __init__(self, client: CountedClient, region: str) -> None:
        self.client = client
        self.bucket = Bucket("lab", region, Keys(access_key="a", secret_key="s"))

    def link(self, key: str) -> Download:
        body = self.client.client.get_object(Bucket="lab", Key=key)["Body"].read()
        return Download(
            url=self.bucket.get_url(key, datetime.now(UTC) + timedelta(minutes=1)),
            sha256=hashlib.sha256(body).hexdigest(),
            size_bytes=len(body),
        )

    def send(self, method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        options = {}
        if "Range" in headers:
            options["Range"] = headers["Range"]
        if "If-Match" in headers:
            options["IfMatch"] = headers["If-Match"]
        reply = self.client.get_object(Bucket="lab", Key=urlsplit(url).path[1:], **options)
        data = reply["Body"].read()
        fields = {"etag": reply["ETag"], "content-length": str(len(data))}
        if "ContentRange" in reply:
            fields["content-range"] = reply["ContentRange"]
        return HTTPReply(status=206 if "Range" in options else 200, body=data, headers=fields)


@pytest.mark.parametrize("key", ["run/checkpoints/model.pt", "run/attempts/a1/model.pt"])
@pytest.mark.parametrize("job_first", [True, False])
# boto3 reaches us-east-1 at its legacy global host; the launcher signs regional hosts.
@pytest.mark.parametrize("region", ["us-west-2", "us-east-1"])
def test_a_job_fetch_and_a_report_read_download_once_in_either_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, key: str, job_first: bool, region: str
) -> None:
    boto3 = pytest.importorskip("boto3")
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name=region))
        if region == "us-east-1":
            client.create_bucket(Bucket="lab")
        else:
            client.create_bucket(
                Bucket="lab", CreateBucketConfiguration={"LocationConstraint": region}
            )
        client.put_object(Bucket="lab", Key=key, Body=b"abcdefghijkl")
        bucket = _Bucket(client, region)

        # Each reader opens this computer's cache afresh, as separate processes do.
        def job() -> bytes:
            return download(
                bucket.link(key), tmp_path / "job" / "model.pt", send=bucket.send
            ).read_bytes()

        def report() -> bytes:
            return S3Storage("lab", client=client).get(key)

        first, second = (job, report) if job_first else (report, job)
        assert first() == second() == b"abcdefghijkl"
        # One payload; a mutable object read second by a report is only checked.
        checked = job_first and "checkpoints" not in key
        assert (client.bytes, client.requests) == (12, 2 if checked else 1)

        client.put_object(Bucket="lab", Key=key.replace("model", "other"), Body=b"mnopqrstuvwx")
        if "checkpoints" not in key:
            # A changed object is read again, by either reader, once.
            client.put_object(Bucket="lab", Key=key, Body=b"mnopqrstuvwx")
            assert report() == job() == b"mnopqrstuvwx"
            assert client.bytes == 24


def test_a_failed_refresh_keeps_the_verified_copy_and_recovers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    boto3 = pytest.importorskip("boto3")
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))

    class Flaky(CountedClient):
        failures = 0

        def get_object(self, **fields: Any) -> Any:
            if self.failures:
                self.failures -= 1
                raise ConnectionError("interrupted")
            return super().get_object(**fields)

    with mock_aws():
        client = Flaky(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="lab")
        storage = S3Storage("lab", client=client)
        storage.put("run/manifest.json", b"first")
        assert storage.get("run/manifest.json") == b"first"
        storage.put("run/manifest.json", b"second")
        client.failures = 1
        with limit_time(30):
            with pytest.raises(StorageUnavailable):
                storage.get("run/manifest.json")
            assert (storage.cache.root / Content.of(b"first").name).read_bytes() == b"first"
            assert storage.get("run/manifest.json") == b"second"
    assert client.bytes == 5 + 6


def test_changed_and_corrupt_bucket_objects_are_read_again(tmp_path: Path) -> None:
    boto3 = pytest.importorskip("boto3")
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="lab")
        storage = S3Storage("lab", client=client)
        storage.put("run/manifest.json", b"first")
        assert [storage.get("run/manifest.json") for _ in range(2)] == [b"first"] * 2
        assert client.bytes == 5  # the second read asked only whether it changed
        storage.put("run/manifest.json", b"second")
        assert storage.get("run/manifest.json") == b"second"
        held = storage.cache.root / Content.of(b"second").name
        held.chmod(0o644)
        held.write_bytes(b"secoNd")
        assert storage.get("run/manifest.json") == b"second"
    assert client.bytes == 5 + 6 + 6


def test_ranges_of_a_held_block_are_read_locally_until_it_is_corrupted(tmp_path: Path) -> None:
    boto3 = pytest.importorskip("boto3")
    body = bytes(range(256)) * 64
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="lab")
        storage = S3Storage("lab", client=client, cache=Cache(tmp_path / "cache"))
        key = "run/metrics/2-00000000-00000000-abcdef123456.blk"
        storage.put(key, body)
        assert storage.get(key) == body
        assert [storage.get_range(key, at, 16) for at in (0, 100, 200)] == [
            body[at : at + 16] for at in (0, 100, 200)
        ]
        assert client.bytes == len(body)  # every range from the block held whole
        held = storage.cache.root / Content.of(body).name
        held.chmod(0o644)
        held.write_bytes(b"\0" * len(body))
        assert storage.get_range(key, 100, 16) == body[100:116]
        assert client.bytes == len(body) + 16  # the corrupt copy is discarded, the range read
        assert not held.exists()


class _Held:
    """Content a test already has, read without a network."""

    def __init__(self, body: bytes) -> None:
        self.body = body
        self.read_bytes = 0
        self.artifact = Artifact(
            location=f"https://lab.example/{Content.of(body).name}",
            sha256=hashlib.sha256(body).hexdigest(),
            size_bytes=len(body),
        )

    def read(self, start: int, end: int | None, etag: str | None) -> Fetched:
        body = self.body[start : None if end is None else end + 1]
        self.read_bytes += len(body)
        return Fetched(body=body, etag=hashlib.sha256(self.body).hexdigest())

    def changed(self, etag: str) -> Fetched | None:
        return None

    def reused(self, size_bytes: int, start: int | None, end: int | None) -> None:
        pass


def test_many_small_entries_leave_one_file_each(tmp_path: Path) -> None:
    cache = Cache(tmp_path / "cache")
    bodies = [f"block {n}".encode() for n in range(300)]
    for body in bodies:
        assert cache.read(_Held(body).artifact, _Held(body)) == body
    assert cache.read(_Held(bodies[0]).artifact, _Held(bodies[0])) == bodies[0]
    # Content, then the capacity lock and the usage note; locks come from a fixed set.
    files = [p for p in cache.root.iterdir() if p.is_file()]
    assert len(files) == len(bodies) + 2
    assert len(list((cache.root / "locks").iterdir())) <= 16**3


def test_bytes_removed_behind_the_cache_are_measured_before_it_refuses(tmp_path: Path) -> None:
    cache = Cache(tmp_path / "cache", max_bytes=24)
    first, second, third = b"abcdefghijkl", b"mnopqrstuvwx", b"yz0123456789"
    for body in (first, second):
        cache.place(_Held(body).artifact, tmp_path / "out", _Held(body))
    (cache.root / Content.of(first).name).unlink()
    cache.place(_Held(third).artifact, tmp_path / "out", _Held(third))
    assert (cache.root / Content.of(third).name).read_bytes() == third
    held = [p for p in cache.root.iterdir() if p.is_file() and "-" in p.name]
    assert sum(p.stat().st_size for p in held) <= 24


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("max_bytes", [0, 64])
def test_ranges_preserve_requested_versions_at_one_location(
    tmp_path: Path, reverse: bool, max_bytes: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 2)
    sources = [_Held(b"abcdef"), _Held(b"UVWXYZ")]
    if reverse:
        sources.reverse()
    artifacts = [
        source.artifact.model_copy(update={"location": "https://lab.example/result"})
        for source in sources
    ]
    root = tmp_path / "cache"
    for source, artifact in zip(sources, artifacts, strict=True):
        cache = Cache(root, max_bytes=max_bytes)
        assert cache.read(artifact, source, start=1, length=2) == source.body[1:3]

    # Reopening the cache must preserve each version, including for whole reads.
    for source, artifact in zip(sources, artifacts, strict=True):
        cache = Cache(root, max_bytes=max_bytes)
        assert cache.read(artifact, source) == source.body
        assert cache.read(artifact, source, start=2, length=3) == source.body[2:5]
        if max_bytes:
            assert source.read_bytes == len(source.body)


def test_a_range_verifies_the_requested_digest_before_exposing_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(engine, "_RANGE_BYTES", 2)
    expected, wrong = _Held(b"abcdef"), _Held(b"abcdeX")
    cache = Cache(tmp_path / "cache")
    # The requested range matches; corruption elsewhere still invalidates the version.
    with pytest.raises(engine.ContentMismatch):
        cache.read(expected.artifact, wrong, start=1, length=2)
    assert cache.read(expected.artifact, expected, start=1, length=2) == b"bc"


def test_a_range_never_exposes_corrupted_cached_content(tmp_path: Path) -> None:
    source = _Held(b"abcdef")
    cache = Cache(tmp_path / "cache")
    assert cache.read(source.artifact, source) == source.body
    held = cache.root / Content.of(source.body).name
    held.chmod(0o644)
    held.write_bytes(b"aXXdef")
    assert cache.read(source.artifact, source, start=1, length=2) == b"bc"
    assert source.read_bytes == 2 * len(source.body)


def test_a_range_past_the_recorded_length_is_refused_before_reading(tmp_path: Path) -> None:
    source = _Held(b"abcdef")
    with pytest.raises(ValueError, match="past"):
        Cache(tmp_path / "cache").read(source.artifact, source, start=4, length=3)
    assert source.read_bytes == 0


def test_one_artifact_at_two_locations_is_read_once(tmp_path: Path) -> None:
    source = _Held(b"abcdef")
    cache = Cache(tmp_path / "cache")
    elsewhere = source.artifact.model_copy(update={"location": "https://mirror.example/result"})
    assert cache.read(source.artifact, source) == cache.read(elsewhere, source) == source.body
    assert cache.read(elsewhere, source, start=1, length=2) == b"bc"
    assert source.read_bytes == len(source.body)


def test_held_content_survives_eviction_until_its_holder_releases_it(tmp_path: Path) -> None:
    cache = Cache(tmp_path / "cache", max_bytes=12)
    first, second = b"abcdefghijkl", b"mnopqrstuvwx"
    kept = Content.of(first)
    held = cache.hold(_Held(first).artifact, _Held(first), holder="s1", staging=tmp_path / "a")
    assert held == cache.root / kept.name and held.stat().st_mode & 0o777 == 0o444
    cache.place(_Held(second).artifact, tmp_path / "second", _Held(second))
    assert held.read_bytes() == first
    assert not (cache.root / Content.of(second).name).exists()  # streamed, not kept
    cache.release("s1")
    cache.place(_Held(second).artifact, tmp_path / "second", _Held(second))
    assert not held.exists()
    assert (cache.root / Content.of(second).name).read_bytes() == second
    assert not (tmp_path / "a").exists()  # held in place: nothing was copied


def test_held_content_is_verified_when_asked_for_and_discarded_when_corrupt(
    tmp_path: Path,
) -> None:
    cache = Cache(tmp_path / "cache")
    source = _Held(b"abcdef")
    held = cache.hold(source.artifact, source, holder="s1", staging=tmp_path / "a")
    content = Content.of(source.body)
    assert cache.held(content) == held
    held.chmod(0o644)
    held.write_bytes(b"aXXdef")
    assert cache.held(content) is None
    assert not held.exists()


def test_held_content_is_hashed_once_while_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _Held(bytes(range(256)) * 64)
    Cache(tmp_path / "cache").read(source.artifact, source)
    hashed: list[Path] = []
    digest = engine._digest

    def counted(path: Path) -> str:
        hashed.append(path)
        return digest(path)

    monkeypatch.setattr(engine, "_digest", counted)
    cache = Cache(tmp_path / "cache")
    content = Content.of(source.body)
    assert cache.read(source.artifact, source) == source.body
    assert [cache.read(source.artifact, source, start=at, length=16) for at in (0, 100)] == [
        source.body[at : at + 16] for at in (0, 100)
    ]
    assert cache.held(content) is not None
    cache.place(source.artifact, tmp_path / "placed", source)
    assert len(hashed) == 1
    held = cache.root / content.name
    held.chmod(0o644)
    held.write_bytes(b"\0" * len(source.body))
    assert cache.read(source.artifact, source, start=100, length=16) == source.body[100:116]
    assert len(hashed) == 3  # the rewritten copy, then its replacement
    assert source.read_bytes == len(source.body) * 2


def test_worker_source_and_input_share_verified_transport_bytes(
    http: HTTP,
    tmp_path: Path,
) -> None:
    home = tmp_path / "sessions" / "worker-session"
    target = home / "sources/source.tar"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"unverified stale input")
    courier = Courier(
        home, Grant(prefix="out/", form=PostForm(url=http.url + "/upload", fields={})), "unused"
    )
    weights = http.source()
    courier.fetch(Fetch(sources={"source": http.source()}, inputs=(weights,)))
    assert target.read_bytes() == b"abcdefghijkl"
    assert not (home / "inputs" / weights.sha256).exists()  # held in the cache, not copied
    held = Cache().held(Content.of(b"abcdefghijkl"))
    assert held is not None and held.read_bytes() == b"abcdefghijkl"
    events = [
        Transfer.model_validate_json(line)
        for line in (home / "usage.jsonl").read_text().splitlines()
    ]
    assert sum(e.received_bytes for e in events if e.purpose == "source") == 12
    assert sum(e.reused_bytes for e in events if e.purpose == "input") == 12
    assert (http.requests, http.received) == (1, 12)


def test_unchanged_inbox_polls_leave_no_log_lines_or_usage(http: HTTP, tmp_path: Path) -> None:
    home = tmp_path / "sessions" / "polled"
    (home / "stop").mkdir(parents=True)
    http.objects["/inbox"] = Inbox().model_dump_json().encode()
    form = Grant(prefix="out/", form=PostForm(url=http.url + "/upload", fields={}))
    courier = Courier(home, form, http.url + "/inbox")
    log = tmp_path / "worker.log"
    with log_to(log):
        for _ in range(5):
            courier.bring_in()
        http.objects["/inbox"] = Inbox(stop=("attempt",)).model_dump_json().encode()
        for _ in range(5):
            courier.bring_in()
    assert http.requests == 10
    # Unchanged polls are answered without a body: each version's bytes arrive once.
    assert http.received == len(Inbox().model_dump_json()) + len(
        Inbox(stop=("attempt",)).model_dump_json()
    )
    lines = [line.split(" ", 1)[1] for line in log.read_text().splitlines()]
    assert lines == ["inbox: 0 work, 0 to stop", "inbox: 0 work, 1 to stop"]  # changes only
    events = [
        Transfer.model_validate_json(line)
        for line in (home / "usage.jsonl").read_text().splitlines()
    ]
    assert [(e.operation, e.status) for e in events] == [("GET", 200), ("GET", 200)]
    assert (home / "stop" / "attempt").exists()


def test_polling_a_session_reads_each_version_of_its_files_once(http: HTTP, tmp_path: Path) -> None:
    b = bench(tmp_path)
    (run,) = b.scheduler.launch(Job(command="true", max_hours=1, max_usd=Decimal(1)), rent="l4")
    attempt = b.scheduler.attempts(run)[0]
    b.scheduler.tick()
    fake = b.service.sessions[attempt.session]
    packet = fake.packet.model_copy(update={"work": tuple(w for w, _ in fake.work())})
    session = f"/p/sessions/{attempt.session}/"
    http.objects[session + "packet.json"] = packet.model_dump_json().encode()
    http.objects[session + "inbox.json"] = Inbox().model_dump_json().encode()
    http.objects[session + "out/receipt"] = b"1234"
    lines = b"worker log line\n" * 100
    http.objects[session + "out/" + log_piece(WORKER_LOG, 0)] = lines
    http.objects[session + "out/worker-log.json"] = (
        WorkerLog(ends=(len(lines),)).model_dump_json().encode()
    )
    http.objects[session + "out/usage.jsonl"] = b""
    record = f"/p/{run}/attempts/{attempt.id}.json"
    started = AttemptRecord(started_at=datetime.now(UTC))
    first = b"step 1\n" * 1000
    http.objects[f"/p/{run}/" + log_piece(attempt_log(attempt.id), 0)] = first
    http.objects[record] = (
        started.model_copy(update={"log_ends": (len(first),)}).model_dump_json().encode()
    )
    journal = BucketJournal(
        Storage(name="test", bucket="test", provider="s3", region="r", prefix="p"),
        Bucket("test", "r", Keys(access_key="a", secret_key="s"), http.send),
    )
    written = sum(len(body) for key, body in http.objects.items() if key.startswith("/p/"))

    def poll() -> None:
        for _ in range(10):
            journal.observe(attempt.session)
            journal.logs(attempt.session, attempt.id)
            journal.logs(attempt.session, producer="worker")

    poll()
    assert http.received == written  # ten polls read each file once
    second = b"step 2\n" * 1000
    http.objects[f"/p/{run}/" + log_piece(attempt_log(attempt.id), len(first))] = second
    http.objects[record] = (
        started.model_copy(update={"log_ends": (len(first), len(first) + len(second))})
        .model_dump_json()
        .encode()
    )
    more = b"worker log line\n" * 10
    http.objects[session + "out/" + log_piece(WORKER_LOG, len(lines))] = more
    worker_record = WorkerLog(ends=(len(lines), len(lines) + len(more))).model_dump_json()
    http.objects[session + "out/worker-log.json"] = worker_record.encode()
    poll()
    # Only the new records and the new pieces; the first pieces are never read again.
    added = len(http.objects[record]) + len(second) + len(worker_record) + len(more)
    assert http.received == written + added
    assert journal.logs(attempt.session, attempt.id).text == (first + second).decode()
    assert journal.logs(attempt.session, producer="worker").text == (lines + more).decode()


def test_a_failed_delivery_leaves_how_the_job_ended_and_says_why(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A delivery that never completes must not hide the job's exit, nor its own failure."""
    home = tmp_path / "sessions" / "stuck"
    attempt = home / "attempts" / "a1"
    (attempt / "outputs").mkdir(parents=True)
    (attempt / "run").write_text("pass")
    (attempt / "log").write_text("1800/1800 matches played\n")
    (attempt / "finished.json").write_text(
        Finished(
            finished_at=datetime.now(UTC), outcome="succeeded",
            cause=None, clocks={}, outputs=(), exit_code=0,
        ).model_dump_json()
    )  # fmt: skip
    worker_log = tmp_path / "worker.log"
    upload = http.url + "/upload"
    courier = Courier(
        home,
        Grant(prefix="sessions/stuck/out/", form=PostForm(url=upload, fields={})),
        "unused",
        runs={"pass": Grant(prefix="pass/", form=PostForm(url=upload, fields={}))},
        worker_log=worker_log,
    )

    def stalled(run: str, done: bool) -> None:
        raise StorageUnavailable("PUT: no reply")

    monkeypatch.setattr(courier, "_track", stalled)
    with log_to(worker_log), pytest.raises(StorageUnavailable):
        courier.carry_out()
    record = AttemptRecord.model_validate_json(http.objects["/pass/attempts/a1.json"])
    assert not record.delivered and record.exited is not None
    assert record.exited.exit_code == 0
    # The worker's log and usage still go out, carrying the reason.
    told = b"".join(
        body
        for key, body in http.objects.items()
        if key.startswith("/sessions/stuck/out/worker.log/")
    )
    assert b"output delivery" in told
    assert "/sessions/stuck/out/usage.jsonl" in http.objects

    # Delivered at last, its record stays delivered: no later pass sends it again.
    monkeypatch.undo()
    courier.carry_out()
    delivered = http.objects["/pass/attempts/a1.json"]
    assert AttemptRecord.model_validate_json(delivered).delivered
    sent = http.requests
    courier.carry_out()
    assert http.requests == sent


@pytest.mark.parametrize("fault", ["silent-headers", "silent-body"])
def test_storage_socket_timeout_retries_and_recovers(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    monkeypatch.setenv("ETUDE_STORAGE_TIMEOUT_SECONDS", "0.1")
    http.fault = fault
    events: list[str] = []
    log = tmp_path / "retry.log"
    with log_to(log), observe(events.append), pytest.raises(StorageUnavailable):
        read(http.url + "/payload?X-Amz-Signature=private")
    assert http.requests == 3
    failed = [Transfer.model_validate_json(event) for event in events]
    assert len(failed) == 3 and all(not event.completed for event in failed)
    assert log.read_text().count("retrying") == 2
    assert "private" not in log.read_text()
    http.fault = ""
    # The short allowance forces the outage; healthy recovery uses the default
    # so counting requests does not depend on local scheduling within 100 ms.
    monkeypatch.delenv("ETUDE_STORAGE_TIMEOUT_SECONDS")
    assert read(http.url + "/payload") == b"abcdefghijkl"
    assert http.requests == 4


@pytest.mark.parametrize("final", [False, True])
def test_courier_delivers_retained_files_after_socket_timeout(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, final: bool
) -> None:
    monkeypatch.setenv("ETUDE_STORAGE_TIMEOUT_SECONDS", "0.1")
    home = tmp_path / "worker/sessions/session"
    attempt = home / "attempts/attempt"
    attempt.mkdir(parents=True)
    (attempt / "run").write_text("run")
    track = home.parent.parent / "track/run"
    track.mkdir(parents=True)
    payload = track / "run.json"
    payload.write_bytes(b'{"retained":true}')
    grant = Grant(prefix="run/", form=PostForm(url=http.url + "/upload", fields={}))
    courier = Courier(home, grant, "unused", runs={"run": grant})
    http.fault = "silent-upload"
    log = tmp_path / "delivery.log"
    with log_to(log):
        with pytest.raises(StorageUnavailable):
            courier.carry_out()
        assert payload.read_bytes() == b'{"retained":true}'
        assert "/run/run.json" not in http.objects
        assert http.posts == 2  # one run upload, then the retained usage journal
        http.fault = ""
        courier.carry_out(final=final)
    assert http.objects["/run/run.json"] == payload.read_bytes()
    assert http.posts == 5  # retained file, attempt record, usage
    assert "has not succeeded for" in log.read_text()
    assert ("recovered after" in log.read_text()) is (not final)


@pytest.mark.parametrize("fault", ["silent-body", "interrupted-body"])
def test_sdk_storage_failure_retains_files_and_recovers(
    http: HTTP, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    monkeypatch.setenv("ETUDE_STORAGE_TIMEOUT_SECONDS", "0.1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "fixture")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fixture")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", http.url)
    monkeypatch.setenv("AWS_MAX_ATTEMPTS", "1")
    storage = S3Storage("bucket", cache=Cache(tmp_path / "cache"))
    assert storage.client.meta.config.connect_timeout == 0.1
    assert storage.client.meta.config.read_timeout == 0.1
    root = tmp_path / "runs/run"
    root.mkdir(parents=True)
    body = RunRecord(id="run").model_dump_json().encode()
    (root / "run.json").write_bytes(body)
    files = RunFiles(root)
    destination = StorageDestination(storage)
    http.fault = "silent-upload"
    assert ship(files, "run", destination) == "unavailable: StorageUnavailable"
    assert (root / "run.json").read_bytes() == body
    assert "/bucket/run/run.json" not in http.objects
    assert http.posts == 1
    http.fault = ""
    assert ship(files, "run", destination) is None
    assert http.objects["/bucket/run/run.json"] == (root / "run.json").read_bytes()
    assert ship(files, "run", destination) is None
    assert http.posts == 2
    http.fault = fault
    with pytest.raises(StorageUnavailable):
        storage.get("run/run.json")
    assert http.requests == 3
    http.fault = ""
    assert storage.get("run/run.json") == (root / "run.json").read_bytes()
    assert http.requests == 4
    with pytest.raises(FileNotFoundError):
        storage.get("absent")
    assert http.requests == 5  # a missing object is never retried or treated as an outage
    http.objects["/bucket/another"] = b"uncached body"
    http.fault = "silent-body"
    with limit_time(0.03), pytest.raises(StorageUnavailable):
        storage.get("another")
    assert http.requests == 6  # no fresh retry allowance after caller expiry


def test_sdk_closes_a_response_that_arrives_after_caller_expiry(tmp_path: Path) -> None:
    boto3 = pytest.importorskip("boto3")
    release, closed = threading.Event(), threading.Event()

    class Body(io.BytesIO):
        def close(self) -> None:
            super().close()
            closed.set()

    body = Body(b"late response")

    class Late(CountedClient):
        def get_object(self, **fields: Any) -> Any:
            self.requests += 1
            release.wait()
            return {"Body": body}

    with mock_aws():
        client = Late(boto3.client("s3", region_name="us-east-1"))
        storage = S3Storage("lab", client=client, cache=Cache(tmp_path / "cache"))
        try:
            with limit_time(0.1), pytest.raises(StorageUnavailable):
                storage.get("late")
        finally:
            release.set()
            assert closed.wait(timeout=5)
        assert client.requests == 1
        assert body.closed
        assert not (storage.cache.root / Content.of(b"late response").name).exists()


def test_storage_socket_allowance_scales_whole_body_uploads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ETUDE_STORAGE_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("ETUDE_STORAGE_BYTES_PER_SECOND", raising=False)
    assert socket_timeout() == 60
    assert socket_timeout(64 * 1024**2) == 124
    monkeypatch.setenv("ETUDE_STORAGE_TIMEOUT_SECONDS", "120")
    monkeypatch.setenv("ETUDE_STORAGE_BYTES_PER_SECOND", "524288")
    assert socket_timeout(64 * 1024**2) == 248
    for name in ("ETUDE_STORAGE_TIMEOUT_SECONDS", "ETUDE_STORAGE_BYTES_PER_SECOND"):
        with monkeypatch.context() as invalid:
            invalid.setenv(name, "nan")
            with pytest.raises(ValueError, match="positive and finite"):
                socket_timeout()


def test_status_delivery_age_uses_only_retained_successful_writes(tmp_path: Path) -> None:
    b = bench(tmp_path)
    (run,) = b.scheduler.queue(Job(command="train", max_hours=1, max_usd=Decimal(1)), rent="l4")
    b.scheduler.tick()
    attempt = b.scheduler.attempts(run)[0]
    good = Transfer(
        id="success",
        observed_at=b.clock(),
        backend="fixture",
        key="run/metrics",
        operation="PUT",
        purpose="report",
        attempt=attempt.id,
        completed=True,
        status=200,
    )
    b.store.retain_transfer(good)
    b.clock.advance(120)
    for identity, fields in (
        ("failed", {"completed": False}),
        ("denied", {"status": 403}),
        ("read", {"operation": "GET"}),
        ("different-attempt", {"attempt": "another"}),
    ):
        b.store.retain_transfer(
            good.model_copy(update={"id": identity, "observed_at": b.clock(), **fields})
        )
    counting = Counting(b.store, b.service)
    with counting.record():
        status = b.scheduler.read(run)
    counts = counting.snapshot()
    assert (counts.provider, counts.bucket, counts.ssh, counts.git) == (0, 0, 0, 0)
    assert status.delivery_age_seconds == 120
    assert "no delivery confirmed for 2.0 minutes" in str(status)
    assert "collection may be stale" in str(status)
    b.store.retain_transfer(good.model_copy(update={"id": "recovered", "observed_at": b.clock()}))
    assert b.scheduler.read(run).delivery_age_seconds == 0
    assert b.store.last_delivery(attempt.id) == b.clock()
    plan = query_plan(b.store, lambda: b.store.last_delivery(attempt.id))
    assert any("USING INDEX transfers_delivery" in step for step in plan)
    b.store.close()


def test_directory_fetch_verifies_out_members_and_prefers_attempt_outputs(tmp_path: Path) -> None:
    journal = DirectoryJournal(tmp_path / "sessions")
    attempt = tmp_path / "sessions/s/attempts/a"
    outputs = attempt / "outputs"
    outputs.mkdir(parents=True)
    (attempt / "run").write_text("experiment/train@0")
    output = Output(name="same.json", sha256=hashlib.sha256(b"attempt").hexdigest(), size_bytes=7)
    (outputs / output.name).write_bytes(b"attempt")
    (attempt / "finished.json").write_text(
        Finished(
            finished_at=datetime.now(UTC),
            outcome="succeeded",
            cause=None,
            clocks={},
            outputs=(output,),
            exit_code=0,
        ).model_dump_json()
    )
    folder = tmp_path / "track/experiment/train@0"
    (folder / "out").mkdir(parents=True)
    members = tuple(
        OutFile(key=f"out/{name}", sha256=hashlib.sha256(b"out").hexdigest(), size_bytes=3)
        for name in ("same.json", "coin.json")
    )
    for member in members:
        (folder / member.key).write_bytes(b"out")
    (folder / "out.json").write_text(OutFiles(files=members).model_dump_json())
    assert journal.fetch("s", "a", "same.json", tmp_path / "fetched").read_bytes() == b"attempt"
    assert journal.fetch("s", "a", "coin.json", tmp_path / "fetched").read_bytes() == b"out"
    with pytest.raises(
        LauncherError, match="has no output 'missing'; it has: same.json, coin.json"
    ):
        journal.fetch("s", "a", "missing", tmp_path / "fetched")
    (folder / "out/coin.json").write_bytes(b"bad")
    with pytest.raises(LauncherError, match="no longer matches"):
        journal.fetch("s", "a", "coin.json", tmp_path / "corrupted")
    assert not (tmp_path / "corrupted/coin.json").exists()


def test_unknown_fetch_lists_at_most_twenty_names(tmp_path: Path) -> None:
    members = tuple(OutFile(key=f"out/file{i}", sha256="a" * 64, size_bytes=0) for i in range(23))
    with pytest.raises(LauncherError) as failure:
        select_output("run", "missing", (), lambda: OutFiles(files=members))
    assert str(failure.value).endswith("file19, and 3 more")
    assert "file20" not in str(failure.value)


def test_worker_cache_bound_stays_fixed_across_owned_host_sessions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    cache_root = Cache().root
    cache_root.mkdir(parents=True, exist_ok=True)
    disk_total = 1_000_000
    disk_free = disk_total

    class _Usage(NamedTuple):
        total: int
        used: int
        free: int

    def fake_usage(path: Path) -> _Usage:
        return _Usage(disk_total, disk_total - disk_free, disk_free)

    monkeypatch.setattr(shutil, "disk_usage", fake_usage)
    # First session sees empty cache: bound is half the disk.
    first = _cache()
    assert first.max_bytes == disk_total // 2
    # Across subsequent sessions as cached files grow and free space shrinks by the same amount,
    # the bound stays fixed at (held + free) // 2 instead of ratcheting toward the whole disk.
    for index in range(3):
        size = 150_000
        (cache_root / f"item-{index}").write_bytes(b"x" * size)
        disk_free -= size
        assert _cache().max_bytes == disk_total // 2
