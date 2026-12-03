"""Hosted pages and reports from published worker evidence in PostgreSQL."""

from __future__ import annotations

import hmac
import json
import os
import secrets
import select
import shlex
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Collection, Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from http.client import HTTPConnection, RemoteDisconnected
from http.server import ThreadingHTTPServer
from importlib.metadata import distribution
from pathlib import Path
from types import SimpleNamespace
from typing import Literal
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

import boto3  # type: ignore[import-untyped]
import duckdb
import psycopg
import pytest
from moto import mock_aws
from psycopg.abc import Params
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import ConnectionPool

from etude import publisher
from etude.block_file import parse, tail_key
from etude.cache import Cache, Content
from etude.checkpoints import CheckpointRecord
from etude.cli import main
from etude.errors import EtudeError, LauncherError, sanitize
from etude.eval.block import Block, file_key
from etude.eval.query import _CHECKPOINT_PRODUCERS, _open_statsdb, read_blobs, statsdb
from etude.eval.records import Environment, Match, Rollup, Version, checkpoint_player
from etude.eval.result import Result, Row
from etude.eval.tournament import StoredRuns, _open_evaluation
from etude.launch.database import launcher_file
from etude.launch.executor import local as local_executor
from etude.launch.records import OnDemand
from etude.launch.records import Storage as Place
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import AttemptRecord, Bootstrap, Delivery, Finished, Inbox, Packet, Work
from etude.launch.ssh import AddRequest, StartRequest
from etude.launch.ssh_boot import handle_add
from etude.launch.storage.s3 import Grant, PostForm
from etude.launch.storage.transport import HTTPReply
from etude.launch.worker.attempts import _attempt, publish_attempt
from etude.launch.worker.courier import Courier
from etude.launch.worker.courier import run as run_in_pod
from etude.page import DEFAULT_REPORT, Page, RunCharts, experiment_files, run_chart_data
from etude.push import (
    MAX_FILE_BYTES,
    MAX_GRANT_SECONDS,
    MAX_OBSERVATION_BYTES,
    AttemptContext,
    AttemptExit,
    AttemptObservation,
    BlockObject,
    ConsoleObservation,
    IssuerKey,
    SealedBlock,
    ServerGrant,
    ServerGrantTarget,
    ServerSigner,
    decode_key,
    encode_key,
    run_file,
)
from etude.records import (
    ArtifactRef,
    Clock,
    Continuation,
    RunCounters,
    RunOutcome,
    RunProgress,
    RunRecord,
    RunWriter,
)
from etude.report import Matches, Report
from etude.run import RunListing
from etude.server import reports as server_reports
from etude.server import store as postgres_store
from etude.server.http import EtudeServer, _ServerHandler, serve
from etude.server.keys import create_key, generate_encryption_key
from etude.server.pages import Pages
from etude.server.postgres import connection_string
from etude.server.store import ServerStore, _open_bucket, _report_evidence, _storage_location
from etude.spec import Job, RunRequest, Until
from etude.storage import DirectoryStorage, S3Storage, Storage, probe_artifact, read_artifact
from etude.storage_timeout import StorageUnavailable
from etude.train.block import Builder, encode
from etude.train.read import RunData, read, read_all
from etude.train.records import RowTable, TablePoint
from tests.eval.games import play_with_evidence, play_with_large_pack
from tests.eval.playing import play_tournament
from tests.eval.test_blocks import deals, pair
from tests.experiments import authored
from tests.launch.fake import L4, bench, open_database
from tests.launch.test_runpod_machines import Storage as BucketTransport
from tests.launch.test_runpod_machines import cloud, released, tracked_repository
from tests.launch.test_worker_attempts import local
from tests.run.storage import CountedClient
from tests.test_eval_groups import tournament
from tests.train.tracking import open_run

KEY = IssuerKey.generate()


@pytest.fixture
def postgres(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    # The test wheel supplies PostgreSQL locally even when the host has only libpq.
    binaries = Path(str(distribution("pgserver").locate_file("pgserver/pginstall/bin")))
    data = tmp_path / "postgres"
    subprocess.run(
        [
            binaries / "initdb",
            "-D",
            data,
            "-U",
            "etude",
            "-A",
            "trust",
            "--no-locale",
            "--encoding=UTF8",
        ],
        check=True,
        capture_output=True,
    )
    # A short, private socket path also fits Darwin's sockaddr_un.
    with tempfile.TemporaryDirectory(dir="/tmp") as socket:
        subprocess.run(
            [
                binaries / "pg_ctl",
                "-D",
                data,
                "-l",
                tmp_path / "sql.log",
                "-o",
                f"-k {socket} -c listen_addresses='' -c log_statement=all "
                "-c log_parameter_max_length=0",
                "-w",
                "start",
            ],
            check=True,
            capture_output=True,
        )
        try:
            url = "postgresql://etude@/postgres?" + urlencode({"host": socket})
            monkeypatch.setenv("ETUDE_SERVER_DATABASE_URL", url)
            monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
            monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
            assert main(["server", "upgrade"]) == 0
            create_key(url, KEY, owner="fixture", roots=("*",))
            yield url
        finally:
            subprocess.run(
                [binaries / "pg_ctl", "-D", data, "-m", "immediate", "-w", "stop"],
                check=True,
                capture_output=True,
            )


@contextmanager
def _server(
    probe: Path, port: int = 0, *, file: Path | None = None, host: str = "127.0.0.1"
) -> Iterator[str]:
    with subprocess.Popen(
        [
            Path(sys.executable).with_name("etude"),
            "server",
            "run",
            *(["--experiments", str(file)] if file else []),
            "--host",
            host,
            "--port",
            str(port),
        ],
        stdout=subprocess.PIPE,
        text=True,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(probe), os.getenv("PYTHONPATH", "")]),
        },
    ) as process:
        try:
            assert process.stdout and select.select([process.stdout], [], [], 20)[0]
            origin = process.stdout.readline().strip().rstrip("/")
            assert origin.startswith("http://127.0.0.1:")
            yield origin
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                raise


def _get(url: str) -> str:
    with urlopen(url, timeout=5) as response:
        return bytes(response.read()).decode()


def _printed_link(output: str) -> str:
    (link,) = (
        line.removeprefix("server: ") for line in output.splitlines() if line.startswith("server: ")
    )
    return link


def _run_uid(root: Path) -> str:
    record = RunRecord.read(root)
    assert record is not None and record.uid is not None
    return record.uid


def _wait_for(predicate: Callable[[], bool]) -> None:
    until = time.monotonic() + 5
    while time.monotonic() < until:
        if predicate():
            return
        time.sleep(0.05)
    assert predicate()


def _wait_projection(postgres: str, *uids: str) -> None:
    with psycopg.connect(postgres, autocommit=True) as db:

        def projected() -> bool:
            rows = db.execute(
                "SELECT published_rev=projection_rev FROM runs WHERE uid=ANY(%s)", (list(uids),)
            ).fetchall()
            return rows == [(True,)] * len(uids)

        _wait_for(projected)


def _training(html: str) -> Page:
    payload = html.split('<script type="application/json" id="data">')[1].split("</script>")[0]
    return Page.model_validate_json(payload, extra="ignore")


def _observation_version(html: str) -> str:
    return html.split('data-version="', 1)[1].split('"', 1)[0]


def _card_charts(html: str) -> dict[str, list[dict[str, object]]]:
    charts = {}
    for article in html.split('data-experiment="')[1:]:
        name, _, body = article.partition('"')
        body = body.split("</article>", 1)[0]
        _, _, payload = body.partition('<div class="card-charts"><script type="application/json">')
        if payload:
            charts[name] = json.loads(payload.split("</script>", 1)[0])
    return charts


def _post(
    origin: str,
    token: str,
    key: str | None,
    body: bytes,
    *,
    length: int | None = None,
    route: str | None = None,
) -> int:
    request = Request(
        origin + (route or ("/api/files" if key else "/api/attempts")),
        data=body,
        headers={
            "Authorization": "Bearer " + token,
            "Content-Type": "application/octet-stream" if key else "application/json",
            "Content-Length": str(len(body) if length is None else length),
            "X-Etude-Key": key or "",
            "X-Etude-Sha256": sha256(body).hexdigest(),
            "X-Etude-Modified-At": datetime.now(UTC).isoformat(),
        },
    )
    try:
        with urlopen(request, timeout=5) as response:
            return int(response.status)
    except HTTPError as error:
        error.close()
        return error.code


def _post_block(
    origin: str,
    token: str,
    key: str,
    body: bytes,
    objects: Mapping[str, bytes],
) -> tuple[int, str]:
    now = datetime.now(UTC)
    seal = SealedBlock(
        key=key,
        sha256=sha256(body).hexdigest(),
        modified_at=now,
        body=body.decode(),
        objects=tuple(
            BlockObject(
                key=name, sha256=sha256(data).hexdigest(), size_bytes=len(data), modified_at=now
            )
            for name, data in objects.items()
        ),
    )
    return _receipt(origin, token, seal)


def _receipt(origin: str, token: str, seal: SealedBlock | BlockObject) -> tuple[int, str]:
    request = Request(
        origin + "/api/blocks",
        data=seal.model_dump_json().encode(),
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=5) as response:
            return int(response.status), response.read().decode()
    except HTTPError as error:
        with error:
            return error.code, error.read().decode()


@contextmanager
def _live_server(
    postgres: str,
    file: Path | None,
    *,
    audience: str | None = None,
    request_timeout: float = 10,
    request_limit: int = 8,
) -> Iterator[str]:
    """A loopback server accepting grants from issuer keys, such as `KEY`."""
    store = ServerStore(postgres, file)
    try:
        with EtudeServer(
            ("127.0.0.1", 0),
            store,
            audience,
            request_timeout=request_timeout,
            request_limit=request_limit,
        ) as server:
            worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            worker.start()
            try:
                yield f"http://127.0.0.1:{server.server_port}"
            finally:
                server.shutdown()
                worker.join()
    finally:
        store.close()


def _work(address: str, attempt: str, command: str) -> Work:
    return Work(
        attempt=attempt,
        command=command,
        limit_seconds=30,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=None,
        commit=None,
        run=address,
    )


def test_courier_does_not_publish_replacement_when_receipt_fails(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    transport = BucketTransport()
    bucket = "https://journals.s3.amazonaws.com"
    form = PostForm(url=bucket, fields={})
    address = "lab/coin@0"
    member = "lab/matches@0"
    prefix = f"runs/{address}/"
    keys = ("run.json", "outcome.json", member + "/outcome.json")
    transport.objects[prefix + "run.json"] = (
        RunRecord(id=address, experiment="lab", kind="evaluation", members=(member,))
        .model_dump_json()
        .encode()
    )
    for key in keys[1:]:
        transport.objects[prefix + key] = b'{"state":"finished","counters":{}}'
    work = _work(address, "replacement", "echo ran").model_copy(update={"resumes": True})
    post = ServerStore.accept_observation
    replacement = threading.Event()

    def observe(view: ServerStore, grant: ServerGrant, observation: AttemptObservation) -> None:
        post(view, grant, observation)
        if grant.attempt == work.attempt:
            replacement.set()

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        if body and b"\r\n\r\nsessions/s/out/receipt\r\n" in body:
            replacement.wait(1)  # The failed receipt can stay in flight while the view is up.
            return HTTPReply(status=503, body=b"")
        return transport(method, url, body, headers)

    monkeypatch.setattr(ServerStore, "accept_observation", observe)
    monkeypatch.setenv("ETUDE_LOG_SECONDS", "")
    with _live_server(postgres, None) as origin:
        first = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=address,
            run_uid="fixture",
            attempt_number=1,
            attempt="first",
            exp=int(time.time()) + 60,
        )
        assert (
            _post(origin, first.sign(KEY), "outcome.json", b'{"state":"finished","counters":{}}')
            == 200
        )
        grant = first.model_copy(update={"attempt": work.attempt, "attempt_number": 2})
        target = ServerGrantTarget(
            origin=origin,
            token=grant.sign(KEY),
            context=AttemptContext(
                machine="pod", hardware=None, max_attempts=2, until=None, source=None, config=None
            ),
        )
        transport.objects["sessions/s/bootstrap.json"] = (
            Bootstrap(
                packet=Packet(session="s", deadline=None, delivery_seconds=5, work=(work,)),
                out=Grant(prefix="sessions/s/out/", form=form),
                runs={address: Grant(prefix=prefix, form=form)},
                inbox_url=bucket + "/sessions/s/inbox.json",
                restore={f"{address}/{key}": f"{bucket}/{prefix}{key}" for key in keys},
                server_grants={work.attempt: target},
            )
            .model_dump_json()
            .encode()
        )
        released = threading.Event()
        with pytest.raises(StorageUnavailable, match="receipt"):
            run_in_pod(
                bucket + "/sessions/s/bootstrap.json",
                released.set,
                tmp_path / "sessions",
                send=send,
            )
        assert released.is_set()
        root = tmp_path / "track" / address
        assert (root / "run.json").is_file()
        assert (root / member).is_dir()
        assert all(not (root / key).exists() for key in keys[1:])
        assert not replacement.is_set()
        assert not (tmp_path / "sessions/s/attempts").exists()
        run = _get(origin + "/runs/fixture")
        assert '<span class="pill">finished</span> · Attempt 1' in run


@pytest.mark.parametrize("extra_bytes", [False, True], ids=["verified", "trailing-bytes"])
def test_courier_commits_the_final_eval_block_and_reports_read_exact_objects(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    extra_bytes: bool,
) -> None:
    member_posts: list[str] = []
    member_received = threading.Event()
    # The files page and projector use the same database while the block is in flight.
    block_queries: ContextVar[list[str] | None] = ContextVar("block_queries", default=None)
    block_requests: list[tuple[str, int, str]] = []
    execute = psycopg.Cursor.execute

    def execute_query(
        cursor: psycopg.Cursor,
        query: str,
        params: Params | None = None,
        *,
        prepare: bool | None = None,
        binary: bool | None = None,
    ) -> psycopg.Cursor:
        if (queries := block_queries.get()) is not None:
            queries.append(query)
        return execute(cursor, query, params, prepare=prepare, binary=binary)

    monkeypatch.setattr(psycopg.Cursor, "execute", execute_query)

    sql_log = tmp_path / "sql.log"
    post = _ServerHandler.do_POST
    accept_file = ServerStore.accept_file
    accept_block = ServerStore.accept_block

    def record_member_post(handler: _ServerHandler) -> None:
        key = handler.headers.get("X-Etude-Key", "")
        if key.startswith("grouped/") and "/blocks/" not in key:
            member_posts.append(key)
        post(handler)

    def accept_member(
        view: ServerStore,
        grant: ServerGrant,
        key: str,
        digest: str,
        modified: datetime,
        body: bytes,
    ) -> None:
        accept_file(view, grant, key, digest, modified, body)
        if key == f"{first}/run.json":
            member_received.set()

    def block_sql(view: ServerStore, grant: ServerGrant, seal: SealedBlock) -> None:
        queries: list[str] = []
        token = block_queries.set(queries)
        try:
            accept_block(view, grant, seal)
        finally:
            block_queries.reset(token)
            block_requests.append((seal.key, len(seal.objects), "\n".join(queries)))

    monkeypatch.setattr(_ServerHandler, "do_POST", record_member_post)
    monkeypatch.setattr(ServerStore, "accept_file", accept_member)
    monkeypatch.setattr(ServerStore, "accept_block", block_sql)
    session = tmp_path / "pod/sessions/s"
    attempt = session / "attempts/a"
    (attempt / "outputs").mkdir(parents=True)
    (session / "courier-claim").touch()
    claim = datetime.now(UTC)
    (attempt / "claim").write_text(claim.isoformat())
    tracking = session.parent.parent / "track"
    address = "grouped/games@0"
    root = tracking / address
    root.mkdir(parents=True)
    (attempt / "run").write_text(address)
    players = pair(tmp_path)
    members: dict[str, Path] = {}
    blocks: dict[str, Block] = {}
    objects: dict[str, bytes] = {}
    for name in ("duel",) if extra_bytes else ("duel", "metrics", "final"):
        staged = tmp_path / "sealed" / name
        play_tournament(
            tournament(name),
            experiment="grouped",
            play=play_with_large_pack if name == "final" else play_with_evidence,
            enter=players,
            directory=staged,
        )
        (index,) = staged.rglob("block.json")
        if name == "metrics":
            # The member's own run.json is authoritative even when its folder
            # has the same name as a training run's metric directory.
            previous = index.parents[2]
            renamed = staged / "grouped" / name
            previous.rename(renamed)
            record = RunRecord.model_validate_json((renamed / "run.json").read_bytes())
            (renamed / "run.json").write_text(
                record.model_copy(update={"id": "grouped/metrics"}).model_dump_json()
            )
            index = renamed / index.relative_to(previous)
        member = index.parents[2].relative_to(staged).as_posix()
        members[member] = index.parents[2]
        key = index.relative_to(staged).as_posix()
        block = Block.model_validate_json(index.read_bytes(), context={"experiment": "grouped"})
        blocks[key] = block
        for name in block.files:
            path = index.with_name(name)
            objects[path.relative_to(staged).as_posix()] = path.read_bytes()
    for name, outcome in (
        ("cached", RunOutcome(state="finished", counters=RunCounters())),
        ("blocks", RunOutcome(state="failed", counters=RunCounters())),
    ):
        member = f"grouped/{name}"
        folder = tmp_path / "sealed" / name
        folder.mkdir()
        (folder / "run.json").write_text(
            RunRecord(id=member, experiment="grouped", kind="evaluation").model_dump_json()
        )
        (folder / "outcome.json").write_text(outcome.model_dump_json())
        os.utime(folder / "outcome.json", (claim.timestamp() - 1, claim.timestamp() - 1))
        members[member] = folder
    (root / "run.json").write_text(
        json.dumps(
            {"id": address, "experiment": "grouped", "kind": "evaluation", "members": list(members)}
        )
    )
    first = next(iter(members))
    early = root / first
    early.parent.mkdir(parents=True)
    members.pop(first).rename(early)
    index_key = next(iter(blocks))
    block = blocks[index_key]
    pack = index_key.replace("block.json", "blobs.zip")
    tables = {key: body for key, body in objects.items() if key.endswith(".parquet")}
    bad_key = next(iter(tables))
    file = tmp_path / "grouped.py"
    file.write_text("""from etude.report import Report, Score

def report() -> Report:
    return Report(score=Score(table="plays", value="hits"))
""")
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="journals")
        cache = Cache(tmp_path / "receiver-cache")
        prefix = f"runs/{address}/"
        storage = S3Storage("journals", client=client, cache=cache)
        transport = BucketTransport()
        uploading, finish_upload = threading.Event(), threading.Event()

        def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
            if body and (prefix + "attempts/a/result.bin").encode() in body:
                uploading.set()
                assert finish_upload.wait(10)
            response = transport(method, url, body, headers)
            if method == "POST":
                # The form transport put a complete object in the bucket. Its policy URL has no key.
                for key, value in transport.objects.items():
                    if key not in delivered:
                        delivered.add(key)
                        wire = (
                            value + b"extra" if extra_bytes and key == prefix + bad_key else value
                        )
                        client.put_object(Bucket="journals", Key=key, Body=wire)
            return response

        delivered: set[str] = set()
        form = PostForm(url="https://journals.s3.amazonaws.com", fields={})
        courier = Courier(
            session,
            Grant(prefix="sessions/s/out/", form=form),
            "unused",
            send,
            {address: Grant(prefix=prefix, form=form)},
        )
        with _live_server(postgres, file) as origin, ExitStack() as lifecycle:
            lifecycle.callback(courier.close_publishers)
            grant = ServerGrant(
                kid=KEY.kid,
                origin=origin,
                run=address,
                run_uid="fixture",
                attempt_number=1,
                attempt="a",
                exp=int(time.time()) + 60,
                storage_root=f"s3://journals/{prefix.rstrip('/')}",
            )
            token = grant.sign(KEY)
            ServerGrantTarget(
                origin=origin,
                token=token,
                storage_root=grant.storage_root,
                context=AttemptContext(
                    machine="pod",
                    hardware=None,
                    max_attempts=1,
                    until=None,
                    source=None,
                    config=None,
                ),
            ).place(session, "a")
            courier.start_publication("a", address)
            files_url = f"{origin}/runs/fixture?tab=files"
            assert member_received.wait(5)
            _wait_projection(postgres, "fixture")
            with psycopg.connect(postgres) as db:
                assert db.execute(
                    "SELECT kind,projection_rev FROM runs WHERE address=%s", (address,)
                ).fetchone() == ("evaluation", 1)
            assert not transport.objects
            assert f"<code>{first}/run.json</code>" in _get(files_url)
            assert f"<code>{first}/outcome.json</code>" not in _get(files_url)
            body = (root / index_key).read_bytes()
            early_files = {k: data for k, data in objects.items() if k.startswith(first + "/")}
            with monkeypatch.context() as without_s3:
                without_s3.setitem(sys.modules, "boto3", None)
                _open_bucket.cache_clear()
                assert _post_block(origin, token, index_key, body, early_files)[0] == 503
            assert "s3_requires_boto3" in capsys.readouterr().err
            notice = "could not read an evaluation block from storage"
            assert notice in _get(origin + "/runs/fixture")

            unavailable = False

            def open_bucket(bucket: str) -> S3Storage:
                nonlocal unavailable
                if unavailable:
                    unavailable = False
                    page = _get(f"{origin}/runs/fixture?tab=files")
                    assert '<span class="pill">finished</span>' in page
                    assert "<code>outcome.json</code>" in page
                    raise StorageUnavailable("temporary bucket outage")
                return storage

            monkeypatch.setattr(postgres_store, "_open_bucket", open_bucket)
            # Objects still uploading are retried by the worker, and leave no rows behind.
            assert _post_block(origin, token, index_key, body, early_files) == (
                409,
                "server_block_objects_undelivered",
            )
            files = _get(files_url)
            assert index_key not in files and notice in files
            with psycopg.connect(postgres) as db:
                assert db.execute("SELECT count(*) FROM run_objects").fetchone() == (0,)
            report = f"{origin}/experiments/grouped/report"
            mark = sql_log.stat().st_size
            assert not _training(_get(report)).cells
            assert sql_log.read_bytes()[mark:].decode().count(": SELECT ") == 8

            baseline = client.requests
            courier.carry_out()
            _wait_for(lambda: index_key in _get(files_url))
            files = _get(files_url)
            assert notice not in files
            assert first + "/tournament.json" in files
            assert first + "/run.json" in files
            assert not list((cache.root / "locators").glob("*"))
            early_objects = len(block.files)
            assert client.requests == baseline + early_objects

            mark = sql_log.stat().st_size
            with publish_attempt(session, "a", address, threading.Event(), None):
                for member, staged in members.items():
                    staged.rename(root / member)
                writer = RunWriter(writer="0123456789ab", started_ms=0, host="pod")
                (root / "metrics").mkdir()
                (root / "metrics" / f"{writer.writer}.json").write_text(writer.model_dump_json())
                (root / "outcome.json").write_text(
                    json.dumps({"state": "finished", "counters": {}, "writer": writer.writer})
                )
                (attempt / "log").write_text("Finished playing.\n")
                (attempt / "finished.json").write_text(
                    Finished(
                        finished_at=claim,
                        outcome="succeeded",
                        cause=None,
                        clocks={},
                        outputs=(),
                        exit_code=0,
                        writers=(writer,),
                    ).model_dump_json()
                )
            assert "INSERT INTO run_objects" not in sql_log.read_bytes()[mark:].decode()
            assert client.requests == baseline + early_objects
            with psycopg.connect(postgres) as db:
                db.execute(
                    "UPDATE runs SET last_progress_at=now()-interval '12 minutes' WHERE address=%s",
                    (address,),
                )
            landing_url = origin + "/runs/fixture"
            _wait_for(lambda: "Finished playing." in _get(landing_url))
            landing = _get(landing_url)
            assert (
                '<span class="pill">finished</span>' in landing and "Finished playing." in landing
            )
            assert "No open experiments" in _get(origin + "/status")
            assert "<code>outcome.json</code>" not in _get(files_url)
            unavailable = not extra_bytes
            (attempt / "outputs/result.bin").write_bytes(b"eval output")
            with ThreadPoolExecutor(max_workers=1) as pool:
                delivery = pool.submit(courier.carry_out, final=True)
                try:
                    assert uploading.wait(5)
                    assert "No open experiments" in _get(origin + "/status")
                    assert "<code>outcome.json</code>" not in _get(files_url)
                finally:
                    finish_upload.set()
                delivery.result(timeout=10)
            _wait_projection(postgres, "fixture")
            files = _get(files_url)
            assert all(key in files for key in blocks)
            assert notice not in files
            assert '<span class="pill">finished</span>' in files
            assert "Evidence delivery" not in files
            assert "<code>outcome.json</code>" in files
            assert "<code>grouped/cached/outcome.json</code>" in files
            assert "<code>grouped/blocks/outcome.json</code>" in files
            assert member_posts and len(member_posts) == len(set(member_posts))
            # Each request checks its attempt before probing and again before
            # committing the block or recording a storage diagnostic.
            assert all(statements.count("FOR UPDATE") == 2 for _, _, statements in block_requests)
            committed = [
                request for request in block_requests if "INSERT INTO run_objects" in request[2]
            ]
            assert sorted(key for key, _, _ in committed) == sorted(blocks)
            assert len(block_requests) == len(blocks) + 2 + (not extra_bytes)
            for key, count, statements in committed:
                assert " ".join(statements.split()).count("FROM run_files WHERE") == 2
                assert count == len(blocks[key].files)
                assert statements.count("INSERT INTO run_objects") == 1
                assert "SELECT projection_rev,key" not in statements
            assert all(client.read[prefix + key] == 1 for key in objects)
            assert client.requests == baseline + len(objects) and client.list_pages == 0
            assert not list((cache.root / "locators").glob("*"))
            # A delayed final worker message cannot reopen a delivered attempt.
            with psycopg.connect(postgres) as db:
                # Only the root declaration, writer and outcome change its projection.
                assert db.execute(
                    "SELECT projection_rev,published_rev FROM runs WHERE address=%s", (address,)
                ).fetchone() == (3, 3)
                stored_observation = db.execute(
                    "SELECT observation FROM attempts WHERE run_uid=%s", ("fixture",)
                ).fetchone()
            assert stored_observation
            final = AttemptObservation.model_validate(stored_observation[0])
            replay = final.model_copy(update={"producer_seq": final.producer_seq + 1})
            assert _post(origin, token, None, replay.model_dump_json().encode()) == 200
            assert '<span class="pill">finished</span>' in _get(files_url)
            # The resumed final flush keeps prior receipts, including receipts sent
            # before either the worker exited or the receiver failed.
            sql = sql_log.read_bytes()[mark:].decode()
            assert sql.count("INSERT INTO run_objects") == len(blocks) - 1
            diagnostics = capsys.readouterr().err
            assert "409" not in diagnostics
            if not extra_bytes:
                assert "temporary bucket outage" in diagnostics
                assert any(
                    len(body) > 2 * 1024**2 for key, body in objects.items() if key.endswith(".zip")
                )
            if extra_bytes:
                assert "Showing the last successful report" in _get(report)
                with pytest.raises(HTTPError) as failure:
                    urlopen(Request(report, data=b"", headers={"Origin": origin}), timeout=5)
                with failure.value as response:
                    error = response.read().decode()
                    assert response.code == 503 and bad_key in error and "SHA256 mismatch" in error
                assert cache.held(Content.of(tables[bad_key])) is None
                return

            mark = sql_log.stat().st_size

            def read_table(storage: Storage, key: str, content: Content) -> bytes:
                statements = sql_log.read_bytes()[mark:].decode()
                # The snapshot commits before parallel bucket fetches or DuckDB read it.
                assert statements.splitlines()[-1].endswith(": COMMIT")
                assert statements.count(": SELECT ") == 8
                return read_artifact(storage, key, content)

            with monkeypatch.context() as reading:
                reading.setattr(postgres_store, "read_artifact", read_table)
                page = _training(_get(report))
                assert any(cell.value == 3 for cell in page.cells)
                assert Matches(tournament="metrics") in page.selections
            statements = sql_log.read_bytes()[mark:].decode()
            assert statements.count(": SELECT ") == 8
            assert statements.count("INSERT INTO reports") == 1
            assert client.requests == baseline + len(objects) + len(tables)
            assert all(client.read[prefix + key] == 1 + len(body) for key, body in tables.items())
            with urlopen(
                Request(report, data=b"", headers={"Origin": origin}), timeout=5
            ) as refreshed:
                assert any(cell.value == 3 for cell in _training(refreshed.read().decode()).cells)
            assert client.requests == baseline + len(objects) + len(tables)
            with (
                ConnectionPool(postgres, open=False) as connections,
                connections.connection() as db,
            ):
                listing = _report_evidence(db, connections, "grouped", {"grouped"}, set()).listing
            visible = listing.storage
            outcomes = {run.address: run.stored_state for run in read_all(listing, "grouped")}
            assert outcomes["grouped/cached"] == "finished"
            assert outcomes["grouped/blocks"] == "failed"
            assert outcomes["grouped/metrics"] == "finished"
            with _open_statsdb("grouped", listing) as stats:
                digest = next(iter(block.blobs))
                assert (
                    sha256(dict(read_blobs(stats, visible, [digest]))[digest]).hexdigest() == digest
                )
            assert client.requests == baseline + len(objects) + len(tables) + 1
            assert client.read[prefix + pack] == 1 + block.blobs[digest].size_bytes
            assert client.list_pages == 0

            def offline(bucket: str) -> S3Storage:
                raise OSError("offline")

            with monkeypatch.context() as unavailable_storage:
                unavailable_storage.setattr(postgres_store, "_open_bucket", offline)
                with pytest.raises(StorageUnavailable, match="blobs.zip: offline"):
                    visible.get_range(f"{grant.run_uid}/{pack}", 0, 1)

            replacement = grant.model_copy(update={"attempt": "b", "attempt_number": 2})
            assert (
                _post(origin, replacement.sign(KEY), "run.json", (root / "run.json").read_bytes())
                == 200
            )
            files = _get(files_url)
            assert "outcome.json" not in files
            assert all(key in files for key in blocks)


def test_courier_publishes_a_live_tail_during_upload_and_flushes_a_reaped_attempt(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = tmp_path / "pod/sessions/s"
    session.mkdir(parents=True)
    address = "lab/coin@0"
    journal = session / "attempts/a"
    tracking = session.parent.parent / "track"
    root = tracking / address
    prefix = f"runs/{address}/"
    transport = BucketTransport()
    form = PostForm(url="https://journals.s3.amazonaws.com", fields={})
    inbox_key = "sessions/s/inbox.json"
    uploading, release_upload = threading.Event(), threading.Event()

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        if body and (prefix + "out/weights.bin").encode() in body:
            uploading.set()
            assert release_upload.wait(10)
        return transport(method, url, body, headers)

    courier = Courier(
        session,
        Grant(prefix="sessions/s/out/", form=form),
        f"{form.url}/{inbox_key}",
        send,
        {address: Grant(prefix=prefix, form=form)},
    )
    observing, release_observation = threading.Event(), threading.Event()
    accept = ServerStore.accept_observation
    tail_received = threading.Event()
    accept_file = ServerStore.accept_file

    def receive(view: ServerStore, grant: ServerGrant, observation: AttemptObservation) -> None:
        if observation.console and "Reaped during training" in observation.console.body:
            observing.set()
            assert release_observation.wait(5)
        accept(view, grant, observation)

    def receive_file(
        view: ServerStore,
        grant: ServerGrant,
        key: str,
        digest: str,
        modified: datetime,
        body: bytes,
    ) -> None:
        accept_file(view, grant, key, digest, modified, body)
        if grant.run == address and key.endswith(".tail"):
            tail_received.set()

    monkeypatch.setattr(ServerStore, "accept_observation", receive)
    monkeypatch.setattr(ServerStore, "accept_file", receive_file)
    uid = secrets.token_hex(16)
    with _live_server(postgres, None) as origin, ExitStack() as lifecycle:
        lifecycle.callback(courier.close_publishers)

        def target(run: str, attempt: str, number: int = 1) -> ServerGrantTarget:
            return ServerGrantTarget(
                origin=origin,
                token=ServerGrant(
                    kid=KEY.kid,
                    origin=origin,
                    run=run,
                    run_uid=uid if run == address else "second-fixture",
                    attempt_number=number,
                    attempt=attempt,
                    exp=int(time.time()) + 60,
                ).sign(KEY),
                context=AttemptContext(
                    machine="pod",
                    hardware=None,
                    max_attempts=2,
                    until=None,
                    source=None,
                    config=None,
                ),
            )

        (session / "courier-claim").touch()
        (session / "work").mkdir()
        target(address, "a").place(session, "a")
        courier.start_publication("a", address)
        url = f"{origin}/runs/{uid}"
        assert "No evidence received yet" in _get(url + "?observe=1")
        journal.mkdir(parents=True)
        (journal / "run").write_text(address)
        _wait_for(lambda: "setting up" in _get(url + "?observe=1"))
        (journal / "claim").write_text(datetime.now(UTC).isoformat())

        second = _work("lab/coin@1", "b", "echo Second slot is live")
        expired = _work(address, "expired", "echo Unstarted replacement")
        transport.objects[inbox_key] = (
            Inbox(
                work=(
                    Delivery(
                        work=second,
                        server_grant=target(second.run, second.attempt),
                        access=Grant(prefix=f"runs/{second.run}/", form=form),
                    ),
                    Delivery(
                        work=expired,
                        server_grant=target(address, expired.attempt, 2),
                        access=Grant(prefix=prefix, form=form),
                    ),
                )
            )
            .model_dump_json()
            .encode()
        )
        courier.bring_in()
        _attempt(session, Packet(session="s", deadline=datetime.now(UTC), work=()), expired)
        assert not (session / "attempts/expired/run").exists()

        with monkeypatch.context() as environment:
            environment.setenv("ETUDE_OUT", str(root / "out"))
            environment.setenv("ETUDE_RUN_UID", uid)
            tracked = open_run(
                experiment="lab",
                run="coin@0",
                kind="training",
                clocks=["steps"],
                directory=tracking,
                segment_rows=1,
                segment_seconds=60,
            )
        with tracked as run, ThreadPoolExecutor(max_workers=1) as pool:
            (root / "out").mkdir(exist_ok=True)
            (root / "out/weights.bin").write_bytes(b"checkpoint")
            delivery = pool.submit(courier.carry_out)
            try:
                assert uploading.wait(5)
                _attempt(session, Packet(session="s", deadline=None, work=(), slots=2), second)
                second_url = origin + "/runs/second-fixture"
                _wait_for(lambda: "-finished" in _get(second_url + "?observe=1"))
                assert "Second slot is live" in _get(second_url + "?tab=console")
                assert f"runs/{second.run}/attempts/b.json" not in transport.objects
                run.log({"loss": 7}, steps=1)
                assert tail_received.wait(5)
                assert ".tail</code>" in _get(url + "?tab=files")
                _wait_projection(postgres, uid)
                assert _training(_get(url + "?tab=charts")).training.series["steps"]["loss"][
                    0
                ].mean == [7]
                assert not any(key.endswith(".tail") for key in transport.objects)
            finally:
                release_upload.set()
            delivery.result(timeout=10)

            (journal / "log").write_text("Reaped during training\nUnconfirmed last line")
            final = pool.submit(courier.carry_out, final=True)
            try:
                assert observing.wait(4)
                with pytest.raises(TimeoutError):
                    final.result(timeout=0.1)
            finally:
                release_observation.set()
            final.result(timeout=5)
            courier.clean_session()
            console = _get(url + "?tab=console")
            assert "Incomplete output" in console and "Reaped during training" in console
            assert "Unconfirmed last line" not in console
            assert "Attempt 1 of 2" in console


@pytest.mark.parametrize("job", ["trained", "crashed", "untracked"])
def test_courier_catches_up_after_a_view_outage_at_exit(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, job: str
) -> None:
    session = tmp_path / "pod/sessions/s"
    journal = session / "attempts/a"
    outputs = journal / "outputs"
    outputs.mkdir(parents=True)
    (session / "courier-claim").touch()
    tracking = session.parent.parent / "track"
    address = "lab/coin@0"
    root = tracking / address
    (journal / "run").write_text(address)
    (journal / "claim").write_text(datetime.now(UTC).isoformat())
    transport = BucketTransport()
    prefix = f"runs/{address}/"
    form = PostForm(url="https://journals.s3.amazonaws.com", fields={})
    uploading, finish_upload = threading.Event(), threading.Event()

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        if body and (prefix + "attempts/a/weights.bin").encode() in body:
            uploading.set()
            assert finish_upload.wait(10)
        return transport(method, url, body, headers)

    courier = Courier(
        session,
        Grant(prefix="sessions/s/out/", form=form),
        "unused",
        send,
        {address: Grant(prefix=prefix, form=form)},
    )
    post = _ServerHandler.do_POST
    elapsed = 0.0

    def monotonic() -> float:
        return time.monotonic() + elapsed

    monkeypatch.setattr(publisher, "time", SimpleNamespace(monotonic=monotonic))
    refused = threading.Event()
    posts: list[str] = []

    def receive(handler: _ServerHandler) -> None:
        if elapsed < 6:
            refused.set()
            handler._reply(503)
        else:
            if key := handler.headers.get("X-Etude-Key"):
                posts.append(key)
            post(handler)

    monkeypatch.setattr(_ServerHandler, "do_POST", receive)
    with _live_server(postgres, None) as origin, ExitStack() as lifecycle:
        lifecycle.callback(courier.close_publishers)
        storage_root = f"s3://journals/{prefix.rstrip('/')}"
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=address,
            run_uid="fixture",
            attempt_number=1,
            attempt="a",
            exp=int(time.time()) + 60,
            storage_root=storage_root,
        )
        ServerGrantTarget(
            origin=origin,
            token=grant.sign(KEY),
            storage_root=storage_root,
            context=AttemptContext(
                machine="pod", hardware=None, max_attempts=1, until=None, source=None, config=None
            ),
        ).place(session, "a")
        writers: tuple[RunWriter, ...] = ()
        weights = outputs / "weights.bin"
        weights.write_bytes(b"canonical checkpoint")
        (journal / "log").write_text("Job started\nLast words without newline")
        covered = None
        with publish_attempt(session, "a", address, threading.Event(), None):
            if job != "untracked":
                with monkeypatch.context() as environment:
                    environment.setenv("ETUDE_OUT", str(root / "out"))
                    environment.setenv("ETUDE_RUN_UID", grant.run_uid)
                    with open_run(
                        experiment="lab",
                        run="coin@0",
                        kind="training",
                        clocks=["steps"],
                        directory=tracking,
                    ) as run:
                        run.log({"loss": 7}, steps=1)
                        run.log({"loss": 3}, steps=2)
                        run.log_table("examples", [{"sample": 2}], steps=2)
                        run.checkpoint(weights, steps=2)
                (writer_path,) = (
                    path
                    for path in (root / "metrics").glob("*.json")
                    if run_file(f"metrics/{path.name}")
                )
                writers = (RunWriter.model_validate_json(writer_path.read_bytes()),)
                (sealed,) = (root / "metrics").glob("*.blk")
                coverage = parse(sealed.relative_to(root).as_posix())
                assert coverage is not None
                covered = tail_key(coverage.first, coverage.writer)
                (root / covered).write_bytes(sealed.read_bytes())
                if job == "crashed":
                    (root / "outcome.json").unlink()
            (journal / "finished.json").write_text(
                Finished(
                    finished_at=datetime.now(UTC),
                    outcome="failed" if job == "crashed" else "succeeded",
                    cause=None,
                    clocks={"steps": 2} if writers else {},
                    outputs=(),
                    exit_code=1 if job == "crashed" else 0,
                    writers=writers,
                ).model_dump_json()
            )
        assert not refused.is_set()
        courier.start_publication("a", address)
        url = origin + "/runs/fixture"
        with ThreadPoolExecutor(max_workers=1) as pool:
            delivery = pool.submit(courier.carry_out, final=True)
            try:
                assert uploading.wait(5) and refused.wait(5)
                assert "No evidence received yet" in _get(url + "?observe=1")
                elapsed += 6
            finally:
                finish_upload.set()
            delivery.result(timeout=10)
        assert not outputs.exists()
        console = _get(url + ("?tab=console" if job == "untracked" else ""))
        assert "Final output" in console and "Last words without newline" in console
        files = _get(url + "?tab=files")
        state = "failed" if job == "crashed" else "finished"
        assert f'<span class="pill">{state}</span>' in files
        if not writers:
            assert not posts
            return
        keys = {key.removeprefix(prefix) for key in transport.objects if key.startswith(prefix)}
        assert covered in keys and covered not in posts
        assert len(posts) == len(set(posts))
        for pattern in (
            "metrics/*.blk",
            "metrics/*.json",
            "checkpoints/*.json",
            "artifacts/*.json",
            *(("outcome.json",) if job == "trained" else ()),
        ):
            (path,) = (
                path for path in root.glob(pattern) if run_file(path.relative_to(root).as_posix())
            )
            key = path.relative_to(root).as_posix()
            assert key in posts and key in keys and f"<code>{key}</code>" in files
        _wait_projection(postgres, "fixture")
        page = _training(_get(url + "?tab=charts"))
        assert page.training.series["steps"]["loss"][0].mean == [7, 3]


def test_hosted_report_includes_baseline_discovered_after_startup(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "tracked"
    declarations = tmp_path / "recipes"
    declarations.mkdir()
    sql_log = tmp_path / "sql.log"
    mark: int | None = None
    projections: list[str] = []

    def chart(storage: Storage, data: RunData, report: Report, clock: str) -> RunCharts:
        if mark is not None:
            projections.append(sql_log.read_bytes()[mark:].decode())
        return run_chart_data(storage, data, report, clock)

    monkeypatch.setattr(postgres_store, "run_chart_data", chart)
    with _live_server(postgres, declarations) as origin:

        def push(experiment: str, job: str, seed: int, loss: float) -> None:
            nonlocal mark
            name = f"{job}@{seed}"
            with open_run(
                experiment=experiment,
                run=name,
                job=job,
                seed=seed,
                clocks=["steps"],
                directory=source,
            ) as run:
                run.log({"loss": loss}, steps=1)
            address = f"{experiment}/{name}"
            root = source / address
            grant = ServerGrant(
                kid=KEY.kid,
                origin=origin,
                run=address,
                run_uid=_run_uid(root),
                attempt_number=1,
                attempt=name,
                exp=int(time.time()) + 60,
            )
            for path in sorted(root.rglob("*"), key=lambda path: (path != root / "run.json", path)):
                key = path.relative_to(root).as_posix()
                if path.is_file() and run_file(key):
                    mark = sql_log.stat().st_size
                    assert _post(origin, grant.sign(KEY), key, path.read_bytes()) == 200
                    _wait_projection(postgres, grant.run_uid)
                    mark = None

        baseline = declarations / "baseline.py"
        baseline.write_text("""from etude.report import Report, Series

def report() -> Report:
    return Report(ml=(Series(title="Original loss", keys=("loss",)),))
""")
        push("baseline", "control", 0, 7)
        push("candidate", "new", 0, 3)
        (declarations / "candidate.py").write_text("""from etude.report import Include, Report

def report() -> Report:
    return Report(baseline="control", include=(Include(experiment="baseline"),), other_metrics=True)
""")
        url = origin + "/experiments/candidate/report"
        page = _training(_get(url))
        assert page.report.baseline == "control"
        assert {run.name for run in page.training.runs} == {"new@0", "control@0"}
        assert {trace.mean[0] for trace in page.training.series["steps"]["loss"]} == {3, 7}

        def built_at() -> datetime:
            with psycopg.connect(postgres) as db:
                row = db.execute(
                    "SELECT built_at FROM reports WHERE experiment='candidate'"
                ).fetchone()
                assert row is not None
                at = row[0]
                assert isinstance(at, datetime)
                return at

        built = built_at()
        baseline.write_text(baseline.read_text().replace("Original loss", "Revised loss"))
        with urlopen(
            Request(origin + "/experiments/baseline/report", data=b"", headers={"Origin": origin})
        ) as refreshed:
            assert refreshed.status == 200
        assert "Revised loss" in _get(origin)
        assert {
            trace.mean[0] for trace in _training(_get(url)).training.series["steps"]["loss"]
        } == {3, 7}
        assert built_at() == built

        push("baseline", "control", 1, 5)
        assert {run.name for run in _training(_get(url)).training.runs} == {
            "new@0",
            "control@0",
            "control@1",
        }
        assert built_at() > built

        assert projections
        for statements in projections:
            projection = "SELECT projection_rev,key,sha256,modified_at,body"
            assert statements.count(projection) == 1
            pid = next(line.split()[3] for line in statements.splitlines() if projection in line)
            assert any(
                pid in line and line.endswith(": COMMIT")
                for line in statements.partition(projection)[2].splitlines()
            )
            assert statements.count("SELECT key,sha256,") == 1  # the ingest replay check


def test_report_snapshot_reads_row_tables_on_demand(postgres: str, tmp_path: Path) -> None:
    record = RunRecord(id="lab/coin@0", experiment="lab", kind="training")
    table = RowTable(rows=({"value": 1},)).model_dump_json().encode()
    digest = sha256(table).hexdigest()
    writer = "0123456789ab"
    rows = Builder(("steps",))
    rows.add(1, {"steps": 1}, {"plays": digest})
    with _live_server(postgres, None) as origin:
        token = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=record.id,
            run_uid="fixture",
            attempt_number=1,
            attempt="a",
            exp=int(time.time()) + 60,
        ).sign(KEY)
        assert _post(origin, token, "run.json", record.model_dump_json().encode()) == 200
        assert _post(origin, token, f"artifacts/{digest}.json", table) == 200
        assert _post(origin, token, tail_key(0, writer), encode(rows.columns(writer, 0))) == 200

        with ConnectionPool(postgres, open=False) as connections:
            with connections.connection() as db:
                listing = _report_evidence(db, connections, "lab", {"lab"}, set()).listing
            (run,) = read_all(listing)
            log = tmp_path / "sql.log"
            mark = log.stat().st_size
            assert run.read_table("plays", "steps") == (TablePoint(x=1, rows=({"value": 1},)),)
            sql = log.read_bytes()[mark:].decode()
            assert sql.count(": SELECT") == 1
            assert "SELECT body FROM run_files WHERE run_uid=" in sql


def test_file_push_projects_its_run_and_explicit_report_refresh_projects_siblings(
    postgres: str, tmp_path: Path
) -> None:
    recipe = tmp_path / "lab.py"
    declaration = """from etude.report import Report, Series

def report() -> Report:
    return Report(ml=(Series(title=%r, keys=("loss",)),))
"""
    recipe.write_text(declaration % "Original loss")
    source = tmp_path / "tracking"
    with _live_server(postgres, recipe) as origin:

        def push(seed: int, clock: str = "steps") -> None:
            name = f"coin@{seed}"
            with open_run(
                experiment="lab", run=name, job="coin", seed=seed, clocks=[clock], directory=source
            ) as run:
                run.log({"loss": seed}, **{clock: 1})
            address = f"lab/{name}"
            root = source / address
            token = ServerGrant(
                kid=KEY.kid,
                origin=origin,
                run=address,
                run_uid=_run_uid(root),
                attempt_number=1,
                attempt="a",
                exp=int(time.time()) + 60,
            ).sign(KEY)
            keys = ["run.json"]
            keys.extend(
                path.relative_to(root).as_posix()
                for path in sorted((root / "metrics").iterdir())
                if run_file(path.relative_to(root).as_posix())
            )
            for key in (*keys, "outcome.json"):
                assert _post(origin, token, key, (root / key).read_bytes()) == 200
            _wait_projection(postgres, _run_uid(root))

        def siblings() -> list[tuple[int, int, str, str]]:
            with psycopg.connect(postgres) as db:
                return db.execute(
                    """SELECT accepted_rev,projection_rev,panel_definition,state FROM runs
                       WHERE address IN ('lab/coin@0','lab/coin@1') ORDER BY address"""
                ).fetchall()

        push(0)
        push(1)
        original = siblings()
        recipe.write_text(declaration % "Revised loss")
        push(3)
        assert siblings() == original

        url = origin + "/experiments/lab/report"
        assert "Revised loss" in _get(url)
        assert siblings() == original
        with urlopen(Request(url, data=b"", headers={"Origin": origin}), timeout=5) as response:
            assert "Revised loss" in response.read().decode()
        revised = siblings()
        assert all(
            new_evidence == old_evidence
            and new_rev == old_rev + 1
            and new_panel != old_panel
            and state == "finished"
            for (new_evidence, new_rev, new_panel, state), (
                old_evidence,
                old_rev,
                old_panel,
                _,
            ) in zip(revised, original, strict=True)
        )
        assert "Revised loss" in _get(origin)


def test_experiment_cards_pick_up_the_first_drawable_evaluation_curve(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    recipe = tmp_path / "lab.py"
    recipe.write_text("""from etude.report import Curve, Matches, Report, Score, Series

def report() -> Report:
    return Report(
        score=Score(table="plays", value="won", reference=0.5, range=(0, 1)),
        evals=(Curve(title="Future ladder", matches=Matches(tournament="future")),
               Curve(title="Score vs heuristic")),
        ml=(Series(title="Total loss", keys=("loss",)),),
        labels={"small": "Small model", "large": "Large model"},
    )
""")
    root = tmp_path.resolve() / "runs"
    matches: list[tuple[Match, int]] = []
    heuristic = pair(tmp_path)[1].model_copy(update={"name": "heuristic"})
    with _live_server(postgres, recipe) as origin:

        def token(address: str, uid: str, folder: Path | None = None) -> str:
            return ServerGrant(
                kid=KEY.kid,
                origin=origin, run=address, run_uid=uid, attempt="a", attempt_number=1,
                exp=int(time.time()) + 60, storage_root=folder.as_uri() if folder else None,
            ).sign(KEY)  # fmt: skip

        for experiment, job in (("lab", "small"), ("lab", "large"), ("training", "only")):
            address = f"{experiment}/{job}@0"
            with open_run(
                experiment=experiment, run=f"{job}@0", job=job, seed=0, clocks=["steps"],
                directory=root,
            ) as run:  # fmt: skip
                for step in (1, 2):
                    run.log({"loss": 3 - step}, steps=step)
                    if experiment == "lab":
                        weights = run.out / f"weights-{step}"
                        weights.write_text(f"{job}-{step}")
                        mark = run.checkpoint(weights, steps=step)
                        assert mark is not None
                        matches.append(
                            (
                                Match(players=(checkpoint_player(mark), heuristic)),
                                int(job == "large" or step == 2),
                            )
                        )
            folder = root / address
            grant = token(address, _run_uid(folder))
            for path in sorted(folder.rglob("*")):
                key = path.relative_to(folder).as_posix()
                if path.is_file() and run_file(key):
                    assert _post(origin, grant, key, path.read_bytes()) == 200

        report_url = origin + "/experiments/lab/report"
        _get(report_url)
        home = origin + "/"
        initial = _card_charts(_get(home))
        assert [p["title"] for p in initial["lab"]] == ["Total loss"] * 2
        assert [p["title"] for p in initial["training"]] == ["loss"]

        env = Environment(name="duel", files="0" * 64)
        address = "lab/eval@0"
        with _open_evaluation(env, experiment="lab", run=address, directory=root,
                              matches=[match for match, _ in matches], assigned=False) as evaluation:  # fmt: skip
            for match, won in matches:
                evaluation.store(match, Result(tables={"plays": [{"seat": 0, "won": won}]}))
        folder = root / address
        grant = token(address, _run_uid(folder), folder)
        for key in ("run.json", "environment.json"):
            assert _post(origin, grant, key, (folder / key).read_bytes()) == 200
        for index in folder.glob("blocks/*/block.json"):
            block = Block.model_validate_json(index.read_bytes())
            objects = {
                file_key(block.name, name): index.with_name(name).read_bytes()
                for name in block.files
            }
            assert _post_block(
                origin, grant, file_key(block.name, index.name), index.read_bytes(), objects
            ) == (200, "")

        poll = home + "?observe=1"
        before = _observation_version(_get(poll))
        assert _card_charts(_get(home)) == initial
        _get(report_url)
        # The primary score is still pending, so the reports index keeps its training headline.
        assert "<td>loss 1</td>" in _get(origin + "/reports")

        def unexpected_read(*args: object, **kwargs: object) -> None:
            raise AssertionError("Experiment cards must read only their Postgres projection")

        with monkeypatch.context() as reading:
            reading.setattr(duckdb, "connect", unexpected_read)
            reading.setattr(postgres_store, "read_artifact", unexpected_read)
            html = _get(home)
            updated = _card_charts(html)
            log = tmp_path / "sql.log"
            offset = log.stat().st_size
            observation = _get(poll)
            sql = log.read_bytes()[offset:].decode()
        assert _observation_version(observation) == _observation_version(html) != before
        assert "Last push" in observation and "application/json" not in observation
        assert sql.count(": SELECT") == 4 and "SELECT experiment,built_at,NULL FROM reports" in sql
        assert all(blob not in sql for blob in ("card_chart", "html", "run_charts", "run_files"))
        assert "NULL AS headline" in sql
        assert updated["training"] == initial["training"]
        assert sorted(updated["lab"], key=lambda panel: str(panel["curves"])) == [
            {
                "title": "Score vs heuristic",
                "clock": "steps",
                "range": [0, 1],
                "reference": 0.5,
                "curves": {
                    "Score vs heuristic": {"owner": label, "x": [1, 2], "mean": values, "last": 1}
                },
            }
            for label, values in (("Large model · 1 run", [1, 1]), ("Small model · 1 run", [0, 1]))
        ]


def test_server_serves_health_while_startup_reconciles(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = threading.Event(), threading.Event()
    refresh = ServerStore._refresh_projections

    def reconcile(view: ServerStore, experiment: str | None = None) -> None:
        entered.set()
        assert release.wait(10)
        refresh(view, experiment)

    monkeypatch.setattr(ServerStore, "_refresh_projections", reconcile)
    with _live_server(postgres, None) as origin:
        try:
            assert entered.wait(5)
            assert _get(origin + "/healthz") == "ok"
        finally:
            release.set()


@pytest.mark.parametrize("restored_writer", [None, "abcdef123456"], ids=["legacy", "other-writer"])
def test_courier_inbox_retry_closes_only_with_its_own_outcome(
    postgres: str, tmp_path: Path, restored_writer: str | None
) -> None:
    run = "lab/coin@0"
    session = tmp_path / "host/sessions/new"
    journal = session / "attempts/retry"
    (session / "work").mkdir(parents=True)
    root = session.parent.parent / "track" / run
    outcome = root / "outcome.json"
    transport = BucketTransport()
    bucket = "https://journals.s3.amazonaws.com"
    form = PostForm(url=bucket, fields={})
    prefix = f"runs/{run}/"
    inbox = "sessions/new/inbox.json"
    inherited = RunOutcome(state="failed", counters=RunCounters(), writer=restored_writer)
    transport.objects[prefix + "outcome.json"] = inherited.model_dump_json().encode()
    transport.objects[prefix + "run.json"] = (
        RunRecord(id=run, experiment="lab", kind="training", uid="fixture")
        .model_dump_json()
        .encode()
    )
    courier = Courier(
        session, Grant(prefix="sessions/new/out/", form=form), f"{bucket}/{inbox}", transport
    )
    work = _work(run, "retry", "true").model_copy(update={"resumes": True, "run_uid": "fixture"})
    with _live_server(postgres, None) as origin, ExitStack() as lifecycle:
        lifecycle.callback(courier.close_publishers)
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=run,
            run_uid="fixture",
            attempt_number=1,
            attempt="retry",
            exp=int(time.time()) + 60,
        )
        target = ServerGrantTarget(
            origin=origin,
            token=grant.sign(KEY),
            context=AttemptContext(
                machine="pod", hardware=None, max_attempts=2, until=None, source=None, config=None
            ),
        )
        transport.objects[inbox] = (
            Inbox(
                work=(
                    Delivery(
                        work=work,
                        server_grant=target,
                        access=Grant(prefix=prefix, form=form),
                        restore={
                            f"{run}/{key}": f"{bucket}/{prefix}{key}"
                            for key in ("run.json", "outcome.json")
                        },
                    ),
                )
            )
            .model_dump_json()
            .encode()
        )
        courier.bring_in()
        assert (session / "work/retry.json").is_file()
        assert (root / "run.json").is_file() and not outcome.exists()
        assert transport.objects[prefix + "outcome.json"] == inherited.model_dump_json().encode()

        journal.mkdir(parents=True)
        claimed = datetime.now(UTC).replace(microsecond=0)
        (journal / "claim").write_text(claimed.isoformat())
        (journal / "run").write_text(run)
        url = f"{origin}/runs/{grant.run_uid}"
        _wait_for(lambda: '-running"' in _get(url + "?observe=1"))
        assert "<code>outcome.json</code>" not in _get(url + "?tab=files")
        finished = RunOutcome(state="finished", counters=RunCounters()).model_dump_json()
        outcome.write_text(finished)
        os.utime(outcome, (claimed.timestamp(), claimed.timestamp()))
        courier.carry_out(final=True)
        assert transport.objects[prefix + "outcome.json"] == finished.encode()
        assert "<code>outcome.json</code>" in _get(url + "?tab=files")
        _wait_projection(postgres, grant.run_uid)
        assert '<span class="pill">finished</span>' in _get(url)


def test_refused_optional_files_leave_the_result_complete(
    postgres: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    secret = _create_issuer_key("alice", "s3://runs/alice")
    run = "lab/coin@0"
    session = tmp_path / "host/sessions/s"
    journal = session / "attempts/a"
    (journal / "outputs").mkdir(parents=True)
    root = session.parent.parent / "track" / run
    (root / "artifacts").mkdir(parents=True)
    (root / "run.json").write_text('{"id":"lab/coin@0","experiment":"lab","kind":"training"}')
    # The publisher refuses an oversized table; the view refuses an invalid environment.
    with (root / "artifacts" / f"{'0' * 64}.json").open("wb") as table:
        table.truncate(MAX_FILE_BYTES + 1)
    (root / "environment.json").write_text("{}")
    started = datetime.now(UTC) - timedelta(seconds=5)
    (journal / "claim").write_text(started.isoformat())
    (journal / "log").write_text("Job started\nLast words\n")
    (root / "outcome.json").write_text(
        RunOutcome(state="finished", counters=RunCounters()).model_dump_json()
    )
    (journal / "finished.json").write_text(
        Finished(
            finished_at=datetime.now(UTC),
            outcome="succeeded",
            cause=None,
            clocks={},
            outputs=(),
            exit_code=0,
            writers=(),
        ).model_dump_json()
    )
    with _live_server(postgres, None) as origin:
        grant = ServerGrant(
            kid=secret.kid,
            origin=origin,
            run=run,
            run_uid="fixture",
            attempt_number=1,
            attempt="a",
            exp=int(time.time()) + 60,
            storage_root=root.resolve().as_uri(),
        )
        ServerGrantTarget(
            origin=origin,
            token=grant.sign(secret),
            context=AttemptContext(
                machine="pod", hardware=None, max_attempts=1, until=None, source=None, config=None
            ),
        ).place(session, "a")
        with publish_attempt(session, "a", run, threading.Event(), None):
            pass
        url = f"{origin}/runs/{grant.run_uid}"
        finished = _get(url)
        assert '<span class="pill">finished</span>' in finished
        assert "Evidence incomplete" not in finished and "Evidence delivery" not in finished
        assert "Evidence incomplete" not in _get(origin + "/experiments/lab/report")
        assert "Last words" in _get(url + "?tab=console")
        files = _get(url + "?tab=files")
        assert "<code>outcome.json</code>" in files and "artifacts/" not in files
    err = capsys.readouterr().err
    assert err.count("skipped artifacts/") == 1 and err.count("skipped environment.json") == 1


def test_evaluation_objects_share_one_client_across_run_roots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = "blocks/1/scores.parquet"
    clients: list[CountedClient] = []
    cache = Cache(tmp_path)

    with mock_aws():
        raw = boto3.client("s3", region_name="us-east-1")
        raw.create_bucket(Bucket="etude-results")

        def open_storage(root: str, *, region: str | None = None) -> Storage:
            assert region == os.environ.get("AWS_REGION")
            client = CountedClient(raw)
            clients.append(client)
            path = root.removeprefix("s3://")
            bucket, _, prefix = path.partition("/")
            return S3Storage(bucket, prefix, client=client, cache=cache)

        monkeypatch.setattr(postgres_store, "storage_from_uri", open_storage)
        _open_bucket.cache_clear()
        try:
            for n in range(40):
                prefix = f"runs/%?lab#/games@{n}"
                body = str(n).encode()
                raw.put_object(Bucket="etude-results", Key=f"{prefix}/{key}", Body=body)
                root = f"s3://etude-results/{prefix}"
                storage, object_key = _storage_location(root, key)
                assert read_artifact(storage, object_key, Content.of(body)) == body
            assert len(clients) == 1
            assert clients[0].requests == 40 and clients[0].list_pages == 0
        finally:
            _open_bucket.cache_clear()


@pytest.mark.parametrize("component", ("run", "run/blocks", "run/blocks/scores.parquet"))
def test_local_evaluation_objects_require_regular_files_under_the_run(
    tmp_path: Path, component: str
) -> None:
    directory = tmp_path.resolve()
    root = directory / "run"
    key = "blocks/scores.parquet"
    path = root / key
    path.parent.mkdir(parents=True)
    path.write_bytes(b"scores")
    storage, key = _storage_location(root.as_uri(), key)
    assert probe_artifact(storage, key)
    assert storage.get(key) == b"scores"

    entry = directory / component
    replacement = entry.with_name(entry.name + ".saved")
    entry.rename(replacement)
    entry.symlink_to(replacement)
    with pytest.raises(FileNotFoundError):
        probe_artifact(storage, key)
    with pytest.raises(FileNotFoundError):
        storage.get(key)


def test_committing_an_eval_block_refreshes_files_independently_of_charts(
    postgres: str, tmp_path: Path
) -> None:
    address = "lab/games@0"
    root = tmp_path.resolve() / address
    with _live_server(postgres, None) as origin:
        token = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=address,
            run_uid="fixture",
            attempt_number=1,
            attempt="a",
            exp=int(time.time()) + 60,
            storage_root=root.as_uri(),
        ).sign(KEY)
        record = RunRecord(id=address, experiment="lab", kind="evaluation")
        assert _post(origin, token, "run.json", record.model_dump_json().encode()) == 200
        environment = Environment(name="lab", files="0" * 64)
        assert (
            _post(origin, token, "environment.json", environment.model_dump_json().encode()) == 200
        )
        block = Block(writer="ab", written_ns=1, matches=(), tables=("scores",))
        key = f"blocks/{block.name}/scores.parquet"
        table = root / key
        table.parent.mkdir(parents=True)
        table.write_bytes(b"scores")
        run = origin + "/runs/fixture"

        def version(tab: str) -> str:
            return _observation_version(_get(f"{run}?tab={tab}&observe=1"))

        files, charts = version("files"), version("charts")
        metric_key = tail_key(0, "0123456789ab")
        locator = BlockObject(
            key=metric_key,
            sha256="0" * 64,
            size_bytes=MAX_FILE_BYTES + 1,
            modified_at=datetime.now(UTC),
        )
        assert _receipt(origin, token, locator) == (422, "invalid_server_block")
        assert _post(origin, token, metric_key, b"", length=MAX_FILE_BYTES + 1) == 413
        assert version("files") == files
        index = f"blocks/{block.name}/block.json"
        assert _post_block(
            origin, token, index, block.model_dump_json().encode(), {key: b"scores"}
        ) == (200, "")
        assert key in _get(f"{run}?tab=files")
        assert version("files") != files
        assert version("charts") == charts


def _block(root: Path, written_ns: int) -> tuple[str, bytes, dict[str, bytes]]:
    """A sealed one-table block under `root`: its index key, index and objects."""
    block = Block(writer="ab", written_ns=written_ns, matches=(), tables=("scores",))
    key = f"blocks/{block.name}/scores.parquet"
    (root / key).parent.mkdir(parents=True)
    (root / key).write_bytes(b"scores")
    return f"blocks/{block.name}/block.json", block.model_dump_json().encode(), {key: b"scores"}


def test_a_clean_retry_leaves_no_trace_of_the_storage_its_first_attempt_could_not_read(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    address = "lab/games@0"
    root = tmp_path.resolve() / address
    uid = secrets.token_hex(16)
    record = (
        RunRecord(id=address, uid=uid, experiment="lab", kind="evaluation")
        .model_dump_json()
        .encode()
    )
    problem = "bucket offline"

    def outage(storage: Storage, key: str) -> bool:
        raise OSError(problem)

    with _live_server(postgres, None) as origin:

        def token(number: int, run_uid: str = uid) -> str:
            return ServerGrant(
                kid=KEY.kid,
                origin=origin,
                run=address,
                run_uid=run_uid,
                attempt_number=number,
                attempt="ab"[number - 1],
                exp=int(time.time()) + 60,
                storage_root=root.as_uri(),
            ).sign(KEY)

        run = f"{origin}/runs/{uid}"
        notice = "could not read an evaluation block from storage"
        retry = "The worker will send it again."
        observe = run + "?observe=1"
        first = token(1)
        assert _post(origin, first, "run.json", record) == 200
        environment = Environment(name="lab", files="0" * 64)
        assert (
            _post(origin, first, "environment.json", environment.model_dump_json().encode()) == 200
        )
        one, two, three = (_block(root, n) for n in (1, 2, 3))
        monkeypatch.setattr(postgres_store, "probe_artifact", outage)
        assert _post_block(origin, first, *one)[0] == 503
        assert all(text in _get(run) for text in (notice, "bucket offline", retry))
        first_error = _get(observe)
        problem = "another run's bucket"
        assert _post_block(origin, token(1, secrets.token_hex(16)), *one) == (
            409,
            "server_block_prerequisites_pending",
        )
        assert "bucket offline" in _get(run) and problem not in _get(run)
        problem = "credentials expired"
        assert _post_block(origin, first, *one)[0] == 503
        assert _observation_version(_get(observe)) != _observation_version(first_error)
        for state, shown in (
            ("running", "no end recorded"),
            ("finished", "finished"),
            ("failed", "failed"),
        ):
            with psycopg.connect(postgres) as db:
                db.execute(
                    """UPDATE runs SET attempt_state=%s,last_push_at=now()-interval '11 minutes'
                       WHERE address=%s""",
                    (state, address),
                )
            for url in (run, f"{origin}/experiments/lab/status"):
                html = _get(url)
                assert shown in html and problem in html and retry not in html
        monkeypatch.setattr(postgres_store, "probe_artifact", probe_artifact)
        # The next committed block shows storage is readable again.
        assert _post_block(origin, first, *one) == (200, "")
        assert notice not in _get(run)

        # The first attempt dies with one block unreadable and one refused.
        monkeypatch.setattr(postgres_store, "probe_artifact", outage)
        assert _post_block(origin, first, *two)[0] == 503
        monkeypatch.setattr(postgres_store, "probe_artifact", probe_artifact)
        assert _post_block(origin, first, two[0], two[1], {})[0] == 422
        assert notice in _get(run)

        second = token(2)
        assert _post(origin, second, "run.json", record) == 200
        assert notice not in _get(run)
        monkeypatch.setattr(postgres_store, "probe_artifact", outage)
        assert _post_block(origin, second, *three)[0] == 503
        monkeypatch.setattr(postgres_store, "probe_artifact", probe_artifact)
        empty = Block(writer="ab", written_ns=4, matches=())
        assert _post_block(
            origin, second, f"blocks/{empty.name}/block.json", empty.model_dump_json().encode(), {}
        ) == (200, "")
        assert _post_block(origin, first, *two) == (409, "superseded_attempt")
        assert notice in _get(run)
        assert _post_block(origin, second, *three) == (200, "")
        for tab in ("", "?tab=files", "?tab=console"):
            assert notice not in _get(run + tab)
        with psycopg.connect(postgres) as db:
            rows = db.execute("SELECT key FROM run_objects ORDER BY key").fetchall()
        assert rows == [(next(iter(block[2])),) for block in (one, three)]


def test_readers_share_a_report_build(postgres: str, monkeypatch: pytest.MonkeyPatch) -> None:
    started, joined, release = threading.Event(), threading.Event(), threading.Event()
    build = ServerStore._build_report

    class JoinedReport(Future[str]):
        def result(self, timeout: float | None = None) -> str:
            joined.set()
            return super().result(timeout)

    def build_after_both_arrive(store: ServerStore, experiment: str, *, refresh: bool) -> str:
        started.set()
        assert release.wait(5), "report build was not released"
        return build(store, experiment, refresh=refresh)

    monkeypatch.setattr(server_reports, "Future", JoinedReport)
    monkeypatch.setattr(ServerStore, "_build_report", build_after_both_arrive)
    with _live_server(postgres, None) as origin, ThreadPoolExecutor(2) as readers:
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run="lab/job@0",
            run_uid="fixture",
            attempt_number=1,
            attempt="a",
            exp=int(time.time()) + 60,
        )
        record = RunRecord(id=grant.run, experiment="lab", kind="training")
        assert _post(origin, grant.sign(KEY), "run.json", record.model_dump_json().encode()) == 200
        route = origin + "/experiments/lab/report"
        first = readers.submit(_get, route)
        try:
            assert started.wait(5)
            second = readers.submit(_get, route)
            assert joined.wait(5)
        finally:
            release.set()
        assert first.result(5) == second.result(5) == _get(route)
        assert "Refresh report" in first.result()


def test_hosted_report_refresh_distinguishes_missing_runs_and_broken_declarations(
    postgres: str, tmp_path: Path
) -> None:
    file = tmp_path / "lab.py"
    file.write_text("raise ValueError('broken report declaration')\n")
    with _live_server(postgres, file) as origin:
        refresh = Request(origin + "/experiments/lab/report", data=b"", headers={"Origin": origin})
        with pytest.raises(HTTPError) as waiting:
            urlopen(refresh, timeout=5)
        with waiting.value as response:
            assert response.code == 404 and b"Waiting for run files." in response.read()

        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run="lab/coin@0",
            run_uid="fixture",
            attempt_number=1,
            attempt="a",
            exp=int(time.time()) + 60,
        )
        record = RunRecord(id=grant.run, experiment="lab", kind="training")
        assert _post(origin, grant.sign(KEY), "run.json", record.model_dump_json().encode()) == 200
        with pytest.raises(HTTPError) as broken:
            urlopen(refresh, timeout=5)
        with broken.value as response:
            assert response.code == 500 and b"broken report declaration" in response.read()


def test_report_refresh_requires_the_configured_browser_origin(
    postgres: str, tmp_path: Path
) -> None:
    file = tmp_path / "lab.py"
    file.write_text("")
    public = "https://etude.example:443"
    with _live_server(postgres, file, audience=public) as origin:
        url = origin + "/experiments/lab/report"
        for headers, status in (
            ({}, 403),
            ({"Origin": "null"}, 403),
            ({"Origin": origin}, 403),
            ({"Referer": "https://elsewhere.example/report"}, 403),
            ({"Origin": "https://elsewhere.example", "Referer": public + "/report"}, 403),
            ({"Origin": "https://etude.example"}, 404),
            ({"Referer": public + "/experiments/lab/report?embed=1"}, 404),
        ):
            with pytest.raises(HTTPError) as refused:
                urlopen(Request(url, data=b"", headers=headers), timeout=5)
            with refused.value as response:
                assert response.code == status


def test_server_finishes_request_handoff_on_sigterm(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    handoff = ThreadingHTTPServer.process_request

    def stop_during_handoff(
        server: ThreadingHTTPServer,
        request: socket.socket | tuple[bytes, socket.socket],
        address: object,
    ) -> None:
        signal.raise_signal(signal.SIGTERM)
        handoff(server, request, address)

    monkeypatch.setattr(ThreadingHTTPServer, "process_request", stop_during_handoff)
    with (
        closing(ServerStore(postgres, None)) as store,
        EtudeServer(("127.0.0.1", 0), store, None, request_timeout=5, request_limit=1) as server,
        ThreadPoolExecutor(1) as client,
    ):
        response = client.submit(_get, server.listen_origin + "/healthz")
        serve(server)
        assert response.result(timeout=5) == "ok"


@pytest.mark.parametrize(
    ("audience", "forwarded", "hsts"),
    [
        (None, None, None),
        (None, "https", "max-age=31536000; includeSubDomains"),
        ("https://etude.example", None, "max-age=31536000; includeSubDomains"),
    ],
)
def test_http_security_headers_on_pages_and_errors(
    postgres: str, audience: str | None, forwarded: str | None, hsts: str | None
) -> None:
    with _live_server(postgres, None, audience=audience) as origin:
        address = urlsplit(origin)
        assert address.hostname is not None
        headers = {"X-Forwarded-Proto": forwarded} if forwarded else {}
        with closing(HTTPConnection(address.hostname, address.port, timeout=5)) as client:
            for method, path, status in (
                ("GET", "/healthz", 200),
                ("GET", "/favicon.ico", 204),
                ("POST", "/api/files", 401),
                ("HEAD", "/", 501),
            ):
                client.request(method, path, headers=headers)
                with client.getresponse() as response:
                    assert response.status == status
                    assert response.getheader("X-Content-Type-Options") == "nosniff"
                    assert response.getheader("Referrer-Policy") == "no-referrer"
                    assert response.getheader("X-Frame-Options") == "SAMEORIGIN"
                    assert response.getheader("Strict-Transport-Security") == hsts
                    response.read()


def test_http_request_slots_bound_waiters_and_release_capacity(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, release = threading.Event(), threading.Event()
    read = _ServerHandler._read_body

    def pause(handler: _ServerHandler, size: int) -> bytes:
        entered.set()
        assert release.wait(5)
        return read(handler, size)

    monkeypatch.setattr(_ServerHandler, "_read_body", pause)
    audience = "https://etude.example"
    with (
        _live_server(postgres, None, audience=audience, request_limit=1) as origin,
        ThreadPoolExecutor(1) as client,
    ):
        token = _claims(KEY, audience).sign(KEY)
        writing = client.submit(_post, origin, token, "run.json", _DECLARATION.encode())
        try:
            assert entered.wait(5)
            with pytest.raises(HTTPError) as overload:
                _get(origin + "/healthz")
            with overload.value as response:
                assert response.code == 503
                assert response.headers["X-Content-Type-Options"] == "nosniff"
                assert response.headers["Referrer-Policy"] == "no-referrer"
                assert response.headers["X-Frame-Options"] == "SAMEORIGIN"
                assert (
                    response.headers["Strict-Transport-Security"]
                    == "max-age=31536000; includeSubDomains"
                )
        finally:
            release.set()
        assert writing.result(5) == 200
        assert _get(origin + "/healthz") == "ok"


def test_http_body_timeout_keeps_partial_evidence_out_of_postgres(postgres: str) -> None:
    with _live_server(postgres, None, request_timeout=0.5) as origin:
        address = urlsplit(origin)
        assert address.hostname is not None
        token = _claims(KEY, origin).sign(KEY)
        declaration = _DECLARATION.encode()
        with closing(HTTPConnection(address.hostname, address.port, timeout=5)) as client:
            client.putrequest("POST", "/api/files")
            client.putheader("Authorization", "Bearer " + token)
            client.putheader("Content-Type", "application/octet-stream")
            client.putheader("Content-Length", str(len(declaration)))
            client.putheader("X-Etude-Key", "run.json")
            client.putheader("X-Etude-Sha256", sha256(declaration).hexdigest())
            client.putheader("X-Etude-Modified-At", datetime.now(UTC).isoformat())
            client.endheaders(declaration[:1])
            with client.getresponse() as response:
                assert (response.status, response.read()) == (408, b"server_request_timeout")
        assert "No evidence received yet" in _get(origin + "/runs/fixture?observe=1")
        assert _post(origin, token, "run.json", declaration) == 200


def test_server_suppresses_aborted_client_tracebacks(
    postgres: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    reply = _ServerHandler.send_response
    dropped = [ConnectionResetError, BrokenPipeError]

    def send(self: _ServerHandler, code: int, message: str | None = None) -> None:
        if dropped:
            raise dropped.pop()  # the browser has dropped the connection before the reply
        reply(self, code, message)

    monkeypatch.setattr(_ServerHandler, "send_response", send)
    with _live_server(postgres, None) as origin:
        for _ in range(2):
            with pytest.raises(RemoteDisconnected):
                _get(origin + "/status")
        assert _get(origin + "/healthz") == "ok"
    assert "Traceback" not in capsys.readouterr().err


def test_hosted_get_distinguishes_render_and_storage_failures(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    fault: Exception = ValueError("invalid card")

    def cards(pages: Pages, *, observe: bool) -> str:
        raise fault

    monkeypatch.setattr(Pages, "experiments", cards)
    with _live_server(postgres, None) as origin:
        for fault, code in (
            (ValueError("invalid card"), 500),
            (StorageUnavailable("offline"), 503),
        ):
            with pytest.raises(HTTPError) as failed:
                _get(origin + "/")
            with failed.value as response:
                assert response.code == code and str(fault) in response.read().decode()


@pytest.mark.parametrize("sslmode", ["disable", "allow", "prefer", "require", "verify-ca", None])
def test_server_commands_refuse_unverified_remote_postgres(
    sslmode: str | None, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    url = "postgresql://db.example.invalid/etude"
    if sslmode is not None:
        url += "?sslmode=" + sslmode
    for command in (["run"], ["upgrade"], ["key", "create", "--owner", "alice"], ["key", "list"]):
        assert main(["server", *command, "--database-url", url]) == 1
        assert "requires sslmode=verify-full" in capsys.readouterr().err


def test_postgres_tls_policy_checks_libpq_routing_options(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("PGHOST", "PGHOSTADDR", "PGSERVICE"):
        monkeypatch.delenv(name, raising=False)
    for host in ("localhost", "127.0.0.1", "[::1]", ""):
        url = f"postgresql://{host}/etude"
        assert connection_string(url) == url
    socket_url = "postgresql:///etude?host=%2Fvar%2Frun%2Fpostgresql"
    assert connection_string(socket_url) == socket_url
    for url in (
        "postgresql://localhost,db.example/etude",
        "postgresql://localhost/etude?hostaddr=192.0.2.1",
        "postgresql:///etude?service=etude",
    ):
        with pytest.raises(ValueError, match="sslmode=verify-full"):
            connection_string(url)
    monkeypatch.setenv("PGHOSTADDR", "192.0.2.1")
    with pytest.raises(ValueError, match="sslmode=verify-full"):
        connection_string("postgresql://localhost/etude")
    remote = connection_string(
        "postgresql://db.example/etude?sslmode=verify-full&ssl_min_protocol_version=TLSv1.2"
        "&gssencmode=require"
    )
    options = conninfo_to_dict(remote)
    assert options["sslmode"] == "verify-full"
    assert options["ssl_min_protocol_version"] == "TLSv1.3"
    assert options["gssencmode"] == "disable"


def test_server_rejects_an_invalid_origin_before_connecting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "server").write_text("unreachable.invalid")
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.delenv("ETUDE_CONTROLLER_LOCAL", raising=False)
    monkeypatch.setenv("ETUDE_SERVER_URL", "http://example.invalid/path")
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    assert main(["server", "run", "--database-url", "postgresql://example.invalid/db"]) == 1
    assert (
        "ETUDE_SERVER_URL must be an HTTPS origin or loopback HTTP origin"
        in capsys.readouterr().err
    )


def test_server_cli_accepts_only_grants_for_its_configured_origin(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    configured = "https://etude.example"
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    monkeypatch.setenv("ETUDE_SERVER_URL", configured)

    with _server(tmp_path) as origin:
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run="lab/coin@0",
            run_uid="fixture",
            attempt_number=1,
            attempt="first",
            exp=int(time.time()) + 3600,
        )
        run = b'{"id":"lab/coin@0","experiment":"lab","kind":"training"}'
        assert _post(origin, grant.sign(KEY), "run.json", run) == 403
        granted = grant.model_copy(update={"origin": configured})
        assert _post(origin, granted.sign(KEY), "run.json", run) == 200


def _create_issuer_key(owner: str, *roots: str) -> IssuerKey:
    key = IssuerKey.generate()
    create_key(os.environ["ETUDE_SERVER_DATABASE_URL"], key, owner=owner, roots=roots)
    return key


def test_server_key_creation_prints_the_issuer_key_once(
    postgres: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["server", "encryption-key", "generate"]) == 0
    encryption_key = capsys.readouterr().out.strip()
    assert encryption_key.startswith("etudeenc_")
    assert len(decode_key(encryption_key.removeprefix("etudeenc_"))) == 32
    # The fixture's issuer key is wrapped under the original encryption key.
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", encryption_key)
    assert encryption_key not in sanitize(encryption_key)
    with psycopg.connect(postgres) as db:
        db.execute("DELETE FROM issuer_keys WHERE key_id=%s", (KEY.kid,))

    prefix = "s3://runs/alice"
    assert main(["server", "key", "create", "--owner", "alice", "--root", prefix]) == 0
    created = capsys.readouterr()
    key = IssuerKey.parse(created.out.strip())
    assert not created.err
    assert main(["server", "key", "list"]) == 0
    listed = capsys.readouterr().out
    assert f"{key.kid}  alice  active  {prefix}" in listed and key.text() not in listed

    binaries = Path(str(distribution("pgserver").locate_file("pgserver/pginstall/bin")))
    dump = subprocess.run(
        [binaries / "pg_dump", "--data-only", "--table=issuer_keys", postgres],
        check=True,
        capture_output=True,
    ).stdout
    assert key.kid.encode() in dump
    assert all(
        value not in dump
        for value in (key.secret, key.secret.hex().encode(), encode_key(key.secret).encode())
    )
    with _live_server(postgres, None) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", key.text())
        signer = ServerSigner.configured()
        assert signer is not None and signer.key == key
        token = _claims(signer.key, origin).sign(signer.key)
        payload, signature = token.split(".")
        claims = json.loads(decode_key(payload))
        assert claims["v"] == 1 and "alg" not in claims
        assert decode_key(signature) == hmac.digest(key.secret, payload.encode(), "sha384")
        assert _post(origin, token, "run.json", _DECLARATION.encode()) == 200


@pytest.mark.parametrize(
    "value",
    [None, encode_key(bytes(32)), "etudeenc_" + encode_key(bytes(31)), "etudeenc_!"],
    ids=["missing", "unprefixed", "wrong-length", "invalid-encoding"],
)
def test_server_requires_a_valid_encryption_key(
    value: str | None, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_ENCRYPTION_KEY", raising=False)
    if value is not None:
        monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", value)
    for command in (["run"], ["key", "create", "--owner", "alice"]):
        assert main(["server", *command, "--database-url", "postgresql://127.0.0.1/db"]) == 1
        rejected = capsys.readouterr()
        assert "set ETUDE_SERVER_ENCRYPTION_KEY" in rejected.err
        assert not rejected.out


def _claims(key: IssuerKey, origin: str, **update: object) -> ServerGrant:
    now = int(time.time())
    grant = ServerGrant(
        kid=key.kid,
        origin=origin,
        iat=now,
        exp=now + 600,
        run="lab/coin@0",
        run_uid="fixture",
        attempt="first",
        attempt_number=1,
    )
    return grant.model_copy(update=update)


@pytest.mark.parametrize("change", ["encryption_key", "owner", "key_id"])
def test_server_rejects_keys_with_invalid_wrapping(
    change: str, postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    record = _DECLARATION.encode()
    if change == "encryption_key":
        monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    else:
        with psycopg.connect(postgres) as db:
            if change == "owner":
                db.execute("UPDATE issuer_keys SET owner='other' WHERE key_id=%s", (KEY.kid,))
            else:
                db.execute(
                    "UPDATE issuer_keys SET key_id=%s WHERE key_id=%s",
                    (IssuerKey.generate().kid, KEY.kid),
                )
    with _live_server(postgres, None) as origin:
        assert _post(origin, _claims(KEY, origin).sign(KEY), "run.json", record) == 503


_DECLARATION = RunRecord(id="lab/coin@0", experiment="lab", kind="training").model_dump_json()


def test_portable_files_accept_additions_and_grants_require_known_claims(postgres: str) -> None:
    with _live_server(postgres, None) as origin:
        grant = _claims(KEY, origin)
        record = json.dumps({**json.loads(_DECLARATION), "future_metadata": {"notes": []}}).encode()
        outcome = b'{"state":"finished","counters":{},"future_metadata":{"notes":[]}}'
        claims = grant.model_dump(mode="json")
        for invalid in (
            dict(claims, future_claim=True),
            dict(claims, repair="files"),
            {name: value for name, value in claims.items() if name != "v"},
            {name: value for name, value in claims.items() if name != "iat"},
            dict(claims, v=2),
            dict(claims, alg="hmac-sha384"),
        ):
            payload = encode_key(json.dumps(invalid).encode())
            signed = payload + "." + encode_key(KEY.sign(payload.encode()))
            assert _post(origin, signed, "run.json", record) == 401
        token = grant.sign(KEY)
        assert _post(origin, token, "run.json", record) == 200
        assert _post(origin, token, "outcome.json", outcome) == 200
        _wait_projection(postgres, grant.run_uid)
        assert '<span class="pill">finished</span>' in _get(origin + "/runs/fixture")
        with psycopg.connect(postgres) as db:
            assert dict(db.execute("SELECT key,body FROM run_files").fetchall()) == {
                "run.json": record,
                "outcome.json": outcome,
            }


def test_server_keeps_each_run_with_the_owner_that_created_it(postgres: str) -> None:
    rotated, other = _create_issuer_key("fixture", "*"), _create_issuer_key("other", "*")
    with _live_server(postgres, None) as origin:
        declaration = _DECLARATION.encode()
        assert _post(origin, _claims(KEY, origin).sign(KEY), "run.json", declaration) == 200
        # A valid issuer cannot take over another owner's run, even as a newer attempt.
        hijack = _claims(other, origin, attempt="hijack", attempt_number=9)
        assert _post(origin, hijack.sign(other), "run.json", declaration) == 403
        # A rotated key of the same owner continues the run.
        second = _claims(rotated, origin, attempt="second", attempt_number=2)
        assert _post(origin, second.sign(rotated), "run.json", declaration) == 200
        # The other owner's own runs are unaffected.
        own = _claims(other, origin, run="lab/coin@1", run_uid="other")
        record = RunRecord(id="lab/coin@1", experiment="lab", kind="training")
        assert _post(origin, own.sign(other), "run.json", record.model_dump_json().encode()) == 200
    with psycopg.connect(postgres) as db:
        owners: dict[str, str] = dict(db.execute("SELECT uid,owner FROM runs").fetchall())
        attempts = db.execute("SELECT run_uid,attempt_id FROM attempts ORDER BY 1,2").fetchall()
    assert owners == {"fixture": "fixture", "other": "other"}
    assert attempts == [("fixture", "first"), ("fixture", "second"), ("other", "first")]


def test_server_checks_storage_scope_before_probing_evaluation_objects(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    allowed = tmp_path.resolve() / "lab"
    sibling = allowed.with_name("labs")
    key = _create_issuer_key("lab", allowed.as_uri())
    rootless = _create_issuer_key("lab")
    root = allowed / "coin"
    block = _block(root, 1)
    probes: list[str] = []

    def counted(storage: Storage, key: str) -> bool:
        probes.append(key)
        return probe_artifact(storage, key)

    monkeypatch.setattr(postgres_store, "probe_artifact", counted)
    with _live_server(postgres, None) as origin:
        refused = _claims(key, origin, storage_root=sibling.as_uri())
        token = refused.sign(key)
        declaration = RunRecord(id=refused.run, experiment="lab", kind="evaluation")
        environment = Environment(name="lab", files="0" * 64)
        for path, body in (("run.json", declaration), ("environment.json", environment)):
            assert _post(origin, token, path, body.model_dump_json().encode()) == 200
        empty = Block(writer="ab", written_ns=2, matches=(), tables=())
        assert _post_block(
            origin, token, file_key(empty.name, "block.json"), empty.model_dump_json().encode(), {}
        ) == (200, "")
        rooted = _claims(rootless, origin, storage_root=root.as_uri()).sign(rootless)
        for denied in (token, rooted):
            assert _post_block(origin, denied, *block) == (403, "server_storage_root_refused")
        assert not probes
        assert "server_storage_root_refused" in _get(origin + "/runs/fixture")

        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT key FROM run_objects").fetchall() == []
            allowed_token = _claims(key, origin, storage_root=root.as_uri()).sign(key)
            assert _post_block(origin, allowed_token, *block) == (200, "")
            assert db.execute("SELECT key,storage_root FROM run_objects").fetchall() == [
                (next(iter(block[2])), root.as_uri())
            ]
        assert probes == list(block[2])
        assert "server_storage_root_refused" not in _get(origin + "/runs/fixture")


def test_server_checks_grant_audience_and_lifetime(postgres: str, tmp_path: Path) -> None:
    declaration = _DECLARATION.encode()
    public = "https://etude.example"
    # Behind a loopback reverse proxy, the pinned public origin is the only audience,
    # and that origin's grants cannot name local files.
    with _live_server(postgres, None, audience=public) as origin:
        assert _post(origin, _claims(KEY, origin).sign(KEY), "run.json", declaration) == 403
        assert _post(origin, _claims(KEY, public).sign(KEY), "run.json", declaration) == 200
        local = _claims(KEY, public, storage_root=tmp_path.resolve().as_uri())
        assert _post(origin, local.sign(KEY), "run.json", declaration) == 403
    now = int(time.time())
    with _live_server(postgres, None) as origin:
        # An unpinned loopback server accepts only loopback audiences.
        assert _post(origin, _claims(KEY, public).sign(KEY), "run.json", declaration) == 403
        for refused in (
            {"exp": now - 1},
            {"iat": now - 60, "exp": now - 60 + MAX_GRANT_SECONDS + 1},
            {"iat": now + 3600, "exp": now + 7200},
        ):
            grant = _claims(KEY, origin, **refused)
            assert _post(origin, grant.sign(KEY), "run.json", declaration) == 403, refused
        forged = _claims(KEY, origin, run_uid="forged").sign(KEY).split(".")[0]
        valid = _claims(KEY, origin).sign(KEY)
        assert _post(origin, forged + "." + valid.split(".")[1], "run.json", declaration) == 401
        unknown = IssuerKey.generate()
        assert _post(origin, _claims(unknown, origin).sign(unknown), "run.json", declaration) == 401
        assert _post(origin, valid, "run.json", declaration) == 200
    with closing(ServerStore(postgres, None)) as store:
        for audience in (None, "http://127.0.0.1:8765"):
            with pytest.raises(ValueError, match="ETUDE_SERVER_URL"):
                EtudeServer(("0.0.0.0", 0), store, audience, request_timeout=10, request_limit=8)


def test_revocation_applies_at_once_on_every_server(postgres: str, tmp_path: Path) -> None:
    key = _create_issuer_key("lab", "*")
    declaration = _DECLARATION.encode()
    with _live_server(postgres, None) as first, _live_server(postgres, None) as second:
        token = _claims(key, first).sign(key)
        assert _post(first, token, "run.json", declaration) == 200
        assert _post(second, _claims(key, second).sign(key), "run.json", declaration) == 200
        assert main(["server", "key", "revoke", key.kid]) == 0
        assert _post(first, token, "run.json", declaration) == 401
        assert _post(second, _claims(key, second).sign(key), "run.json", declaration) == 401


def test_unknown_keys_refresh_issuer_keys_once_per_interval(postgres: str, tmp_path: Path) -> None:
    log = tmp_path / "sql.log"
    with closing(ServerStore(postgres, None)) as store:
        mark = log.stat().st_size
        assert store.issuer_key(KEY.kid) == KEY
        assert all(store.issuer_key(IssuerKey.generate().kid) is None for _ in range(20))
        late = _create_issuer_key("late")
        # The new key becomes visible after the cache refresh interval.
        assert store.issuer_key(late.kid) is None
        reads = log.read_bytes()[mark:].decode().count("FROM issuer_keys WHERE revoked_at")
        assert reads == 1


@pytest.mark.parametrize("numbered", [True, False], ids=["controller", "local"])
def test_run_pages_follow_the_active_attempt_and_its_stored_outcome(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, numbered: bool
) -> None:
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    with _server(tmp_path) as origin:
        run = origin + "/runs/fixture"
        charts = run + "?tab=charts"
        table = origin + "/experiments/lab/status"
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run="lab/coin@0",
            run_uid="fixture",
            attempt_number=1 if numbered else None,
            attempt="first",
            exp=int(time.time()) + 3600,
        )
        token = grant.sign(KEY)
        early = grant.model_copy(
            update={"run": "other/job@0", "run_uid": "early", "attempt": "early"}
        )
        ended = b'{"state":"finished","counters":{}}'
        assert _post(origin, early.sign(KEY), "outcome.json", ended) == 200
        _wait_for(lambda: '<span class="pill">finished</span>' in _get(origin + "/runs/early"))
        record = b'{"id":"lab/coin@0","experiment":"lab","kind":"training"}'
        assert _post(origin, token, "run.json", record) == 200
        checkpoint = b'{"ordinal":1,"artifact":{"uri":"file:///first.bin"},"at":{"steps":1}}'
        assert _post(origin, token, "checkpoints/outcome.json", checkpoint) == 200
        _wait_projection(postgres, grant.run_uid)
        overview = _get(run)
        assert "Waiting for an attempt observation" in overview and "first.bin" in overview
        assert "Waiting for sealed metrics." in overview
        empty_selection = _get(table + "?run=unknown&tab=curves")
        assert "The selected run is unavailable in this experiment." in empty_selection

        observation = AttemptObservation(
            producer_seq=1,
            phase="setting_up",
            started_at=None,
            finished_at=None,
            outcome=None,
            cause=None,
            exit_code=None,
            clocks={"steps": 3},
            tally=None,
            context=AttemptContext(
                machine="bench",
                hardware="L4",
                max_attempts=3,
                until=None,
                source=None,
                config=None,
            ),
            console=None,
        )
        sql_log = tmp_path / "sql.log"
        mark = sql_log.stat().st_size
        setup_body = observation.model_dump_json().encode()
        assert _post(origin, token, None, setup_body) == 200
        # The ordinary push checks its key, locks the run, writes its observation and
        # updates its summary.
        statements = sql_log.read_bytes()[mark:].decode()
        assert statements.count(": INSERT INTO") == 1
        assert statements.count(": SELECT") == 3
        assert statements.count(": UPDATE") == 2
        assert "1 setting up" in _get(origin + "/status")
        assert '<span class="pill">setting up</span>' in _get(table)
        header = _get(charts).split('<nav class="tabs" aria-label="Run tabs"')[0]
        assert '<span class="pill">setting up</span>' in header
        assert "Attempt 1 of 3 · bench · L4 · steps 3" in header
        pane = _get(table + "?tab=curves").split('<aside id="run-detail"')[1]
        assert (
            '<span class="pill">setting up</span> · Attempt 1 of 3 · bench · L4 · steps 3' in pane
        )
        assert "Waiting for sealed metrics." in pane and 'class="run-curves"' not in pane
        assert "Last progress" not in _get(charts)

        now = datetime.now(UTC)
        advanced = now - timedelta(minutes=15)
        running = observation.model_copy(
            update={
                "phase": "running",
                "producer_seq": 2,
                "started_at": advanced,
                "progress_idle_seconds": 0,
            }
        )
        assert _post(origin, token, None, running.model_dump_json().encode()) == 200
        freshness = "SELECT last_push_at,last_progress_at FROM runs WHERE address=%s"
        with psycopg.connect(postgres, autocommit=True) as db:
            received = db.execute(freshness, (grant.run,)).fetchone()
            assert received and received[1] == received[0]
            assert '<span class="pill">running</span>' in _get(charts)
            heartbeat = running.model_copy(update={"producer_seq": 3, "progress_idle_seconds": 660})
            assert _post(origin, token, None, heartbeat.model_dump_json().encode()) == 200
            pushed = db.execute(freshness, (grant.run,)).fetchone()
            assert pushed and pushed[0] > received[0]
            assert pushed[0] - pushed[1] == timedelta(minutes=11)
            cards = _get(origin + "/status")
            assert 'data-state="stalled"' in cards and "1 stalled" in cards
            assert "Last progress" in cards
            assert "No open experiments" not in cards
            for url in (charts, table):
                page = _get(url)
                assert '<span class="pill">stalled</span>' in page
                assert "Last push" in page and "Last progress" in page
            assert '-stalled"' in _get(charts + "&observe=1")
            db.execute("UPDATE runs SET last_push_at=%s WHERE address=%s", (advanced, grant.run))
            assert '-no end recorded"' in _get(charts + "&observe=1")
            cards = _get(origin + "/status")
            assert "1 no end recorded" in cards and "No open experiments" in cards

            resumed = running.model_copy(
                update={"producer_seq": 4, "clocks": {"steps": 4}, "progress_idle_seconds": 0}
            )
            assert _post(origin, token, None, resumed.model_dump_json().encode()) == 200
            assert '<span class="pill">running</span>' in _get(charts)
            last = db.execute(freshness, (grant.run,)).fetchone()
            assert last and last[1] == last[0]
            without_progress = resumed.model_copy(
                update={"producer_seq": 5, "progress_idle_seconds": None}
            )
            assert _post(origin, token, None, without_progress.model_dump_json().encode()) == 200
            saved = db.execute(freshness, (grant.run,)).fetchone()
            assert saved and saved[1] == last[1]
        completed = (
            observation.model_copy(
                update={
                    "producer_seq": 6,
                    "phase": "done",
                    "finished_at": now,
                    "outcome": "succeeded",
                }
            )
            .model_dump_json()
            .encode()
        )
        assert _post(origin, token, None, completed) == 200
        assert '<span class="pill">finished</span>' in _get(charts)
        assert _post(origin, token, "outcome.json", ended) == 200
        assert '<span class="pill">finished</span>' in _get(charts)
        assert _post(origin, early.sign(KEY), None, completed) == 200
        assert '<span class="pill">finished</span>' in _get(origin + "/runs/early")
        assert '<span class="pill">finished</span>' in _get(table)
        cards = _get(origin + "/status")
        assert "1 finished" in cards and "No open experiments" in cards
        for state in ("failed", "stopped"):
            outcome = json.dumps({"state": state, "counters": {}}).encode()
            assert _post(origin, token, "outcome.json", outcome) == 200
            _wait_projection(postgres, grant.run_uid)
            assert f'<span class="pill">{state}</span>' in _get(charts)
            assert f'<span class="pill">{state}</span>' in _get(table)

        replacement = grant.model_copy(
            update={"attempt": "second", "attempt_number": 2 if numbered else None}
        )
        token = replacement.sign(KEY)
        assert _post(origin, token, "run.json", record) == 200
        assert _post(origin, grant.sign(KEY), "outcome.json", ended) == 409
        page = _get(charts)
        assert '<span class="pill">running</span> · Attempt 2' in page
        assert "Last progress" not in page
        files = _get(run + "?tab=files")
        assert "<code>outcome.json</code>" not in files
        assert "<code>checkpoints/outcome.json</code>" in files
        with psycopg.connect(postgres) as db:
            replaced = db.execute(freshness, (grant.run,)).fetchone()
            assert replaced and replaced[1] is None
        cards = _get(origin + "/status")
        assert "1 running" in cards and "No open experiments" not in cards
        assert _post(origin, token, "outcome.json", b'{"state":"stopped","counters":{}}') == 200
        _wait_projection(postgres, grant.run_uid)
        assert '<span class="pill">stopped</span> · Attempt 2' in _get(charts)
        terminal = observation.model_copy(
            update={
                "producer_seq": 3,
                "phase": "done",
                "started_at": now,
                "finished_at": now,
                "outcome": "lost",
                "cause": "machine_lost",
            }
        )
        final_body = terminal.model_dump_json().encode()
        assert _post(origin, token, None, final_body) == 200
        with psycopg.connect(postgres) as db:
            received = db.execute(freshness, (grant.run,)).fetchone()
            assert _post(origin, token, None, final_body) == 200
            reopened = running.model_copy(update={"producer_seq": 4})
            assert _post(origin, token, None, reopened.model_dump_json().encode()) == 409
            assert db.execute(freshness, (grant.run,)).fetchone() == received
        header = _get(charts).split('<nav class="tabs" aria-label="Run tabs"')[0]
        assert '<span class="pill">lost</span>' in header and "machine_lost" in header

        third = grant.model_copy(
            update={"attempt": "third", "attempt_number": 3 if numbered else None}
        )
        token = third.sign(KEY)
        assert _post(origin, token, None, setup_body) == 200
        assert _post(origin, token, "outcome.json", b'{"state":"failed","counters":{}}') == 200
        assert '<span class="pill">setting up</span>' in _get(charts)


def test_push_acknowledges_during_projection_and_coalesces_the_new_attempt(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, release = threading.Event(), threading.Event()
    record = (
        RunRecord(
            id="lab/coin@0",
            experiment="lab",
            kind="training",
            clocks=(Clock(name="steps", kind="step", meaning="steps"),),
        )
        .model_dump_json()
        .encode()
    )
    panels = ServerStore._panels
    projections: list[str] = []
    chart_files: list[str] = []

    def paused(store: ServerStore, experiment: str) -> Report:
        projections.append(experiment)
        if len(projections) == 1:
            started.set()
            assert release.wait(5)
        return panels(store, experiment)

    def chart(storage: Storage, data: RunData, report: Report, clock: str) -> RunCharts:
        chart_files.extend(storage.keys(""))
        return run_chart_data(storage, data, report, clock)

    with _live_server(postgres, None) as origin:
        first = ServerGrant(
            kid=KEY.kid,
            origin=origin, run="lab/coin@0", run_uid="coin", attempt="first", attempt_number=1,
            exp=int(time.time()) + 60,
        )  # fmt: skip
        token = first.sign(KEY)
        assert _post(origin, token, "run.json", record) == 200
        _wait_projection(postgres, first.run_uid)
        monkeypatch.setattr(ServerStore, "_panels", paused)
        monkeypatch.setattr(postgres_store, "run_chart_data", chart)
        ended = b'{"state":"finished","counters":{}}'
        try:
            assert _post(origin, token, "outcome.json", ended) == 200
            assert started.wait(5)
            retry = first.model_copy(update={"attempt": "second", "attempt_number": 2})
            replacement = retry.sign(KEY)
            assert _post(origin, replacement, "run.json", record) == 200
            table = RowTable(rows=({"answer": 42},)).model_dump_json().encode()
            artifact = f"artifacts/{sha256(table).hexdigest()}.json"
            assert _post(origin, replacement, artifact, table) == 200
            keys = []
            for step, loss, writer in ((1, 7, "0123456789ab"), (2, 3, "abcdef012345")):
                rows = Builder(("steps",))
                rows.add(step, {"steps": step}, {"loss": loss})
                key = tail_key(0, writer)
                keys.append(key)
                assert _post(origin, replacement, key, encode(rows.columns(writer, 0))) == 200
        finally:
            release.set()
        _wait_projection(postgres, first.run_uid)
        assert projections == ["lab", "lab"]
        assert chart_files == sorted(["run.json", *keys])
        assert '<span class="pill">running</span> · Attempt 2' in _get(f"{origin}/runs/coin")
        page = _training(_get(f"{origin}/runs/coin?tab=charts"))
        assert page.training.series["steps"]["loss"][0].mean == [7, 3]


def test_a_launched_run_shows_one_position_on_its_own_clock(postgres: str, tmp_path: Path) -> None:
    source = tmp_path / "tracking"
    address = "lab/coin@0"
    # Two clocks; the run's first declared clock, updates, is its position clock.
    with open_run(
        experiment="lab", run="coin@0", clocks=["updates", "steps"], directory=source
    ) as run:
        run.log({"loss": 1.0}, updates=100, steps=6400)
    root = source / address
    keys = ["run.json"] + [
        path.relative_to(root).as_posix()
        for path in sorted((root / "metrics").iterdir())
        if run_file(path.relative_to(root).as_posix())
    ]

    def observe(until: Until | None, clocks: dict[str, float]) -> AttemptObservation:
        return AttemptObservation(
            producer_seq=1,
            phase="running" if clocks else "setting_up",
            started_at=datetime.now(UTC) if clocks else None,
            finished_at=None,
            outcome=None,
            cause=None,
            exit_code=None,
            clocks=clocks,
            tally=None,
            context=AttemptContext(
                machine="pod", hardware=None, max_attempts=2, until=until, source=None, config=None
            ),
            console=None,
        )

    def positions(origin: str) -> list[str]:
        url = f"{origin}/runs/{_run_uid(root)}"
        header = _get(url).split('<nav class="tabs" aria-label="Run tabs"')[0]
        return [header, _get(origin + "/experiments/lab/status"), _get(origin + "/status")]

    def grant(origin: str, attempt: int) -> str:
        return ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=address,
            run_uid=_run_uid(root),
            attempt_number=attempt,
            attempt=str(attempt),
            exp=int(time.time()) + 60,
        ).sign(KEY)

    def published() -> int:
        with psycopg.connect(postgres) as db:
            row = db.execute("SELECT published_rev FROM runs WHERE address=%s", (address,))
            return int((row.fetchone() or (0,))[0])

    sql_log = tmp_path / "sql.log"
    with _live_server(postgres, None) as origin:
        first = grant(origin, 1)
        live = observe(None, {"steps": 3200, "updates": 50})
        assert _post(origin, first, None, live.model_dump_json().encode()) == 200
        # Without a record the view knows no position clock yet.
        assert all("steps 3200" in page for page in positions(origin))
        assert _post(origin, first, "run.json", (root / "run.json").read_bytes()) == 200
        _wait_projection(postgres, _run_uid(root))
        assert all("updates 50" in page for page in positions(origin))
        mark = sql_log.stat().st_size
        for key in keys[1:]:
            assert _post(origin, first, key, (root / key).read_bytes()) == 200
        queries = sql_log.read_bytes()[mark:].decode()
        assert queries.count("SELECT number,attempt_id FROM attempts") == len(keys) - 1
        assert "SELECT observation FROM attempts" not in queries
        _wait_projection(postgres, _run_uid(root))
        assert all("updates 100" in page for page in positions(origin))
        assert not any("steps 3200" in page for page in positions(origin))

        second = grant(origin, 2)
        revision = published()
        setup = observe(Until(clock="updates", value=200), {})
        assert _post(origin, second, None, setup.model_dump_json().encode()) == 200
        # A target joins the sealed position without republishing charts.
        assert published() == revision
        assert _post(origin, second, "run.json", (root / "run.json").read_bytes()) == 200
        pages = positions(origin)
        assert all("updates 100 / 200" in page for page in pages)
        assert not any("Target updates" in page for page in pages)

        # A resume that drops its target drops the stale one with it.
        resumed = observe(None, {}).model_dump_json().encode()
        assert _post(origin, grant(origin, 3), None, resumed) == 200
        pages = positions(origin)
        assert all("updates 100" in page for page in pages)
        assert not any("/ 200" in page for page in pages)


@pytest.mark.parametrize("delivery", ["original_first", "forwarded"])
def test_training_results_follow_writer_time(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, delivery: str
) -> None:
    source = tmp_path / "runs"
    uid, address = "training", "lab/train@0"
    roots: dict[int, Path] = {}
    keys: dict[int, list[str]] = {}
    for number, rows in ((1, {1: 10, 2: 200}), (2, {2: 20, 3: 30})):
        base = source / str(number)
        root = roots[number] = base / address
        weights = tmp_path / f"{number}.pt"
        weights.write_bytes(bytes([number]))
        with monkeypatch.context() as assigned:
            assigned.setenv("ETUDE_OUT", str(root / "out"))
            assigned.setenv("ETUDE_RUN_UID", uid)
            assigned.setenv("ETUDE_ATTEMPT", f"a{number}")
            with open_run(experiment="lab", run="train@0", clocks=["steps"], directory=base) as run:
                for step, loss in rows.items():
                    run.log({"loss": loss}, steps=step)
                assert run.checkpoint(weights, {"steps": float(max(rows))}) is not None
        storage = DirectoryStorage(root)
        (writer_key,) = [key for key in storage.keys("metrics/") if key.endswith(".json")
                        and run_file(key)]  # fmt: skip
        writer = RunWriter.model_validate_json(storage.get(writer_key))
        assert writer.attempt == f"a{number}"
        start = number * 1000
        storage.put(
            writer_key, writer.model_copy(update={"started_ms": start}).model_dump_json().encode()
        )
        # The stored checkpoint descriptors have their own host wall times.
        (checkpoint_key,) = [key for key in storage.keys("checkpoints/") if key.endswith(".json")]
        descriptor = CheckpointRecord.model_validate_json(storage.get(checkpoint_key))
        storage.put(
            checkpoint_key,
            descriptor.model_copy(update={"wall_ms": start + 1}).model_dump_json().encode(),
        )
        keys[number] = ["run.json", writer_key, *(
            key for key in sorted(storage.keys("")) if run_file(key)
            and key != writer_key and key.startswith(("checkpoints/", "metrics/"))
        )]  # fmt: skip

    with _live_server(postgres, None) as origin:
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin, run=address, run_uid=uid, attempt="a2", attempt_number=2,
            exp=int(time.time()) + 60,
        )  # fmt: skip
        tokens = {1: grant.model_copy(update={"attempt": "a1", "attempt_number": 1}).sign(KEY),
                  2: grant.sign(KEY)}  # fmt: skip
        order = (1, 2) if delivery == "original_first" else (2, 1)
        for n in order:
            sender = 2 if delivery == "forwarded" else n
            for key in keys[n]:
                if delivery == "forwarded" and n == 1 and key == "run.json":
                    continue
                assert _post(origin, tokens[sender], key, (roots[n] / key).read_bytes()) == 200
        _wait_projection(postgres, uid)
        run_url = f"{origin}/runs/{uid}"
        overview = _get(run_url)
        assert "steps 3" in overview
        run_page = _training(_get(run_url + "?tab=charts"))
        report_page = _training(_get(origin + "/experiments/lab/report"))
        with psycopg.connect(postgres) as db:
            assert db.execute(
                "SELECT reached->'steps' FROM runs WHERE uid=%s", (uid,)
            ).fetchone() == (3,)
            if delivery != "forwarded":
                # Both ordinal-1 descriptors are retained and the later save is listed.
                checkpoints = _get(run_url + "?tab=checkpoints")
                assert "steps-3.pt" in checkpoints and "steps-2.pt" not in checkpoints
                assert "checkpoints/steps-2.json" in _get(run_url + "?tab=files")
                other_key = "metrics/abcdef123456.json"
                foreign = RunWriter(writer="abcdef123456", attempt="unrelated", host="other",
                                    started_ms=1).model_dump_json().encode()  # fmt: skip
                assert _post(origin, tokens[1], other_key, foreign) == 409
                before = (roots[2] / "checkpoints/steps-3.json").read_bytes()
                conflicting = before.replace(b'"ordinal":1', b'"ordinal":3')
                assert conflicting != before
                assert _post(origin, tokens[1], "checkpoints/steps-3.json", conflicting) == 409
                assert db.execute(
                    "SELECT body FROM run_files WHERE run_uid=%s AND key='checkpoints/steps-3.json'",
                    (uid,),
                ).fetchone() == (before,)
    output = tmp_path / "report"
    assert (
        main(["report", "--experiment", "lab", "--source", str(source), "--out", str(output)]) == 0
    )
    offline_report = _training((output / "lab.html").read_text())
    for page in (run_page, report_page, offline_report):
        (trace,) = page.training.series["steps"]["loss"]
        assert (trace.x, trace.mean) == ([1, 2, 3], [10, 20, 30])


def test_server_keeps_the_current_declaration_bytes(postgres: str) -> None:
    address, uid = "lab/train@0", "training"
    old = b'{"id":"lab/train@0","experiment":"lab","clocks":[{"name":"steps","kind":"step","meaning":"steps"}]}'
    current = b'{ "id": "lab/train@0", "experiment": "lab" }'
    with _live_server(postgres, None) as origin, psycopg.connect(postgres) as db:
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin, run=address, run_uid=uid, attempt="one", attempt_number=1,
            exp=int(time.time()) + 60,
        )  # fmt: skip
        first = grant.sign(KEY)
        second = grant.model_copy(update={"attempt": "two", "attempt_number": 2}).sign(KEY)
        assert _post(origin, first, "run.json", old) == 200
        assert _post(origin, second, "run.json", current) == 200
        assert _post(origin, first, "run.json", old) == 409
        assert db.execute(
            "SELECT body,sha256 FROM run_files WHERE run_uid=%s AND key='run.json'", (uid,)
        ).fetchone() == (current, sha256(current).hexdigest())


def test_overview_pace_after_a_resume_excludes_the_idle_time_between_writers(
    postgres: str,
) -> None:
    uid = "resumed"
    record = RunRecord(
        id="lab@0",
        uid=uid,
        experiment="lab",
        kind="training",
        job_name="fit",
        clocks=(Clock(name="updates", kind="step", meaning="optimizer updates"),),
    )
    wall_ms = int(time.time() * 1000)
    first, second = "aaaaaaaaaaaa", "bbbbbbbbbbbb"
    earlier = Builder(("updates",))
    earlier.add(wall_ms - 600_000, {"updates": 1}, {"loss": 2})
    earlier.add(wall_ms - 590_000, {"updates": 10}, {"loss": 1.5})
    resumed = Builder(("updates",))
    resumed.add(wall_ms - 10_000, {"updates": 11}, {"loss": 1.2})
    resumed.add(wall_ms, {"updates": 20}, {"loss": 1})
    with _live_server(postgres, None) as origin:
        token = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=record.id,
            run_uid=uid,
            attempt_number=2,
            attempt="b",
            exp=int(time.time()) + 60,
        ).sign(KEY)
        assert _post(origin, token, "run.json", record.model_dump_json().encode()) == 200
        assert _post(origin, token, tail_key(0, first), encode(earlier.columns(first, 0))) == 200
        assert _post(origin, token, tail_key(0, second), encode(resumed.columns(second, 0))) == 200
        _wait_projection(postgres, uid)
        assert "<b>Mean pace</b> 0.9 updates/s" in _get(origin + f"/runs/{uid}")


@pytest.mark.parametrize("parent_first", [False, True])
def test_overview_updates_a_continuation_link_and_estimates_its_end(
    postgres: str, tmp_path: Path, parent_first: bool
) -> None:
    parent = RunRecord(id="lab@0", uid="parent", experiment="lab", kind="training", job_name="fit")
    child = RunRecord(
        id="lab/child@0",
        experiment="lab",
        kind="training",
        job_name="fit",
        clocks=(
            Clock(name="updates", kind="step", meaning="optimizer updates"),
            Clock(name="steps", kind="step", meaning="training steps"),
        ),
        continues=Continuation(
            parent=parent.source_key, parent_uid=parent.uid, clock="steps", value=1000
        ),
    )
    sampled = datetime(2026, 10, 1, 12, tzinfo=UTC)
    wall_ms = int(sampled.timestamp() * 1000)
    rows = Builder(("updates", "steps"))
    rows.add(wall_ms - 60_000, {"steps": 1000, "updates": 10}, {"loss": 2})
    rows.add(wall_ms, {"steps": 1400, "updates": 20}, {"loss": 1})
    writer = "0123456789ab"
    with _live_server(postgres, None) as origin:
        grant = ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=child.id,
            run_uid="fixture",
            attempt_number=1,
            attempt="a",
            exp=int(time.time()) + 60,
        )
        token = grant.sign(KEY)
        parent_token = grant.model_copy(update={"run": parent.id, "run_uid": "parent"}).sign(KEY)
        other = parent.model_copy(update={"uid": "other", "job_name": "other fit"})
        other_token = grant.model_copy(update={"run": other.id, "run_uid": "other"}).sign(KEY)
        assert _post(origin, other_token, "run.json", other.model_dump_json().encode()) == 200
        assert child.continues is not None
        legacy = child.model_copy(
            update={
                "id": "lab/legacy",
                "job_name": "legacy fit",
                "continues": child.continues.model_copy(update={"parent_uid": None}),
            }
        )
        legacy_token = grant.model_copy(update={"run": legacy.id, "run_uid": "legacy"}).sign(KEY)
        assert _post(origin, legacy_token, "run.json", legacy.model_dump_json().encode()) == 200
        _wait_projection(postgres, "legacy")
        assert "Continued from lab@0 at steps 1000" in _get(origin + "/runs/legacy")
        if parent_first:
            assert _post(origin, parent_token, "run.json", parent.model_dump_json().encode()) == 200
        assert _post(origin, token, "run.json", child.model_dump_json().encode()) == 200
        assert _post(origin, token, tail_key(0, writer), encode(rows.columns(writer, 0))) == 200
        _wait_projection(postgres, "fixture", *("parent",) if parent_first else ())
        run = origin + "/runs/fixture"
        first = _get(run)
        linked = 'Continued from <a href="/runs/parent">lab@0</a> at steps 1000'
        assert (linked if parent_first else "Continued from lab@0 at steps 1000") in first
        assert 'Continued from <a href="/runs/other">' not in first
        assert "<b>Mean pace</b> 0.1667 updates/s" in first
        assert "Ends about" not in first
        observation = AttemptObservation(
            producer_seq=1,
            phase="running",
            started_at=sampled,
            finished_at=None,
            outcome=None,
            cause=None,
            exit_code=None,
            clocks={"steps": 1500},
            tally=None,
            context=AttemptContext(
                machine="bench",
                hardware=None,
                max_attempts=1,
                until=Until(clock="steps", value=1800),
                source=None,
                config=None,
            ),
            console=None,
        )
        assert _post(origin, token, None, observation.model_dump_json().encode()) == 200
        before = _get(run + "?observe=1")
        if not parent_first:
            assert _post(origin, parent_token, "run.json", parent.model_dump_json().encode()) == 200
            _wait_projection(postgres, "parent")
        mark = (tmp_path / "sql.log").stat().st_size
        after = _get(run + "?observe=1")
        queries = (tmp_path / "sql.log").read_bytes()[mark:].decode()
        assert "run_files" not in queries and "run_charts" not in queries
        assert queries.count(": SELECT") == 3
        changed = _observation_version(before) != _observation_version(after)
        assert changed is not parent_first
        html = _get(run)
        assert linked in html
        assert {
            job.label for job in _training(_get(origin + "/experiments/lab/report")).training.jobs
        } == {"fit · 1 run", "other fit · 1 run", "legacy fit · 1 run"}
        assert "steps 1400 / 1800" in html
        assert "<b>Mean pace</b> 6.667 steps/s" in html
        assert "<b>Ends about</b> 2026-10-01 12:01 UTC" in html
        assert "<b>Latest metric</b> loss 1" in html
        with psycopg.connect(postgres) as db:
            db.execute(
                """UPDATE runs SET last_progress_at=now()-interval '11 minutes'
                   WHERE address=%s""",
                (child.id,),
            )
        stale = _get(run)
        assert '<span class="pill">stalled</span>' in stale and "Ends about" not in stale
        alias = parent.model_copy(update={"uid": "alias"})
        alias_token = grant.model_copy(update={"run": alias.id, "run_uid": "alias"}).sign(KEY)
        assert _post(origin, alias_token, "run.json", alias.model_dump_json().encode()) == 200
        assert linked in _get(run)
        assert "Continued from lab@0 at steps 1000" in _get(origin + "/runs/legacy")


def test_worker_publishes_live_curve(
    postgres: str, tmp_path: Path, command_python: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    address = "lab/coin@0"
    route = "/runs/missing?tab=charts"
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    view_home = tmp_path / "view-home"
    monkeypatch.setenv("ETUDE_HOME", str(view_home))
    view_home.mkdir()
    (view_home / "view").write_text("local view")
    # Observe reads in the actual hosted CLI process, including startup and refresh.
    probe = tmp_path / "probe"
    probe.mkdir()
    reads = probe / "reads"
    (probe / "sitecustomize.py").write_text(f"""
import sys
from pathlib import Path

def audit(event: str, args: tuple[object, ...]) -> None:
    if event in ("sqlite3.connect", "socket.connect", "subprocess.Popen"):
        with Path({str(reads)!r}).open("a") as log:
            log.write(event + "\\n")

with Path({str(reads)!r}).open("a") as log:
    log.write("view started\\n")
sys.addaudithook(audit)
""")
    barrier = tmp_path / "release"
    sealed = tmp_path / "sealed"
    finish = tmp_path / "finish"
    recipe = tmp_path / "trainer.py"
    recipe.write_text(f"""
import os
import time
from pathlib import Path
from etude.train.tracking import track

assert not any(k.startswith("ETUDE_SERVER_") for k in os.environ)
print("trainer ready", flush=True)
print("token=dummy-", end="", flush=True)
with track(clocks=["steps"]) as run:
    run.log({{"loss": 7.0}}, steps=1)
    while not Path({str(barrier)!r}).exists():
        time.sleep(0.05)
    print("credential", flush=True)
    run.log({{"loss": 3.0}}, steps=2)
    weights = Path(os.environ["ETUDE_OUTPUT_DIR"]) / "weights.bin"
    weights.write_bytes(b"canonical checkpoint")
    run.checkpoint(weights, steps=2)
Path({str(sealed)!r}).touch()
while not Path({str(finish)!r}).exists():
    time.sleep(0.05)
""")
    host = tmp_path / "host"
    host.mkdir()
    scheduler = local(host)
    job = Job(
        command=shlex.join([command_python, str(recipe)]),
        experiment="lab",
        config="batch=2",
        max_hours=0.05,
        max_usd=Decimal(1),
        max_attempts=3,
    )
    request = RunRequest(id="coin@0", job=job, seed=0)
    with pytest.raises(LauncherError, match="together"):
        scheduler.queue(request)
    assert not scheduler.runs()
    source = DirectoryStorage(host / "track")
    sql_log = tmp_path / "sql.log"
    with ExitStack() as live:
        origin = live.enter_context(_server(probe))
        port = urlsplit(origin).port
        assert port
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        assert _get(origin + "/healthz") == "ok"
        with pytest.raises(HTTPError) as retired:
            _get(origin + "/machines")
        with retired.value as response:
            assert response.code == 404
        assert 'href="/machines"' not in _get(origin + "/")
        with urlopen(origin + "/favicon.ico", timeout=5) as favicon:
            assert favicon.status == 204 and not favicon.read()
        with pytest.raises(HTTPError) as absent:
            _get(origin + route)
        with absent.value as response:
            assert response.code == 404
            waiting = response.read().decode()
            assert "No evidence received yet" in waiting and 'aria-label="Breadcrumb"' in waiting
        assert "waiting" in _get(origin + route + "&observe=1")
        assert scheduler.launch(request) == (address,)
        try:
            (attempt,) = scheduler.attempts(address)
            session = host / "sessions" / attempt.session
            handoff = session / ".server" / (attempt.id + ".json")
            target = ServerGrantTarget.model_validate_json(handoff.read_bytes())
            token = target.token
            assert stat.S_IMODE(handoff.stat().st_mode) == 0o600
            assert token not in (session / "packet.json").read_text()
            grant = ServerGrant.verify(token, {KEY.kid: KEY}.get, origin)
            route = f"/runs/{grant.run_uid}?tab=charts"
            assert (grant.run, grant.attempt, grant.attempt_number) == (
                address,
                attempt.id,
                1,
            )
            assert _post(origin, "invalid", "run.json", b"{}") == 401
            assert _post(origin, "invalid", None, b"{}") == 401
            assert _post(origin, token, None, b"{}", length=MAX_OBSERVATION_BYTES + 1) == 413
            assert _post(origin, token, None, b"{}") == 422
            expired = grant.model_copy(update={"exp": 0}).sign(KEY)
            assert _post(origin, expired, "run.json", b"{}") == 403
            assert _post(origin, token, "run.json", b"", length=MAX_FILE_BYTES + 1) == 413
            assert _post(origin, token, "out/weights", b"abc") == 422
            assert _post(origin, token, "run.json", b'{"id":"other"}') == 422
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if "waiting" not in _get(origin + route + "&observe=1"):
                    html = _get(origin + route)
                    overview = _get(origin + "/runs/" + grant.run_uid)
                    if (
                        'id="data"' in html
                        and "loss" in (page := _training(html)).training.metrics
                        and "trainer ready" in overview
                    ):
                        break
                time.sleep(0.1)
            else:
                pytest.fail("first sealed point and console did not reach the view")
            assert "running" in overview and "batch=2" in overview and "dummy-" not in overview
            assert page.training.series["steps"]["loss"][0].mean == [7.0]
            cards = _get(origin + "/")
            assert "/experiments/lab" in cards and '"loss"' in cards and 'class="run-dot"' in cards
            experiment = _get(origin + f"/experiments/lab?run={grant.run_uid}")
            assert "loss 7" in experiment and "trainer ready" in experiment
            assert _training(_get(origin + "/experiments/lab/report")).training.series["steps"][
                "loss"
            ][0].mean == [7.0]
            tail = next((source.root / address / "metrics").glob("*.tail"))
            tail_key, tail_body = (
                tail.relative_to(source.root / address).as_posix(),
                tail.read_bytes(),
            )
            with psycopg.connect(postgres, autocommit=True) as db:
                db.execute(
                    "UPDATE runs SET last_push_at=now()-interval '11 minutes' WHERE address=%s",
                    (address,),
                )
                cards = _get(origin + "/status")
                assert "1 no end recorded" in cards and "No open experiments" in cards
                assert "no end recorded" in _get(origin + route + "&observe=1")
            live.close()
            barrier.touch()
            deadline = time.monotonic() + 20
            while not sealed.exists() and time.monotonic() < deadline:
                time.sleep(0.1)
            assert sealed.exists(), (
                "checkpoint and compacted metrics must finish with receiver offline"
            )
            while (
                "Etude Server:" not in (session / "session.log").read_text()
                and time.monotonic() < deadline
            ):
                time.sleep(0.1)
            assert "Etude Server:" in (session / "session.log").read_text()
            assert live.enter_context(_server(probe, port)) == origin
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                if _training(_get(origin + route)).training.series["steps"]["loss"][0].mean == [
                    7.0,
                    3.0,
                ]:
                    break
                time.sleep(0.1)
            else:
                pytest.fail("publisher did not catch up while the worker remained live")
        finally:
            barrier.touch(exist_ok=True)
            finish.touch()
            (status,) = scheduler.wait(address, every=0.05, timeout=30)
        assert status.outcome == "succeeded"
        assert (
            scheduler.fetch(address, "weights.bin", tmp_path / "download").read_bytes()
            == b"canonical checkpoint"
        )
        overview = _get(origin + "/runs/" + grant.run_uid)
        assert '<span class="pill">finished</span>' in overview and "Final output" in overview
        assert (
            "steps-2.bin" in overview
            and "token=[redacted]" in overview
            and "dummy-" not in overview
        )
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT key FROM run_files WHERE writer IS NOT NULL").fetchall() == [
                (
                    next((source.root / address / "metrics").glob("*.blk"))
                    .relative_to(source.root / address)
                    .as_posix(),
                )
            ]
            before = db.execute("SELECT accepted_rev,last_push_at FROM runs").fetchall()
            assert _post(origin, token, tail_key, tail_body) == 200
            assert db.execute("SELECT accepted_rev,last_push_at FROM runs").fetchall() == before
            assert db.execute(
                "SELECT count(*) FROM run_files WHERE writer IS NOT NULL"
            ).fetchone() == (1,)
        with monkeypatch.context() as controller:
            controller.setenv("ETUDE_HOME", str(host))
            # The local pool's folder is the controller's own, so the ledger names it.
            assert main(["server", "publish", "--run", address]) == 0
            assert main(["server", "publish", str(source.root / address), "--run", address]) == 0
            assert main(["server", "publish", str(tmp_path), "--run", address]) == 1
    expected = run_chart_data(source, read(source, "lab", "coin@0"), DEFAULT_REPORT, "steps")
    canonical = Page.model_validate_json(expected.payload, extra="ignore").training
    assert canonical.series["steps"]["loss"][0].mean == [7.0, 3.0]
    with _server(probe, port) as origin:
        assert _training(_get(origin + route)).training == canonical
        mark = sql_log.stat().st_size
        started = time.monotonic()
        html = _get(origin + route)
        elapsed = time.monotonic() - started
        assert _training(html).training.model_dump() == canonical.model_dump()
        print(f"Charts: {len(html.encode())} bytes, 2 points, {elapsed:.3f} s")
        sql = sql_log.read_bytes()[mark:].decode()
        assert sql.count("LEFT JOIN run_charts") == 1
        assert "run_files" not in sql
        status_url = origin + "/experiments/lab/status?tab=curves"
        curves = _get(status_url).split('<div class="run-curves" data-generation="')[1]
        generation = curves.split('"', 1)[0]
        assert '<script type="application/json">' in curves
        mounted = _get(status_url + f"&curves={generation}")
        assert f'<div class="run-curves" data-generation="{generation}"></div>' in mounted
        mark = sql_log.stat().st_size
        assert "Last push" in _get(origin + route + "&observe=1")
        sql = sql_log.read_bytes()[mark:].decode()
        # One run observation and one open-experiment rail in the same snapshot.
        assert sql.count("FROM runs") == 2
        assert "run_charts" not in sql and "run_files" not in sql
        mark = sql_log.stat().st_size
        for page_path in (
            "/",
            "/reports",
            "/experiments/lab?tab=curves",
            "/experiments/lab/report",
            "/runs/" + grant.run_uid + "?tab=files",
        ):
            join = "&" if "?" in page_path else "?"
            assert 'id="experiment-rail"' in _get(origin + page_path + join + "observe=1")
        polls = sql_log.read_bytes()[mark:].decode()
        assert "run_charts" not in polls and "run_files" not in polls
        mark = sql_log.stat().st_size
        files = _get(origin + "/runs/" + grant.run_uid + "?tab=files")
        sql = sql_log.read_bytes()[mark:].decode()
        # The selected detail and rail share one Postgres snapshot time.
        assert sql.count(": SELECT") == 3 and sql.count("FROM run_files") == 1
        assert "run_charts" not in sql
        assert tail_key not in files and "run.json" in files and "canonical storage" in files
        with psycopg.connect(postgres) as db:
            old = db.execute("SELECT observation FROM attempts WHERE number=1").fetchone()
            assert old
            prior = old[0]
            prior_body = json.dumps(prior).encode()
            assert _post(origin, token, None, prior_body) == 200
            assert (
                _post(origin, token, None, json.dumps({**prior, "producer_seq": 1}).encode()) == 409
            )
            regressed = {**prior, "producer_seq": prior["producer_seq"] + 1, "console": None}
            assert _post(origin, token, None, json.dumps(regressed).encode()) == 409
            assert db.execute("SELECT observation FROM attempts WHERE number=1").fetchone() == old
        # A resumed job can publish a complete console without importing tracking.
        declaration = source.root / address / "run.json"
        original_record = declaration.read_bytes()
        replacement = request.model_copy(
            update={
                "id": address,
                "resume": True,
                "job": job.model_copy(
                    update={"command": "echo replacement-console", "until": Until.parse("steps=3")}
                ),
            }
        )
        assert scheduler.launch(replacement) == (address,)
        assert scheduler.wait(address, every=0.05, timeout=30)[0].outcome == "succeeded"
        assert not (declaration.parent / "outcome.json").exists()
        assert _post(origin, token, None, prior_body) == 409
        assert _post(origin, token, "run.json", original_record) == 409
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT body FROM run_files WHERE key='run.json'").fetchone() == (
                declaration.read_bytes(),
            )
        overview = _get(origin + "/runs/" + grant.run_uid)
        assert "replacement-console" in overview and "Attempt 2" in overview
        assert "trainer ready" not in overview
    assert reads.read_text().splitlines() == ["view started"] * 3
    assert (view_home / "view").read_text() == "local view"
    assert not list(view_home.rglob("*.sqlite"))


@pytest.mark.parametrize("queued", [True, False], ids=["bootstrap", "kept-inbox"])
def test_bucket_delivery_finishes_with_view_offline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, queued: bool
) -> None:
    account = cloud(tmp_path)
    with socket.socket() as offline:
        offline.bind(("127.0.0.1", 0))
        origin = f"http://127.0.0.1:{offline.getsockname()[1]}"
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        job = Job(
            command='echo canonical > "$ETUDE_OUTPUT_DIR/artifact"; echo done',
            max_hours=0.01,
            max_usd=Decimal(1),
        )
        submit = account.scheduler.queue if queued else account.scheduler.launch
        (run,) = submit(job, rent="l4")
        (status,) = account.scheduler.wait(run, every=0.05, timeout=30)
        assert status.outcome == "succeeded" and status.rental_ended
        (attempt,) = account.scheduler.attempts(run)
        session = account.provider.root / attempt.session
        private = session / ".server" / f"{attempt.id}.json"
        assert stat.S_IMODE(private.stat().st_mode) == 0o600
        grant = ServerGrantTarget.model_validate_json(private.read_bytes())
        assert ServerGrant.verify(grant.token, {KEY.kid: KEY}.get, origin).run == run
        packet = Packet.model_validate_json((session / "packet.json").read_bytes())
        assert bool(packet.work) == queued
        assert all(
            grant.token not in path.read_text()
            for path in [session / "packet.json", *(session / "work").glob("*.json")]
        )
        assert (
            account.scheduler.fetch(run, "artifact", tmp_path / "download").read_text()
            == "canonical\n"
        )
        assert not account.provider.pods


@pytest.mark.parametrize("superseded", [False, True])
def test_scheduler_publishes_a_preempted_attempt_in_one_pass(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, superseded: bool
) -> None:
    b = bench(tmp_path)
    b.scheduler.add_ondemand(
        OnDemand(
            name="spot",
            template=L4.model_copy(update={"spot": True}),
            max_machines=1,
        )
    )
    with closing(b.store), _live_server(postgres, None) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        job = Job(
            experiment="preempted", command="python train.py", max_hours=1, max_usd=Decimal(2)
        )
        (run,) = b.scheduler.queue(RunRequest(job=job, seed=0), rent="spot")
        b.scheduler.tick()
        b.run(1)
        (attempt,) = b.scheduler.attempts(run)
        uid = b.scheduler.record(run).uid
        assert uid is not None and attempt.started_at is not None
        grant = _claims(KEY, origin, run=run, run_uid=uid, attempt=attempt.id, repair=True)
        live = AttemptObservation(
            producer_seq=1,
            phase="running",
            started_at=attempt.started_at,
            finished_at=None,
            outcome=None,
            cause=None,
            exit_code=None,
            clocks={"steps": 3, "updates": 2},
            tally=None,
            context=AttemptContext(
                machine=attempt.machine,
                hardware=None,
                max_attempts=None,
                until=None,
                source=None,
                config=None,
            ),
            console=None,
        )
        page = f"{origin}/runs/{uid}"
        assert _post(origin, grant.sign(KEY), None, live.model_dump_json().encode()) == 200
        replay = live.model_copy(update={"clocks": {"updates": 2, "steps": 3}})
        assert _post(origin, grant.sign(KEY), None, replay.model_dump_json().encode()) == 200
        assert '<span class="pill">running</span>' in _get(page)
        if superseded:
            newer = grant.model_copy(update={"attempt": "newer", "attempt_number": 2})
            assert _post(origin, newer.sign(KEY), None, live.model_dump_json().encode()) == 200

        b.service.kill(attempt.session)
        b.run(1)
        ended, *_ = b.scheduler.attempts(run)
        assert (ended.outcome, ended.cause) == ("lost", "spot_machine_lost")
        state = "running" if superseded else "lost"
        assert f'<span class="pill">{state}</span>' in _get(page)
        assert all(
            "could not publish attempt exit" not in d.message
            for d in b.scheduler.diagnostics(run=run)
        )
        b.scheduler.tick()
        log = (tmp_path / "sql.log").read_text()
        assert log.count("UPDATE attempts SET controller_exit=") == (0 if superseded else 1)
        assert "SELECT body FROM run_files WHERE run_uid=" not in log


def test_controller_can_publish_after_worker_and_courier_exit_offline(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    c = cloud(tmp_path)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    with socket.socket() as offline:
        offline.bind(("127.0.0.1", 0))
        origin = f"http://127.0.0.1:{offline.getsockname()[1]}"
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        job = Job(
            experiment="capacity",
            command=shlex.join([sys.executable, "train.py"]),
            repo=str(tracked_repository(tmp_path)),
            until=Until.parse("steps=3"),
            max_hours=0.05,
            max_usd=Decimal(1),
        )
        (run,) = c.scheduler.launch(RunRequest(job=job, seed=7), rent="l4")
        assert released(c.scheduler, run).outcome == "succeeded"
        assert c.provider.pods == {}
        failures = [
            d
            for d in c.scheduler.diagnostics(run=run)
            if "could not publish attempt exit" in d.message
        ]
        assert len(failures) == 1 and failures[0].operation == "Etude Server"
    (attempt,) = c.scheduler.attempts(run)
    uid = c.scheduler.record(run).uid
    assert uid is not None
    c.store.close()
    worker_root = c.provider.root / attempt.session
    old_target = ServerGrantTarget.model_validate_json(
        (worker_root / ".server" / f"{attempt.id}.json").read_bytes()
    )
    old = ServerGrant.verify(old_target.token, {KEY.kid: KEY}.get, origin)
    shutil.rmtree(worker_root)
    assert not worker_root.exists()
    prefix = f"etude/t/{run}/"
    receipt_key = f"attempts/{attempt.id}.json"
    receipt = AttemptRecord.model_validate_json(c.storage.objects[prefix + receipt_key])
    assert receipt.exited is not None and receipt.delivered
    uri = f"s3://journals/{prefix.rstrip('/')}"
    with mock_aws(), _live_server(postgres, None) as origin, psycopg.connect(postgres) as db:
        raw = boto3.client("s3", region_name="us-west-2")
        raw.create_bucket(
            Bucket="journals", CreateBucketConfiguration={"LocationConstraint": "us-west-2"}
        )
        counted = CountedClient(raw)
        source = S3Storage("journals", prefix, client=counted, cache=Cache(tmp_path / "cache"))

        def stored_root(root: str, *, region: str | None = None) -> Storage:
            if root != uri or region != "us-west-2":
                raise FileNotFoundError(root)
            return source

        monkeypatch.setattr("etude.recovery.storage_from_uri", stored_root)
        for key, data in c.storage.objects.items():
            if key.startswith(prefix):
                source.put(key.removeprefix(prefix), data)
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        command = ["server", "publish", "--run", run, "--timeout", "10"]

        original = RunRecord.model_validate_json(c.storage.objects[prefix + "run.json"])
        source.put(
            "run.json",
            original.model_copy(update={"uid": "another-run"}).model_dump_json().encode(),
        )
        assert main(command) == 1
        assert counted.list_pages == 0
        assert db.execute("SELECT uid FROM runs").fetchall() == []
        source.put("run.json", original.model_dump_json().encode())

        worker = old.model_copy(update={"origin": origin})
        expired = worker.model_copy(update={"exp": int(time.time()) - 1})
        assert (
            _post(origin, expired.sign(KEY), "run.json", original.model_dump_json().encode()) == 403
        )
        incomplete = receipt.model_copy(update={"delivered": False, "log_ends": None})
        source.put(receipt_key, incomplete.model_dump_json().encode())
        outcome = RunOutcome.model_validate_json(c.storage.objects[prefix + "outcome.json"])
        stale = outcome.model_copy(update={"writer": "0123456789ab"})
        source.put("outcome.json", stale.model_dump_json().encode())
        # The courier's exit receipt is visible before the controller settles the allocation.
        with closing(sqlite3.connect(launcher_file(tmp_path))) as launcher, launcher:
            launcher.execute(
                "UPDATE attempts SET finished_at=NULL,outcome=NULL,exit_code=NULL WHERE id=?",
                (attempt.id,),
            )
        source.delete("run.json")
        assert main(command) == 1
        assert counted.list_pages == 0
        assert db.execute("SELECT uid FROM runs").fetchall() == []
        source.put("run.json", original.model_dump_json().encode())
        assert main(command) == 0
        assert counted.list_pages == 1
        assert db.execute(
            "SELECT number,attempt_id,producer_seq,controller_exit->>'outcome' FROM attempts"
        ).fetchall() == [(1, attempt.id, 0, None)]
        assert db.execute("SELECT 1 FROM run_files WHERE key='outcome.json'").fetchone() is None
        _wait_projection(postgres, uid)
        assert _training(_get(f"{origin}/runs/{uid}?tab=charts")).training.series["steps"]["loss"]

        assert attempt.finished_at is not None
        lost_at = attempt.finished_at + timedelta(seconds=1)
        with closing(sqlite3.connect(launcher_file(tmp_path))) as launcher, launcher:
            launcher.execute(
                """UPDATE attempts SET started_at=NULL,finished_at=?,outcome='lost',
                   cause='machine_lost',clocks='{"steps":2}' WHERE id=?""",
                (lost_at.isoformat(), attempt.id),
            )
        source.put(receipt_key, receipt.model_dump_json().encode())
        source.put("outcome.json", outcome.model_dump_json().encode())
        assert main(command) == 0
        assert db.execute("SELECT 1 FROM run_files WHERE key='outcome.json'").fetchone() == (1,)
        assert db.execute("SELECT state FROM runs").fetchone() == ("lost",)
        console = _get(f"{origin}/runs/{uid}?tab=console")
        assert "Final output" in console and "seed 7 from 0 to 3" in console
        result = "SELECT controller_exit,producer_seq FROM attempts"
        facts = db.execute(result).fetchone()
        assert facts is not None
        exit_record = AttemptExit.model_validate(facts[0])
        assert exit_record.outcome == "lost" and exit_record.finished_at == lost_at
        assert exit_record.cause == "machine_lost" and exit_record.exit_code is None
        assert exit_record.clocks == {"steps": 2}
        assert exit_record.started_at == receipt.started_at and exit_record.started_at is not None
        assert facts[1] == 0
        requests = counted.requests
        capsys.readouterr()
        assert main([*command[:2], "s3://other-bucket/other-run", *command[2:]]) == 1
        assert uri in capsys.readouterr().err
        assert (counted.list_pages, counted.requests) == (2, requests)
        assert db.execute(result).fetchone() == facts
        assert main([*command[:2], uri + "/", *command[2:]]) == 0
        assert db.execute(result).fetchone() == facts
        assert counted.list_pages == 3
        assert not any("/checkpoints/" in key and key.endswith(".pt") for key in counted.read)
        exit_body = exit_record.model_dump_json().encode()
        assert (
            _post(
                origin,
                worker.sign(KEY),
                None,
                exit_body,
                route="/api/attempts/exit",
            )
            == 403
        )
        repair = worker.model_copy(update={"repair": True})
        unnumbered = repair.model_copy(update={"attempt_number": None})
        assert (
            _post(origin, unnumbered.sign(KEY), None, exit_body, route="/api/attempts/exit") == 403
        )
        assert (
            _post(origin, repair.sign(KEY), None, exit_body + b" ", route="/api/attempts/exit")
            == 200
        )

        live = AttemptObservation(
            producer_seq=1,
            phase="running",
            started_at=datetime.now(UTC),
            finished_at=None,
            outcome=None,
            cause=None,
            exit_code=None,
            clocks={},
            tally=None,
            context=old_target.context,
            console=None,
        )
        assert _post(origin, worker.sign(KEY), None, live.model_dump_json().encode()) == 409
        replaced = worker.model_copy(update={"attempt": "replacement", "attempt_number": 2})
        assert _post(origin, replaced.sign(KEY), None, live.model_dump_json().encode()) == 200
        assert main(command) == 1
        assert db.execute("SELECT latest_attempt_number,state FROM runs").fetchone() == (
            2,
            "running",
        )
        assert db.execute(
            "SELECT number,controller_exit IS NOT NULL FROM attempts ORDER BY number"
        ).fetchall() == [(1, True), (2, False)]

        # Even on an empty receiver, a job that never declared tracking can show its ledger exit.
        db.execute("DELETE FROM runs WHERE uid=%s", (uid,))
        db.commit()
        source.delete("run.json")
        listings, requests = counted.list_pages, counted.requests
        assert main(command) == 0
        assert (counted.list_pages, counted.requests) == (listings, requests + 1)
        assert db.execute("SELECT key FROM run_files").fetchall() == []
        assert db.execute(
            "SELECT number,producer_seq,controller_exit->>'outcome' FROM attempts"
        ).fetchall() == [(1, 0, "lost")]

        db.execute("DELETE FROM runs WHERE uid=%s", (uid,))
        db.commit()
        # A numbered controller exit can be first evidence even with a signed bucket root.
        assert _post(origin, repair.sign(KEY), None, exit_body, route="/api/attempts/exit") == 200
        assert db.execute("SELECT storage_root,state FROM runs").fetchone() == (uri, "lost")
        assert db.execute("SELECT key FROM run_files").fetchall() == []
        assert (
            _post(origin, repair.sign(KEY), "outcome.json", outcome.model_dump_json().encode())
            == 200
        )
        assert db.execute("SELECT key FROM run_files").fetchall() == [("outcome.json",)]
        unnumbered = unnumbered.model_copy(update={"attempt": "unallocated"})
        assert (
            _post(origin, unnumbered.sign(KEY), "run.json", original.model_dump_json().encode())
            == 409
        )
        assert db.execute("SELECT attempt_id FROM attempts").fetchall() == [(attempt.id,)]


def test_final_publication_records_the_exit_before_a_file_backlog(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "track" / "priority"
    with open_run(
        experiment="priority",
        run="priority",
        kind="training",
        clocks=["steps"],
        directory=root.parent,
    ) as writer:
        writer.log({"loss": 3}, steps=1)
    uid = _run_uid(root)
    receiver = _ServerHandler.do_POST

    def reject_backlog(handler: _ServerHandler) -> None:
        if handler.headers.get("X-Etude-Key", "").startswith("metrics/"):
            return handler._reply(503)
        receiver(handler)

    monkeypatch.setattr(_ServerHandler, "do_POST", reject_backlog)
    with _live_server(postgres, None) as origin, psycopg.connect(postgres) as db:
        target = ServerSigner(origin, KEY).issue(
            run="priority",
            run_uid=uid,
            attempt="a",
            expires=int(time.time()) + 60,
            context=AttemptContext(
                machine="local",
                hardware=None,
                max_attempts=None,
                until=None,
                source=None,
                config=None,
            ),
            storage_root=root.as_uri(),
        )
        now = datetime.now(UTC)
        worker = publisher.AttemptPublisher(
            root,
            lambda: target,
            lambda: publisher.AttemptState(
                now, RunProgress(), finished_at=now, outcome="succeeded", exit_code=0
            ),
        )
        worker._publish(final=True)
        assert db.execute("SELECT state FROM runs").fetchone() == ("finished",)
        assert db.execute("SELECT finished FROM attempts").fetchone() == (True,)
        assert db.execute("SELECT key FROM run_files ORDER BY key").fetchall() == [
            ("outcome.json",),
            ("run.json",),
        ]


def test_ssh_worker_receives_private_grant_for_packet_and_kept_work(
    postgres: str, tmp_path: Path
) -> None:
    session = tmp_path / "sessions" / "bench"
    session.mkdir(parents=True)
    with _live_server(postgres, None) as origin:
        for attempt in ("initial", "kept"):
            run = f"lab/{attempt}@0"
            work = _work(run, attempt, "true")
            grant = ServerGrant(
                kid=KEY.kid,
                origin=origin,
                run=run,
                run_uid=attempt,
                attempt_number=1,
                attempt=attempt,
                exp=int(time.time()) + 60,
            )
            target = ServerGrantTarget(
                origin=origin,
                token=grant.sign(KEY),
                context=AttemptContext(
                    machine="bench",
                    hardware=None,
                    max_attempts=1,
                    until=None,
                    source=None,
                    config=None,
                ),
            )
            if attempt == "initial":
                packet = Packet(session=session.name, deadline=None, work=(work,), kept=True)
                start = StartRequest(
                    session=session.name, packet=packet, server_grants={attempt: target}
                )
                received = StartRequest.model_validate_json(start.model_dump_json())
                received.packet.place(session, received.server_grants)
            else:
                add = AddRequest(session=session.name, work=work, server_grant=target)
                assert handle_add(session, add.model_dump(mode="json")) == {}
            private = session / ".server" / f"{attempt}.json"
            assert stat.S_IMODE(private.stat().st_mode) == 0o600
            for path in [session / "packet.json", *(session / "work").glob("*.json")]:
                assert target.token not in path.read_text()
            root = tmp_path / "track" / run
            root.mkdir(parents=True)
            record = RunRecord(id=run, experiment="lab", kind="training")
            (root / "run.json").write_text(record.model_dump_json())
            with publish_attempt(session, attempt, run, threading.Event(), None):
                pass
            assert "setting up" in _get(origin + "/runs/" + attempt)
            assert "run.json" in _get(origin + "/runs/" + attempt + "?tab=files")


def test_group_results_and_edited_report_survive_restart(
    postgres: str, tmp_path: Path, command_python: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    probe = tmp_path / "offline"
    probe.mkdir()
    (probe / "sitecustomize.py").write_text("""
import sys

def offline(event: str, args: tuple[object, ...]) -> None:
    if event in ("sqlite3.connect","socket.connect"):
        raise RuntimeError("hosted reports must use Postgres evidence")

sys.addaudithook(offline)
""")
    file = tmp_path / "grouped.py"
    declaration = """from etude.report import Report, Score, Series

def report() -> Report:
    return Report(score=Score(table="scores",value="score"),baseline="first",
                  ml=(Series(title="Progress",keys=("first",)),))
"""
    file.write_text(declaration)
    recipe = tmp_path / "evaluate.py"
    recipe.write_text("""from etude.jobs import hold_group
from tests.test_eval_groups import group, job

if __name__ == "__main__":
    hold_group(group(job("duel")))
""")
    host = tmp_path / "host"
    host.mkdir()
    scheduler = local(host)
    job = Job(
        command=shlex.join([command_python, str(recipe)]),
        experiment="grouped",
        max_hours=0.05,
        max_usd=Decimal(1),
    )
    request = RunRequest(id="games@0", job=job, seed=0)
    report = "/experiments/grouped/report"
    with _server(probe, file=file) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        (address,) = scheduler.launch(request)
        (status,) = scheduler.wait(address, every=0.05, timeout=45)
        assert status.outcome == "succeeded"
        (attempt,) = scheduler.attempts(address)
        private = host / "sessions" / attempt.session / ".server" / (attempt.id + ".json")
        target = ServerGrantTarget.model_validate_json(private.read_bytes())
        token = target.token
        grant = ServerGrant.verify(token, {KEY.kid: KEY}.get, origin)
        assert address in _get(origin + "/experiments/grouped")
        for suffix in ("", "?tab=charts"):
            evaluation = _get(origin + "/runs/" + grant.run_uid + suffix)
            assert f"<h1>Evaluation · {address}</h1>" in evaluation
            assert 'href="/experiments/grouped#report"' in evaluation
            assert 'href="?tab=files"' in evaluation and "<h2>Console</h2>" in evaluation
            assert (
                '<nav class="tabs" aria-label="Run tabs"' not in evaluation
                and 'href="?tab=charts"' not in evaluation
            )
        file.write_text("raise ValueError('report <unavailable>')\n")
        for embedded in (False, True):
            with pytest.raises(HTTPError) as failed_build:
                _get(origin + report + ("?embed=1" if embedded else ""))
            with failed_build.value as response:
                assert response.code == 500 and response.headers.get_content_type() == "text/html"
                page_error = response.read().decode()
                assert (
                    "Retry report</button>" in page_error
                    and "report &lt;unavailable&gt;" in page_error
                )
                assert ('aria-label="Breadcrumb"' in page_error) == (not embedded)
        file.write_text(declaration)
        page = _training(_get(origin + report))
        assert page.report.baseline == "first" and any(cell.value == 7 for cell in page.cells)
        assert "Eval only" in _get(origin + "/reports")
        root = host / "track" / address
        assert target.storage_root == grant.storage_root == root.as_uri()
        index = next(root.rglob("block.json"))
        table = next(index.parent.glob("*.parquet"))
        key = table.relative_to(root).as_posix()
        # A different seal time names a second block. Its staged table is hidden until the index commits.
        name = index.parent.name
        written, writer = name.split(".")
        later = f"{int(written) + 1:020d}.{writer}"
        later_key = key.replace(name, later)
        index_key = index.relative_to(root).as_posix().replace(name, later)
        index_data = {**json.loads(index.read_bytes()), "written_ns": int(written) + 1}
        body = json.dumps(index_data).encode()
        # Blocks and their objects arrive only together, on their own route.
        assert _post(origin, token, index_key, body) == 422
        assert _post(origin, token, later_key, table.read_bytes()) == 422
        objects = {
            path.relative_to(root).as_posix().replace(name, later): path.read_bytes()
            for path in index.parent.iterdir()
            if path != index
        }
        no_root = grant.model_copy(update={"storage_root": None}).sign(KEY)
        assert _post_block(origin, no_root, index_key, body, objects) == (
            422,
            "server_objects_need_storage",
        )
        remote = grant.model_copy(update={"origin": "https://example.invalid"}).sign(KEY)
        assert _post_block(origin, remote, index_key, body, objects) == (
            403,
            "server_grant_refused",
        )
        assert _post_block(origin, token, index_key, body, {}) == (
            422,
            "server_block_objects_mismatch",
        )
        incomplete = {**index_data, "tables": [*index_data["tables"], "missing"]}
        assert _post_block(origin, token, index_key, json.dumps(incomplete).encode(), objects) == (
            422,
            "server_block_objects_mismatch",
        )
        files_url = origin + "/runs/" + grant.run_uid + "?tab=files"
        assert _post_block(origin, token, index_key, body, objects) == (
            409,
            "server_block_objects_undelivered",
        )
        assert later_key not in _get(files_url)
        for object_key, data in objects.items():
            (root / object_key).parent.mkdir(exist_ok=True)
            (root / object_key).write_bytes(data)
        assert _post_block(origin, token, index_key, body, objects) == (200, "")
        assert later_key in _get(files_url)
        with psycopg.connect(postgres) as db:
            assert (
                db.execute("SELECT key FROM run_files WHERE key ~ '\\.(parquet|zip)$'").fetchall()
                == []
            )
        train = tmp_path / "training.py"
        train.write_text("""from etude.train.tracking import track

with track(clocks=["steps"]) as run:
    run.log({"first": 3, "second": 4}, steps=1)
    run.log_table("examples", [{"sample": 2}], steps=1)
""")
        training_job = job.model_copy(update={"command": shlex.join([command_python, str(train)])})
        (trained,) = scheduler.launch(RunRequest(id="train@0", job=training_job, seed=0))
        assert scheduler.wait(trained, every=0.05, timeout=30)[0].outcome == "succeeded"
        (sibling,) = scheduler.launch(RunRequest(id="train@1", job=training_job, seed=1))
        assert scheduler.wait(sibling, every=0.05, timeout=30)[0].outcome == "succeeded"
        table_url = origin + "/experiments/grouped/status"
        assert "first 3" in _get(table_url)
        artifacts = list((host / "track" / trained / "artifacts").glob("*.json"))
        assert len(artifacts) == 1 and artifacts[0].name in _get(
            origin + "/runs/" + _run_uid(host / "track" / trained) + "?tab=files"
        )
        assert _training(_get(origin + report)).report.baseline == "first"
        file.write_text(declaration.replace("first", "second"))
        assert _training(_get(origin + report)).report.baseline == "first"
        refresh = Request(origin + report, data=b"", headers={"Origin": origin})
        with urlopen(refresh, timeout=10) as response:
            assert _training(response.read().decode()).report.baseline == "second"
        table_page = _get(table_url)
        assert table_page.count("second 4") == 2 and "first 3" not in table_page
        cards = _get(origin + "/status")
        assert len(_card_charts(cards)["grouped"]) == 2
        file.write_text("raise ValueError('invalid declaration')\n")
        with pytest.raises(HTTPError) as failed:
            urlopen(refresh, timeout=10)
        assert "invalid declaration" in failed.value.read().decode()
        failed.value.close()
    with _server(probe, file=file) as origin:
        restored = _training(_get(origin + report))
        assert restored.report.baseline == "second" and any(
            cell.value == 7 for cell in restored.cells
        )


def test_an_evaluation_without_shared_storage_says_its_tables_stay_on_the_machine(
    postgres: str, tmp_path: Path
) -> None:
    address = "lab/games@0"
    record = RunRecord(id=address, experiment="lab", kind="evaluation")
    notice = "No shared storage is configured for this attempt"
    with _live_server(postgres, None) as origin:

        def attempt(number: int, storage_root: str | None) -> None:
            token = ServerGrant(
                kid=KEY.kid,
                origin=origin,
                run=address,
                run_uid="fixture",
                attempt_number=number,
                attempt=f"a{number}",
                exp=int(time.time()) + 60,
                storage_root=storage_root,
            ).sign(KEY)
            assert _post(origin, token, "run.json", record.model_dump_json().encode()) == 200

        def pages() -> list[str]:
            status = f"{origin}/experiments/lab?run=fixture&tab="
            return [
                _get(origin + "/runs/fixture"),
                _get(f"{origin}/runs/fixture?tab=files"),
                _get(status + "console"),
                _get(status + "curves"),
            ]

        attempt(1, None)
        assert all(notice in page for page in pages())
        assert "experiment report" not in pages()[0]

        attempt(2, (tmp_path.resolve() / address).as_uri())
        assert not any(notice in page for page in pages())
        assert "experiment report" in pages()[0]
        with psycopg.connect(postgres) as db:
            row = db.execute("SELECT storage_root FROM runs WHERE address=%s", (address,))
            assert row.fetchone() == ((tmp_path.resolve() / address).as_uri(),)

        attempt(3, None)
        assert all(notice in page for page in pages())
        assert "experiment report" not in pages()[0]


def test_rooted_evaluation_declaration_restores_the_report_link_after_an_exit_post(
    postgres: str, tmp_path: Path
) -> None:
    root = (tmp_path / "coin").as_uri()
    exit_record = AttemptExit(
        started_at=None,
        finished_at=datetime.now(UTC),
        outcome="lost",
        cause=None,
        exit_code=None,
        clocks={},
        tally=None,
        context=AttemptContext(
            machine="spot", hardware=None, max_attempts=None, until=None, source=None, config=None
        ),
        console=None,
    )
    with _live_server(postgres, None) as origin, psycopg.connect(postgres) as db:
        controller = _claims(KEY, origin, repair=True)
        assert (
            _post(
                origin,
                controller.sign(KEY),
                None,
                exit_record.model_dump_json().encode(),
                route="/api/attempts/exit",
            )
            == 200
        )
        result = "SELECT storage_root,state FROM runs WHERE uid='fixture'"
        assert db.execute(result).fetchone() == (None, "lost")

        worker = _claims(KEY, origin, storage_root=root)
        record = RunRecord(id=worker.run, experiment="lab", kind="evaluation")
        assert _post(origin, worker.sign(KEY), "run.json", record.model_dump_json().encode()) == 200
        page = _get(origin + "/runs/fixture")
        assert "No shared storage is configured" not in page
        assert '<a href="/experiments/lab#report">experiment report</a>' in page
        assert db.execute(result).fetchone() == (root, "lost")
        other = _claims(KEY, origin, storage_root=(tmp_path / "other").as_uri())
        environment = Environment(name="lab", files="0" * 64)
        assert (
            _post(
                origin, other.sign(KEY), "environment.json", environment.model_dump_json().encode()
            )
            == 200
        )
        assert db.execute(result).fetchone() == (root, "lost")


def test_a_new_experiment_file_opens_at_its_url_without_visiting_reports(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "experiments"
    folder.mkdir()
    declaration = (
        "from etude.report import Report\n\ndef report() -> Report:\n    return Report()\n"
    )
    (folder / "exp1.py").write_text(declaration)
    walks = 0

    def counted(directory: Path, *, known: Collection[Path] = ()) -> list[Path]:
        nonlocal walks
        walks += 1
        return experiment_files(directory, known=known)

    monkeypatch.setattr(postgres_store, "experiment_files", counted)
    with _live_server(postgres, folder) as origin:
        assert "exp1" in _get(f"{origin}/experiments/exp1")
        (folder / "exp2.py").write_text(declaration)
        started = walks
        for _ in range(3):
            with pytest.raises(HTTPError) as missing:
                urlopen(f"{origin}/experiments/exp2?observe=1", timeout=5)
            missing.value.close()
        assert walks == started
        assert "exp2" in _get(f"{origin}/experiments/exp2")
        assert walks == started + 1


@pytest.mark.parametrize(
    ("command", "bucket_only"),
    [("train", False), ("run", False), ("eval", False), pytest.param("run", True, id="rooted-key")],
)
def test_local_cli_publishes_to_postgres(
    command: str,
    bucket_only: bool,
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    experiment = f"server_local_{command}"
    source = tmp_path / "track"
    source.mkdir()
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("ETUDE_TRACK_DIR", str(source))
    secret = _create_issuer_key("alice", "s3://runs/alice") if bucket_only else KEY
    recipe = tmp_path / f"{experiment}.py"
    recipe.write_text(
        """
import os

from pydantic import BaseModel

from etude import EvalJob, ExperimentState, track
from etude.eval.match import environment
from etude.eval.records import Code, Match, RoundRobin
from etude.eval.result import Tables

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    assert not any(name.startswith("ETUDE_SERVER_") for name in os.environ)
    with track(config=config, clocks=["steps"], strict=True) as run:
        run.log({"loss": 2.0}, steps=1)

def play(match: Match) -> Tables:
    assert not any(name.startswith("ETUDE_SERVER_") for name in os.environ)
    return {"scores": [{"seat": 0, "score": 7}]}

def eval_jobs(state: ExperimentState) -> EvalJob:
    return EvalJob(
        tournament=RoundRobin(name="comparison", environment=environment("local"), config={}, games=1),
        enter=(Code(name="left"), Code(name="right")),
        play=play,
        workers=1,
        repo=None,
    )
"""
    )
    with _live_server(postgres, recipe) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", secret.text())
        args = [command, str(recipe), "--source", str(source)]
        if command == "train":
            args.append("--json")
        assert main(args) == 0
        capture = capsys.readouterr()
        if command == "train":
            assert json.loads(capture.out)["outcome"] == "finished"

        with psycopg.connect(postgres) as db:
            runs = db.execute(
                """SELECT address,kind,state,latest_attempt_number,observation,uid
                   FROM runs JOIN attempts ON attempts.run_uid=runs.uid WHERE experiment=%s ORDER BY address""",
                (experiment,),
            ).fetchall()
            assert [row[1] or "training" for row in runs] == {
                "train": ["training"],
                "run": ["training", "evaluation"],
                "eval": ["evaluation"],
            }[command]
            for address, kind, state, number, body, uid in runs:
                assert (state, number) == ("finished", 1)
                assert (
                    uid
                    and RunRecord.model_validate_json(
                        (source / address / "run.json").read_bytes()
                    ).uid
                    == uid
                )
                observation = AttemptObservation.model_validate(body)
                assert observation.outcome == "succeeded"
                assert observation.console is None
                assert secret.text() not in json.dumps(body)
                link = f"{origin}/runs/{uid}"
                assert (
                    f"server: {link}"
                    in (capture.err if command == "train" else capture.out).splitlines()
                )
                if kind != "evaluation":
                    assert observation.clocks["steps"] == 1
                    _wait_projection(postgres, uid)
                    chart = _get(f"{link}?tab=charts")
                    assert _training(chart).training.series["steps"]["loss"][0].mean == [2.0]
                else:
                    assert (
                        observation.tally and observation.tally.done == observation.tally.total == 1
                    )
                    received = db.execute(
                        "SELECT storage_root,key FROM run_objects WHERE run_uid=%s",
                        (uid,),
                    ).fetchone()
                    if bucket_only:
                        assert received is None
                        assert "HTTP 403, server_storage_root_refused" in capture.err
                        page = _get(link)
                        assert "server_storage_root_refused" in page
                        assert "The worker will send it again" not in page
                        files = _get(f"{link}?tab=files")
                        assert "environment.json" in files and "outcome.json" in files
                        continue
                    assert received is not None
                    root, key = received
                    assert root == (source.resolve() / address).as_uri()
                    assert (source / address / key).is_file()
                    files = _get(f"{link}?tab=files")
                    assert key in files and "outcome.json" in files
                    if command == "eval":
                        db.execute("DELETE FROM runs WHERE uid=%s", (uid,))
                        db.commit()
                        assert main(["server", "publish", str(source / address)]) == 0
                        _wait_projection(postgres, uid)
                        assert db.execute(
                            """SELECT state,number,producer_seq FROM runs
                               JOIN attempts ON attempts.run_uid=runs.uid WHERE uid=%s""",
                            (uid,),
                        ).fetchone() == ("finished", 1, 0)
                        assert key in _get(f"{link}?tab=files")


def test_independent_local_and_launched_runs_share_an_address(
    postgres: str,
    tmp_path: Path,
    command_python: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    address = "shared_tutorial"
    recipe = tmp_path / f"{address}.py"
    recipe.write_text("""
import os
from pydantic import BaseModel
from etude import track

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    step = int(os.environ.get('ETUDE_UNTIL_VALUE', '1'))
    with track(clocks=['steps'], config=config) as run:
        run.log({'loss': step}, steps=step)
""")
    other = tmp_path / "checkout"
    other.mkdir()
    clone = other / recipe.name
    clone.write_bytes(recipe.read_bytes())

    def train_at(home: Path, file: Path, *options: str) -> RunRecord:
        monkeypatch.setenv("ETUDE_HOME", str(home))
        assert main(["train", str(file), *options]) == 0
        return RunRecord.model_validate_json((home / "track" / address / "run.json").read_bytes())

    with _live_server(postgres, None) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        first_home = tmp_path / "first"
        first = train_at(first_home, recipe)
        assert first.uid
        link = _printed_link(capsys.readouterr().out)
        assert link == f"{origin}/runs/{first.uid}"
        resumed = train_at(first_home, recipe, "--resume", "--until", "steps=2")
        assert resumed.uid == first.uid
        assert _printed_link(capsys.readouterr().out) == link

        second_home = tmp_path / "second"
        second = train_at(second_home, clone, "--until", "steps=3")
        assert second.uid and second.uid != first.uid
        second_link = _printed_link(capsys.readouterr().out)
        assert second_link == f"{origin}/runs/{second.uid}"
        _wait_projection(postgres, first.uid, second.uid)
        first_curve = _training(_get(link + "?tab=charts")).training.series["steps"]["loss"]
        second_curve = _training(_get(second_link + "?tab=charts")).training.series["steps"]["loss"]
        assert first_curve[0].mean == [1, 2] and second_curve[0].mean == [3]
        report = _training(_get(f"{origin}/experiments/{address}/report"))
        curves = report.training.series["steps"]["loss"]
        assert sorted(curve.mean for curve in curves) == [[1, 2], [3]]
        assert len({curve.owner for curve in curves}) == 2
        index = _get(f"{origin}/experiments/{address}/status")
        assert f"?run={first.uid}" in index and f"?run={second.uid}" in index
        assert "UTC" in index

        # A run folder can move while keeping its server address.
        moved = tmp_path / "moved"
        (moved / "track").mkdir(parents=True)
        (first_home / "track" / address).rename(moved / "track" / address)
        resumed = train_at(moved, recipe, "--resume", "--until", "steps=4")
        assert resumed.uid == first.uid
        assert _printed_link(capsys.readouterr().out) == link
        reborn = train_at(first_home, recipe)
        assert reborn.uid not in (first.uid, second.uid)
        assert _printed_link(capsys.readouterr().out) == f"{origin}/runs/{reborn.uid}"

        host = tmp_path / "launched"
        host.mkdir()
        scheduler = local(host)
        command = (
            f"import runpy; recipe = runpy.run_path({str(recipe)!r}); "
            "recipe['train'](recipe['Config']())"
        )
        job = Job(
            command=shlex.join([command_python, "-c", command]),
            experiment=address,
            max_hours=0.05,
        )
        assert scheduler.queue(RunRequest(id=address, job=job, seed=0)) == (address,)
        with closing(sqlite3.connect(launcher_file(host))) as writer, writer:
            # An older writer can still insert a run without a UID.
            writer.execute("UPDATE runs SET uid=NULL WHERE id=?", (address,))
        capsys.readouterr()
        monkeypatch.setenv("ETUDE_HOME", str(host))
        assert main(["status", address]) == 0
        assert "server:" not in capsys.readouterr().out
        assert scheduler.wait(address, every=0.05, timeout=30)[0].outcome == "succeeded"
        launched = RunRecord.model_validate_json(
            (host / "track" / address / "run.json").read_bytes()
        )
        assert launched.uid == scheduler.record(address).uid and launched.uid != first.uid
        capsys.readouterr()
        assert main(["status", address]) == 0
        launched_link = _printed_link(capsys.readouterr().out)
        assert launched_link == f"{origin}/runs/{launched.uid}"
        assert '<span class="pill">finished</span>' in _get(launched_link)
        assert len({first.uid, second.uid, reborn.uid, launched.uid}) == 4
        continued = train_at(host, recipe, "--resume", "--until", "steps=2")
        assert continued.uid == launched.uid
        assert _printed_link(capsys.readouterr().out) == launched_link

        with psycopg.connect(postgres) as db:
            assert dict(
                db.execute(
                    "SELECT uid,latest_attempt_number FROM runs WHERE address=%s AND state='finished'",
                    (address,),
                ).fetchall()
            ) == {first.uid: 3, second.uid: 1, reborn.uid: 1, launched.uid: 2}


def test_a_report_keeps_eval_members_from_repeated_groups(postgres: str, tmp_path: Path) -> None:
    address = "lab/games@0"
    players = pair(tmp_path)
    started = datetime.now(UTC)

    with _live_server(postgres, None) as origin:
        report = f"{origin}/experiments/lab/report"
        runs: tuple[tuple[str, str, Literal["finished", "failed"]], ...] = (
            ("first", "east machine", "finished"),
            ("second", "west machine", "failed"),
        )
        for uid, machine, state in runs:
            root = tmp_path.resolve() / uid
            play_tournament(
                tournament("duel"),
                experiment="lab",
                play=play_with_evidence,
                enter=players,
                directory=root,
            )
            (index,) = root.rglob("block.json")
            folder = index.parents[2]
            member = folder.relative_to(root).as_posix()
            key = index.relative_to(root).as_posix()
            grant = ServerGrant(
                kid=KEY.kid,
                origin=origin,
                run=address,
                run_uid=uid,
                attempt="a",
                attempt_number=1,
                exp=int(time.time()) + 60,
                storage_root=root.as_uri(),
            )
            token = grant.sign(KEY)
            # Both groups' members claim one UID; each stays its own group's.
            declared = folder / "run.json"
            claimed = RunRecord.model_validate_json(declared.read_bytes())
            declared.write_text(claimed.model_copy(update={"uid": "colliding"}).model_dump_json())
            header = RunRecord(
                id=address, uid=uid, kind="evaluation", experiment="lab", members=(member,)
            )
            assert _post(origin, token, "run.json", header.model_dump_json().encode()) == 200
            for path in sorted(folder.rglob("*.json")):
                name = path.relative_to(root).as_posix()
                if not name.endswith(("/block.json", "/outcome.json")):
                    assert _post(origin, token, name, path.read_bytes()) == 200
            block = Block.model_validate_json(index.read_bytes(), context={"experiment": "lab"})
            objects = {
                index.with_name(name).relative_to(root).as_posix(): index.with_name(
                    name
                ).read_bytes()
                for name in block.files
            }
            assert _post_block(origin, token, key, index.read_bytes(), objects) == (200, "")
            assert (
                _post(
                    origin, token, member + "/outcome.json", (folder / "outcome.json").read_bytes()
                )
                == 200
            )
            ended = RunOutcome(state=state, counters=RunCounters())
            assert _post(origin, token, "outcome.json", ended.model_dump_json().encode()) == 200
            observation = AttemptObservation(
                producer_seq=1,
                phase="done",
                started_at=started,
                finished_at=started,
                outcome="succeeded" if state == "finished" else "failed",
                cause=None,
                exit_code=0 if state == "finished" else 1,
                clocks={},
                tally=None,
                context=AttemptContext(
                    machine=machine,
                    hardware=None,
                    max_attempts=1,
                    until=None,
                    source=None,
                    config=None,
                ),
                console=ConsoleObservation(position=1, body=machine, gaps=False, complete=True),
            )
            assert _post(origin, token, None, observation.model_dump_json().encode()) == 200
            view = _get(f"{origin}/runs/{uid}?tab=console")
            assert machine in view and f'<span class="pill">{state}</span>' in view
            page = _training(_get(report))
            assert page.cells, (page.notes, page.selections)

        assert "east machine" not in _get(f"{origin}/runs/second?tab=console")
        assert "west machine" not in _get(f"{origin}/runs/first?tab=console")
        with ConnectionPool(postgres, open=False) as connections, connections.connection() as db:
            evidence = _report_evidence(db, connections, "lab", {"lab"}, set())
            assert set(evidence.revisions) == {"first", "second"}
            listed = [run for run in evidence.listing.declarations if run.file.members is None]
            assert len(listed) == 2 and listed[0].file.uid != listed[1].file.uid
            assert listed[0].file.id == listed[1].file.id
            assert {
                root for (root,) in db.execute("SELECT DISTINCT storage_root FROM run_objects")
            } == {(tmp_path.resolve() / uid).as_uri() for uid in ("first", "second")}
        with _open_statsdb("lab", evidence.listing) as stats:
            expected = {member.key for member in listed}
            for table in ("matches", "plays"):
                assert {
                    run for (run,) in stats.execute(f"SELECT DISTINCT run FROM {table}").fetchall()
                } == expected


@pytest.mark.parametrize("numbered", [True, False], ids=["controller", "local"])
def test_replayed_evaluation_block_keeps_its_first_location(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, numbered: bool
) -> None:
    old_root, new_root = (tmp_path.resolve() / name for name in ("old", "new"))
    block = _block(old_root, 1)
    unreadable = _block(new_root, 2)
    probes: list[str] = []

    def counted(storage: Storage, key: str) -> bool:
        probes.append(key)
        return probe_artifact(storage, key)

    monkeypatch.setattr(postgres_store, "probe_artifact", counted)
    with _live_server(postgres, None) as origin:
        first = ServerGrant(
            kid=KEY.kid,
            origin=origin, run="lab/games@0", run_uid="eval", attempt="one", attempt_number=1 if numbered else None,
            exp=int(time.time()) + 60, storage_root=old_root.as_uri(),
        )  # fmt: skip
        old = first.sign(KEY)
        record = RunRecord(id=first.run, uid=first.run_uid, experiment="lab", kind="evaluation")
        assert _post_block(origin, old, *block) == (409, "server_block_prerequisites_pending")
        assert "No evidence received yet" in _get(f"{origin}/runs/eval?observe=1")
        assert _post(origin, old, "run.json", record.model_dump_json().encode()) == 200
        assert _post_block(origin, old, *block) == (409, "server_block_prerequisites_pending")
        assert not probes
        env = Environment(name="lab", files="0" * 64)
        assert _post(origin, old, "environment.json", env.model_dump_json().encode()) == 200
        repair = first.model_copy(update={"repair": True}).sign(KEY)
        assert _post_block(origin, repair, *block) == (200, "")
        assert probes == list(block[2])
        assert _post(origin, old, "outcome.json", b'{"state":"finished","counters":{}}') == 200
        _wait_projection(postgres, first.run_uid)

        def unavailable(storage: Storage, key: str) -> bool:
            raise OSError("storage is unavailable")

        monkeypatch.setattr(postgres_store, "probe_artifact", unavailable)
        newer = first.model_copy(
            update={
                "attempt": "two",
                "attempt_number": 2 if numbered else None,
                "storage_root": new_root.as_uri(),
            }
            # fmt: skip
        )
        replacement = newer.sign(KEY)
        assert _post_block(origin, replacement, *unreadable) == (
            503,
            "server_block_storage_unavailable",
        )
        assert '<span class="pill">finished</span> · Attempt 1' in _get(f"{origin}/runs/eval")
        assert _post_block(origin, replacement, *block) == (200, "")
        assert _post_block(origin, old, *block) == (409, "superseded_attempt")

        def supersede(storage: Storage, key: str) -> bool:
            third = newer.model_copy(
                update={"attempt": "three", "attempt_number": 3 if numbered else None}
            )
            assert (
                _post(origin, third.sign(KEY), "run.json", record.model_dump_json().encode()) == 200
            )
            return probe_artifact(storage, key)

        monkeypatch.setattr(postgres_store, "probe_artifact", supersede)
        assert _post_block(origin, replacement, *unreadable) == (409, "superseded_attempt")
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT key,storage_root FROM run_objects").fetchall() == [
                (next(iter(block[2])), old_root.as_uri())
            ]
            db.execute("SET LOCAL enable_seqscan TO off")
            plan = db.execute(
                """EXPLAIN SELECT key,sha256,CASE WHEN key=ANY(%s) THEN body END
                   FROM run_files WHERE run_uid=%s AND key=ANY(%s)""",
                ([], first.run_uid, [block[0], "run.json", "environment.json"]),
            ).fetchall()
            assert any("run_files_pkey" in line for (line,) in plan)
            cleared = db.execute(
                """EXPLAIN DELETE FROM run_files WHERE run_uid=%s
                   AND (key='outcome.json' OR right(key,13)='/outcome.json')
                   AND key<>'checkpoints/outcome.json'""",
                (first.run_uid,),
            ).fetchall()
            assert any("run_files_pkey" in line for (line,) in cleared)


@pytest.mark.parametrize("replacement_first", [False, True])
def test_eval_projections_take_the_same_winning_block(
    postgres: str, tmp_path: Path, replacement_first: bool
) -> None:
    uid, address = "eval", "lab/eval@0"
    env = Environment(name="duel", files="0" * 64)
    duplicate, late, retried = deals(pair(tmp_path), 3)
    scores = Rollup(name="totals", table="plays", by=(), sums={"score": "score"})
    extras = Rollup(name="extra_totals", table="extra", by=(), sums={"score": "score"})
    backfill = Rollup(name="by_seat", table="plays", by=("seat",), sums={"score": "score"})
    roots = {n: tmp_path.resolve() / str(n) / address for n in (1, 2)}
    blocks: dict[int, tuple[str, bytes, dict[str, bytes]]] = {}
    for number, scheduled in ((1, (duplicate, late, retried)), (2, (duplicate, retried))):
        root = roots[number]
        rollups = (scores, extras) if number == 1 else (scores,)
        with _open_evaluation(
            env, experiment="lab", run=address, directory=root.parents[1],
            matches=scheduled, rollups=rollups, assigned=False,
        ) as evaluation:  # fmt: skip
            for match in scheduled:
                players = tuple(
                    player.model_copy(update={"version": Version(commit=f"host-{number}")})
                    for player in match.players
                )
                played = match.model_copy(update={"players": players})
                assert played.key == match.key
                if number == 1 and match == retried:
                    with pytest.raises(EtudeError, match="match_failed"):
                        evaluation.fail(played, ValueError("retry this game"))
                    continue
                score = 5 if match == late else number * 10
                blob = f"{number}:{match.key}".encode()
                tables: dict[str, list[Row]] = {
                    "plays": [{"seat": 0, "score": score, "blob": sha256(blob).hexdigest()}]
                }
                if match == duplicate and number == 1:
                    tables["extra"] = [{"seat": 0, "score": 100, "blob": sha256(blob).hexdigest()}]
                evaluation.store(
                    played, Result(tables=tables, blobs=(blob,), execution={"worker": number})
                )
        (index,) = root.glob("blocks/*/block.json")
        block = Block.model_validate_json(index.read_bytes())
        objects = {name: index.with_name(name).read_bytes() for name in block.files}
        assert block.written_ns > 0
        # The portable score order, independent of request order and match wall times.
        block = block.model_copy(update={"written_ns": number})
        folder = root / "blocks" / block.name
        folder.mkdir()
        for name, data in objects.items():
            (folder / name).write_bytes(data)
        blocks[number] = (
            f"blocks/{block.name}/block.json", block.model_dump_json().encode(),
            {f"blocks/{block.name}/{name}": data for name, data in objects.items()},
        )  # fmt: skip

    with (
        _live_server(postgres, None) as origin,
        ConnectionPool(postgres, open=False) as connections,
    ):

        def projection(*, rebuild: bool = False) -> dict[str, list[tuple[object, ...]]]:
            with connections.connection() as db:
                listing = _report_evidence(db, connections, "lab", {"lab"}, set()).listing
            with _open_statsdb("lab", listing, rebuild=rebuild, rollups=(backfill,)) as stats:
                return {
                    table: stats.execute(
                        f'select * from "{table}" order by all'
                        if table != "plays"
                        else "select match, score from plays order by all"
                    ).fetchall()
                    for table in (
                        "matches",
                        "seats",
                        "groups",
                        "players",
                        "blobs",
                        "plays",
                        "extra",
                        "totals",
                        "extra_totals",
                        "by_seat",
                    )
                    if stats.execute(
                        "select 1 from information_schema.tables where table_schema='main' and table_name=?",
                        [table],
                    ).fetchone()
                }

        order = (2, 1) if replacement_first else (1, 2)
        first: dict[str, list[tuple[object, ...]]] | None = None
        for number in order:
            token = ServerGrant(
                kid=KEY.kid,
                origin=origin, run=address, run_uid=uid, attempt="a1",
                attempt_number=1, exp=int(time.time()) + 60, storage_root=roots[number].as_uri(),
            ).sign(KEY)  # fmt: skip
            declaration = RunRecord(id=address, uid=uid, experiment="lab", kind="evaluation")
            assert _post(origin, token, "run.json", declaration.model_dump_json().encode()) == 200
            assert _post(origin, token, "environment.json", env.model_dump_json().encode()) == 200
            assert _post_block(origin, token, *blocks[number]) == (200, "")
            if first is None:
                first = projection()
                assert first["totals"] == [(uid, 2, 40 if number == 2 else 15)]
                assert any(row[5] == "failed" for row in first["matches"]) == (number == 1)
        warm = projection()
        old = Block.model_validate_json(blocks[1][1])
        failed = Block(
            writer=old.writer, written_ns=3,
            matches=tuple(record for record in old.matches if record.state == "failed"),
        )  # fmt: skip
        old_token = ServerGrant(
            kid=KEY.kid,
            origin=origin, run=address, run_uid=uid, attempt="a1", attempt_number=1,
            exp=int(time.time()) + 60, storage_root=roots[1].as_uri(),
        ).sign(KEY)  # fmt: skip
        failed_key = f"blocks/{failed.name}/block.json"
        assert _post_block(
            origin, old_token, failed_key, failed.model_dump_json().encode(), {}
        ) == (200, "")
        assert warm == projection()
        assert warm == projection(rebuild=True)
        assert warm["totals"] == [(uid, 3, 45)] and warm["by_seat"] == [(uid, 0, 3, 45)]
        assert warm["extra"] == warm["extra_totals"] == []
        for match, number, score in ((duplicate, 2, 20), (late, 1, 5), (retried, 2, 20)):
            (held,) = [row for row in warm["matches"] if row[1] == match.key]
            assert held[5] == "done" and json.loads(str(held[9])) == {"worker": number}
            assert {row[5] for row in warm["seats"] if row[1] == match.key} == {f"host-{number}"}
            digest = sha256(f"{number}:{match.key}".encode()).hexdigest()
            assert [row[2] for row in warm["blobs"] if row[1] == match.key] == [digest]
            assert [row[-1] for row in warm["plays"] if match.key in row] == [score]
        assert all(
            receipt[0] in _get(origin + f"/runs/{uid}?tab=files") for receipt in blocks.values()
        )


def _seal_lab_match(
    base: Path, run: RunRecord, env: Environment, match: Match, *, time_ms: int, score: int | None
) -> tuple[str, bytes, dict[str, bytes]]:
    with _open_evaluation(
        env, experiment="lab", run=run.id, directory=base, matches=(match,), assigned=False
    ) as evaluation:
        if score is None:
            with pytest.raises(EtudeError, match="match_failed"):
                evaluation.fail(match, ValueError("no result"))
        else:
            evaluation.store(match, Result(tables={"plays": [{"seat": 0, "score": score}]}))
    root = base / run.id
    (root / "run.json").write_text(run.model_dump_json())
    (index,) = root.glob("blocks/*/block.json")
    block = Block.model_validate_json(index.read_bytes())
    (record,) = block.matches
    block = block.model_copy(
        update={"written_ns": time_ms, "matches": (record.model_copy(update={"wall_ms": time_ms}),)}
    )
    sealed = index.parent.rename(index.parent.with_name(block.name))
    body = block.model_dump_json().encode()
    (sealed / index.name).write_bytes(body)
    return (
        file_key(block.name, index.name),
        body,
        {file_key(block.name, name): (sealed / name).read_bytes() for name in block.files},
    )


@pytest.mark.parametrize("delivery", ["original_first", "forwarded"])
def test_checkpoint_attribution_keeps_reused_ordinals(
    postgres: str, tmp_path: Path, delivery: str
) -> None:
    env = Environment(name="duel", files="0" * 64)
    source = DirectoryStorage(tmp_path / "offline")
    train = RunRecord(id="lab/train@0", uid="trainer", experiment="lab", kind="training")
    evaluate = RunRecord(id="lab/eval@0", uid="eval", experiment="lab", kind="evaluation")
    old, replacement = (
        CheckpointRecord(
            run=train.name, experiment="lab", ordinal=1, wall_ms=number,
            artifact=ArtifactRef(uri=f"file:///{name}/weights.pt", sha256=str(number) * 64, size_bytes=1),
            at={"steps": number},
        )
        for number, name in ((1, "old"), (2, "replacement"))
    )  # fmt: skip
    match = Match(players=(checkpoint_player(old.ref), pair(tmp_path)[0]))
    evaluation = _seal_lab_match(source.root, evaluate, env, match, time_ms=10, score=17)
    new_eval = evaluate.model_copy(update={"uid": "new-eval", "id": "lab/eval-new@0"})
    new_match = match.model_copy(update={"players": (checkpoint_player(replacement.ref), match.players[1])})  # fmt: skip
    assert new_match.key == match.key
    new_seal = _seal_lab_match(source.root, new_eval, env, new_match, time_ms=20, score=18)
    with (
        _live_server(postgres, None) as origin,
        ConnectionPool(postgres, open=False) as connections,
    ):

        def publish(run: RunRecord, number: int, *, root: Path | None = None) -> str:
            assert run.uid
            token = ServerGrant(
                kid=KEY.kid,
                origin=origin, run=run.id, run_uid=run.uid, attempt=f"a{number}", attempt_number=number,
                exp=int(time.time()) + 120, storage_root=root.as_uri() if root else None,
            ).sign(KEY)  # fmt: skip
            assert _post(origin, token, "run.json", run.model_dump_json().encode()) == 200
            return token

        def descriptor(token: str, folder: str, key: str, value: CheckpointRecord) -> None:
            body = value.model_dump_json().encode()
            source.put(f"{folder}/{train.id}/{key}", body)
            assert _post(origin, token, key, body) == 200

        def attribution(*, ambiguous: bool = False) -> None:
            with connections.connection() as db:
                listing = _report_evidence(db, connections, "lab", {"lab"}, set()).listing
            for listed, rebuild in (
                (listing, False),
                (listing, True),
                (RunListing.read(source), False),
            ):
                with _open_statsdb("lab", listed, rebuild=rebuild,
                                   cache_suffix="rebuilt" if rebuild else "") as stats:  # fmt: skip
                    assert stats.execute(f"""
                        SELECT s.checkpoint,s.artifact,t.run,t.ordinal,t."at"
                        FROM seats s
                        LEFT JOIN ({_CHECKPOINT_PRODUCERS}) t USING (checkpoint,artifact)
                        WHERE s.run='eval' AND s.seat=0
                    """).fetchall() == [
                        (old.key, old.artifact.sha256, None, None, None) if ambiguous else
                        (old.key, old.artifact.sha256, train.uid, 1, '{"steps":1.0}')
                    ]  # fmt: skip
                    assert stats.execute(
                        "SELECT count(*) FROM training_checkpoints"
                    ).fetchone() == (3 if ambiguous else 2,)
                    assert stats.execute("""
                        SELECT p.artifact FROM seats s JOIN players p USING (player)
                        WHERE s.run='eval' AND s.seat=0
                    """).fetchone() == (replacement.artifact.sha256,)
                selected = next(
                    run for run in read_all(listed) if run.file and run.file.uid == train.uid
                )
                assert [item.artifact.sha256 for item in selected.checkpoints] == [
                    replacement.artifact.sha256
                ]

        for run, seal in ((evaluate, evaluation), (new_eval, new_seal)):
            token = publish(run, 1, root=source.root / run.id)
            assert _post(origin, token, "environment.json", env.model_dump_json().encode()) == 200
            assert _post_block(origin, token, *seal) == (200, "")
        order = (1, 2) if delivery == "original_first" else (2, 1)
        latest = ""
        for number in order:
            folder = f"allocation-{number}"
            source.put(f"{folder}/{train.id}/run.json", train.model_dump_json().encode())
            sender = 2 if delivery == "forwarded" else number
            token = publish(train, sender) if sender != 2 or not latest else latest
            if sender == 2:
                latest = token
            descriptor(token, folder, f"checkpoints/{number}.json", (old, replacement)[number - 1])
            with connections.connection() as db:
                listing = _report_evidence(db, connections, "lab", {"lab"}, set()).listing
            _open_statsdb("lab", listing).close()
            statsdb("lab", source).close()
        # Copy the original descriptor and replay its receipt from the replacement.
        descriptor(latest, "allocation-2", "checkpoints/1.json", old)
        descriptor(latest, "allocation-2", "checkpoints/copy.json", old)
        attribution()
        page = _get(origin + "/runs/trainer?tab=checkpoints")
        assert "weights.pt</td><td>steps 2" in page and "weights.pt</td><td>steps 1" not in page

        independent = train.model_copy(update={"uid": "independent"})
        source.put(f"independent/{train.id}/run.json", independent.model_dump_json().encode())
        descriptor(publish(independent, 1), "independent", "checkpoints/1.json", old)
        attribution(ambiguous=True)


@pytest.mark.parametrize("reverse", [False, True])
def test_coverage_credits_the_same_seal_as_the_score(
    postgres: str, tmp_path: Path, reverse: bool
) -> None:
    env = Environment(name="duel", files="0" * 64)
    match = Match(players=pair(tmp_path))
    a = RunRecord(id="lab/a@0", uid="run-a", experiment="lab", kind="evaluation")
    b = a.model_copy(update={"id": "lab/b@0", "uid": "run-b"})
    order = [(a, 10, 10), (b, 20, 20), (a, 30, 30), (a, 40, None)]
    if reverse:
        order.reverse()
    offline = DirectoryStorage(tmp_path / "offline")
    with (
        _live_server(postgres, None) as origin,
        ConnectionPool(postgres, open=False) as connections,
    ):
        for index, (run, time_ms, score) in enumerate(order):
            assert run.uid
            # Attempt and discovery order follow delivery, independently of seal time.
            base = offline.root / str(index)
            sealed = _seal_lab_match(base, run, env, match, time_ms=time_ms, score=score)
            token = ServerGrant(
                kid=KEY.kid,
                origin=origin, run=run.id, run_uid=run.uid, attempt=f"attempt-{index + 1}",
                attempt_number=index + 1, exp=int(time.time()) + 120,
                storage_root=(base / run.id).as_uri(),
            ).sign(KEY)  # fmt: skip
            assert _post(origin, token, "run.json", run.model_dump_json().encode()) == 200
            assert _post(origin, token, "environment.json", env.model_dump_json().encode()) == 200
            assert _post_block(origin, token, *sealed) == (200, "")
            with connections.connection() as db:
                listing = _report_evidence(db, connections, "lab", {"lab"}, set()).listing
            _open_statsdb("lab", listing).close()
            statsdb("lab", offline).close()
        for listed in (listing, RunListing.read(offline)):
            coverage = (
                StoredRuns.read("lab", listed).environment_results(env.identity).plan([match])
            )
            (delivered,) = coverage.delivered
            assert delivered.run == "run-a" and not (coverage.failed or coverage.new)
            for rebuild in (False, True):
                with _open_statsdb("lab", listed, rebuild=rebuild) as stats:
                    assert stats.execute("""
                        SELECT run, score FROM plays JOIN matches USING (run,match) WHERE newest=1
                    """).fetchall() == [(delivered.run, 30)]


def test_a_scheduler_resume_keeps_its_server_address_across_buckets(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = tmp_path / "mini"
    host.mkdir()
    owned = local_executor(host / "sessions")
    c = cloud(tmp_path, owned=owned)
    c.scheduler.add_storage(
        Place(name="east", bucket="other", prefix="etude/e", provider="s3", region="us-east-1")
    )
    c.scheduler.add_machine("mini", "mini.lan", storage="east")
    job = Job(
        experiment="capacity",
        command=shlex.join([sys.executable, "train.py"]),
        repo=str(tracked_repository(tmp_path)),
        until=Until.parse("steps=3"),
        max_hours=0.1,
        max_usd=Decimal(1),
    )
    post = _ServerHandler.do_POST
    delayed: list[ServerGrant] = []

    def receive(handler: _ServerHandler) -> None:
        token = handler.headers["Authorization"].removeprefix("Bearer ")
        grant = ServerGrant.verify(token, {KEY.kid: KEY}.get, None)
        if grant.attempt_number == 1 and not replaying:
            if not delayed:
                delayed.append(grant)
            handler._reply(503)
        else:
            post(handler)

    replaying = False
    monkeypatch.setattr(_ServerHandler, "do_POST", receive)
    with _live_server(postgres, None) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        (address,) = c.scheduler.launch(RunRequest(job=job, seed=7), rent="l4")
        assert released(c.scheduler, address).outcome == "succeeded"
        assert c.provider.pods == {}
        key = f"etude/t/{address}/run.json"
        prior = RunRecord.model_validate_json(c.storage.objects[key])
        assert prior.uid and prior.uid == c.scheduler.record(address).uid
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT uid FROM runs").fetchall() == []
        (old,) = delayed
        assert (old.attempt_number, old.run_uid, old.storage_root) == (
            1,
            prior.uid,
            f"s3://journals/etude/t/{address}",
        )

        extended = job.model_copy(update={"until": Until.parse("steps=7")})
        c.store.close()
        with closing(open_database(launcher_file(tmp_path))) as store:
            scheduler = Scheduler(store, {"runpod": lambda _: c.service, "ssh": lambda _: owned})
            scheduler.launch(RunRequest(id=address, job=extended, seed=7, resume=True), "mini")
            (status,) = scheduler.wait(address, every=0.05, timeout=30)
            assert (status.outcome, authored(status.clocks)) == ("succeeded", {"steps": 7})
            _, second = scheduler.attempts(address)
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT number FROM attempts").fetchall() == [(2,)]
        root = host / "track" / address
        resumed = RunRecord.model_validate_json((root / "run.json").read_bytes())
        assert resumed.uid == prior.uid
        assert (root / "checkpoints/steps-7.pt").read_text() == "trained to 3\ntrained to 7\n"
        replaying = True
        old_token = old.sign(KEY)
        assert _post(origin, old_token, "run.json", c.storage.objects[key]) == 409
        table = RowTable(rows=({"late": True},)).model_dump_json().encode()
        artifact = f"artifacts/{sha256(table).hexdigest()}.json"
        assert _post(origin, old_token, artifact, table) == 409
        assert artifact not in _get(f"{origin}/runs/{prior.uid}?tab=files")
        with psycopg.connect(postgres) as db:
            assert db.execute(
                "SELECT uid,storage_root,latest_attempt_number FROM runs"
            ).fetchall() == [(prior.uid, f"s3://other/etude/e/{address}", 2)]
            assert db.execute("SELECT attempt_id FROM attempts ORDER BY number").fetchall() == [
                (second.id,),
            ]


def test_failed_local_setup_leaves_the_address_available_for_a_plain_rerun(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    recipe = tmp_path / "retry_setup.py"
    marker = tmp_path / "failed"
    recipe.write_text(f"""
from pathlib import Path
from pydantic import BaseModel
from etude import track

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    marker = Path({str(marker)!r})
    if not marker.exists():
        marker.touch()
        raise RuntimeError('failed before tracking')
    with track(config=config) as run:
        run.log({{'loss': 2.0}}, steps=1)
""")
    root = tmp_path / "home" / "track" / recipe.stem
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    with _live_server(postgres, None) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        assert main(["run", str(recipe)]) == 1
        failed_link = _printed_link(capsys.readouterr().out)
        with pytest.raises(HTTPError) as missing:
            _get(failed_link)
        with missing.value as response:
            assert response.code == 404 and b"No evidence received yet" in response.read()
        assert "No evidence received yet" in _get(failed_link + "?observe=1")
        assert not (root / "run.json").exists()
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT count(*) FROM runs").fetchone() == (0,)

        assert main(["run", str(recipe)]) == 0
        uid = _run_uid(root)
        link = _printed_link(capsys.readouterr().out)
        assert link == f"{origin}/runs/{uid}" and link != failed_link
        assert "No evidence received yet" in _get(failed_link + "?observe=1")
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT uid,latest_attempt_number,state FROM runs").fetchone() == (
                uid,
                1,
                "finished",
            )


def test_only_the_local_process_that_declares_the_run_can_publish(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    recipe = tmp_path / "same_directory.py"
    ready = tmp_path / "ready"
    recipe.write_text(f"""
import os
import sys
from pathlib import Path
from pydantic import BaseModel
from etude import track

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    if os.environ.get("WAIT_TO_DECLARE") == "1":
        Path({str(ready)!r}).touch()
        sys.stdin.readline()
    with track(config=config) as run:
        run.log({{'loss': 2.0}}, steps=1)
""")
    args = ["train", str(recipe)]
    with _live_server(postgres, None) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        with subprocess.Popen(
            [sys.executable, "-c", "from etude.cli import main; raise SystemExit(main())", *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env={**os.environ, "WAIT_TO_DECLARE": "1"},
        ) as contender:
            try:
                _wait_for(ready.is_file)
                with psycopg.connect(postgres) as db:
                    assert db.execute("SELECT count(*) FROM runs").fetchone() == (0,)
                assert main(args) == 0
                winner = _printed_link(capsys.readouterr().out)
                out, err = contender.communicate("\n", timeout=10)
                assert contender.returncode == 1 and "run_name_taken" in err
                losing_link = _printed_link(out)
                assert winner != losing_link
                assert "No evidence received yet" in _get(losing_link + "?observe=1")
                assert '<span class="pill">finished</span>' in _get(winner)
            finally:
                if contender.poll() is None:
                    contender.kill()
                    contender.communicate()
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT count(*) FROM attempts").fetchone() == (1,)


@pytest.mark.parametrize("first_push", ["observation", "declaration", "block"])
def test_signed_order_fences_attempts_when_the_newer_attempt_arrives_first(
    postgres: str, tmp_path: Path, first_push: str
) -> None:
    address = "lab/games@0"
    uid = secrets.token_hex(16)
    old_root, new_root = tmp_path.resolve() / "old", tmp_path.resolve() / "new"
    old_block = _block(old_root, 1)
    new_block = _block(new_root, 2)
    late_block = _block(old_root, 3)
    outcome = RunOutcome(state="finished", counters=RunCounters()).model_dump_json().encode()
    failed = RunOutcome(state="failed", counters=RunCounters()).model_dump_json().encode()
    record = RunRecord(id=address, uid=uid, experiment="lab", kind="evaluation")
    declaration = record.model_dump_json().encode()
    environment = Environment(name="lab", files="0" * 64).model_dump_json().encode()
    began = datetime.now(UTC)

    def grant(origin: str, number: int, root: Path) -> ServerGrant:
        return ServerGrant(
            kid=KEY.kid,
            origin=origin,
            run=address,
            run_uid=uid,
            attempt=f"a{number}",
            attempt_number=number,
            exp=int(time.time()) + 60,
            storage_root=root.as_uri(),
        )

    def heartbeat(machine: str, number: int, *, done: bool = False) -> bytes:
        # Clock skew must not reorder attempts, even after the newer one's terminal push.
        started = began + timedelta(hours=1 if number == 1 else -1)
        return (
            AttemptObservation(
                producer_seq=2 if done else 1,
                phase="done" if done else "running",
                started_at=started,
                finished_at=began if done else None,
                outcome="succeeded" if done else None,
                cause=None,
                exit_code=0 if done else None,
                clocks={"steps": number},
                tally=None,
                progress_idle_seconds=0,
                context=AttemptContext(
                    machine=machine,
                    hardware=None,
                    max_attempts=2,
                    until=None,
                    source=None,
                    config=None,
                ),
                console=ConsoleObservation(position=1, body=machine, gaps=False, complete=done),
            )
            .model_dump_json()
            .encode()
        )

    with _live_server(postgres, None) as origin:
        newer = grant(origin, 2, new_root)
        token = newer.sign(KEY)
        payload = encode_key(newer.model_dump_json(exclude={"run_uid"}).encode()).encode()
        invalid = payload.decode() + "." + encode_key(KEY.sign(payload))
        assert _post(origin, invalid, None, heartbeat("wrong", 2)) == 401
        if first_push == "observation":
            assert _post(origin, token, None, heartbeat("newer host", 2)) == 200
        elif first_push == "declaration":
            assert _post(origin, token, "run.json", declaration) == 200
        else:
            # Attempt 2 first contacts the server with a seal whose portable
            # prerequisites were already delivered by the original attempt.
            prior = grant(origin, 1, old_root).sign(KEY)
            assert _post(origin, prior, None, heartbeat("older host", 1)) == 200
            assert _post(origin, prior, "run.json", declaration) == 200
            assert _post(origin, prior, "environment.json", environment) == 200
            assert _post_block(origin, prior, *old_block) == (200, "")
            assert _post_block(origin, token, *new_block) == (200, "")
        assert _post(origin, token, "run.json", declaration) == 200
        assert _post(origin, token, "environment.json", environment) == 200
        assert _post(origin, token, None, heartbeat("newer host", 2)) == 200
        old = grant(origin, 1, old_root).sign(KEY)
        assert _post(origin, old, None, heartbeat("older host", 1)) == 409
        assert _post(origin, old, "run.json", declaration) == 409
        assert _post(origin, old, "outcome.json", failed) == 409
        assert _post_block(origin, old, *old_block) == (409, "superseded_attempt")
        assert _post(origin, token, "outcome.json", outcome) == 200
        assert _post(origin, token, None, heartbeat("newer host", 2, done=True)) == 200

    with _live_server(postgres, None) as origin:
        old = grant(origin, 1, old_root).sign(KEY)
        assert _post_block(origin, old, *old_block) == (409, "superseded_attempt")
        assert _post_block(origin, old, *late_block) == (409, "superseded_attempt")
        assert _post(origin, old, None, heartbeat("older host", 1, done=True)) == 409
        assert _post(origin, old, "outcome.json", failed) == 409
        newer = grant(origin, 2, new_root)
        conflict = newer.model_copy(update={"attempt": "conflict"}).sign(KEY)
        assert _post(origin, conflict, None, heartbeat("another host", 2)) == 409
        wrong_number = newer.model_copy(update={"attempt_number": 3}).sign(KEY)
        assert _post(origin, wrong_number, None, heartbeat("another host", 3)) == 409
        wrong_address = newer.model_copy(update={"run": "other/job@0"}).sign(KEY)
        assert _post(origin, wrong_address, None, heartbeat("another host", 2)) == 422

        url = f"{origin}/runs/{uid}"
        console = _get(url + "?tab=console")
        assert "newer host" in console and "older host" not in console
        assert '<span class="pill">finished</span>' in console and "Attempt 2" in console
        files = _get(url + "?tab=files")
        assert (old_block[0] in files) == (first_push == "block")
        assert late_block[0] not in files
        assert "Evidence delivery" not in console and "Evidence incomplete" not in console
        with psycopg.connect(postgres) as db:
            assert db.execute(
                """SELECT latest_attempt_number,state,machine,last_progress_at IS NOT NULL,
                          storage_root,attempt_progress->'clocks'
                   FROM runs WHERE uid=%s""",
                (uid,),
            ).fetchone() == (2, "finished", "newer host", True, new_root.as_uri(), {"steps": 2})
            assert db.execute(
                "SELECT number,attempt_id FROM attempts WHERE run_uid=%s ORDER BY number", (uid,)
            ).fetchall() == ([(1, "a1"), (2, "a2")] if first_push == "block" else [(2, "a2")])
            assert db.execute(
                "SELECT body FROM run_files WHERE run_uid=%s AND key='outcome.json'", (uid,)
            ).fetchone() == (outcome,)
            roots = db.execute(
                "SELECT storage_root FROM run_objects WHERE run_uid=%s ORDER BY key", (uid,)
            ).fetchall()
            assert roots == (
                [(old_root.as_uri(),), (new_root.as_uri(),)] if first_push == "block" else []
            )
            db.execute("SET LOCAL enable_seqscan TO off")
            run_lock = db.execute(
                "EXPLAIN SELECT latest_attempt_number,kind,address FROM runs WHERE uid=%s FOR UPDATE",
                (uid,),
            ).fetchall()
            assert any("Index Scan using runs_pkey" in line for (line,) in run_lock)
            attempts = db.execute(
                """EXPLAIN SELECT number,attempt_id FROM attempts WHERE run_uid=%s
                   AND (number=%s OR attempt_id=%s)""",
                (uid, 2, "a2"),
            ).fetchall()
            assert any("Index" in line for (line,) in attempts)
