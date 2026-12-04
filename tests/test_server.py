"""Hosted pages and reports from published worker evidence in PostgreSQL."""

from __future__ import annotations

import hmac
import json
import os
import re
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
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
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
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from etude import publisher, push_experiment, push_run
from etude.block_file import parse, tail_key
from etude.cache import Cache
from etude.checkpoints import CheckpointRecord
from etude.cli import main
from etude.errors import EtudeError, LauncherError, sanitize
from etude.eval.block import Block, file_key
from etude.eval.query import _CHECKPOINT_PRODUCERS, _open_statsdb, statsdb
from etude.eval.records import (
    Environment,
    Match,
    Rollup,
    Scenario,
    Scenarios,
    Version,
    checkpoint_player,
)
from etude.eval.result import Result, Row
from etude.eval.tournament import StoredRuns, _open_evaluation
from etude.experiment_declaration import ExperimentDeclaration
from etude.launch.database import launcher_file
from etude.launch.executor import local as local_executor
from etude.launch.records import OnDemand, Pool
from etude.launch.records import Storage as Place
from etude.launch.remote_controller import selected
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import AttemptRecord, Bootstrap, Delivery, Finished, Inbox, Packet, Work
from etude.launch.ssh import AddRequest, StartRequest
from etude.launch.ssh_boot import handle_add
from etude.launch.storage.s3 import Grant, PostForm
from etude.launch.storage.transport import HTTPReply
from etude.launch.worker.attempts import _attempt, publish_attempt
from etude.launch.worker.courier import Courier
from etude.launch.worker.courier import run as run_in_pod
from etude.page import DEFAULT_REPORT, CardChart, Page, RunCharts, run_chart_data
from etude.push import (
    CLOCK_SKEW_SECONDS,
    MAX_FILE_BYTES,
    MAX_GRANT_SECONDS,
    MAX_OBSERVATION_BYTES,
    AttemptContext,
    AttemptExit,
    AttemptGrant,
    AttemptObservation,
    ConsoleObservation,
    ExperimentGrant,
    IssuerKey,
    ServerGrantTarget,
    ServerSigner,
    decode_base64url,
    encode_base64url,
    post_experiment,
    post_file,
    run_file,
)
from etude.reconciler.declarations import capture_experiment
from etude.reconciler.experiment import read_experiment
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
from etude.report import Curve, Include, Matches, Report, Score, Scorecard, Series
from etude.run import RunListing
from etude.server import http as server_http
from etude.server import reports as server_reports
from etude.server import store as postgres_store
from etude.server.http import EtudeServer, _ServerHandler, serve
from etude.server.keys import create_key, generate_encryption_key
from etude.server.pages import Pages
from etude.server.postgres import connection_string
from etude.server.store import ServerStore, _report_evidence
from etude.spec import Job, RunRequest, Runtime, Until
from etude.storage import DirectoryStorage, S3Storage, Storage
from etude.storage_timeout import StorageUnavailable
from etude.train.block import Builder, encode
from etude.train.read import RunData, read, read_all, writer_name
from etude.train.records import RowTable, TablePoint
from tests.eval.games import play_with_evidence
from tests.eval.playing import play_tournament
from tests.eval.test_blocks import deals, pair
from tests.experiments import authored
from tests.launch.counting import job_text
from tests.launch.fake import L4, bench, open_database
from tests.launch.test_runpod_machines import Storage as BucketTransport
from tests.launch.test_runpod_machines import cloud, released, tracked_repository
from tests.launch.test_worker_attempts import local
from tests.run.storage import CountedClient
from tests.test_eval_groups import tournament
from tests.train.tracking import open_run

KEY = IssuerKey.generate()


def _claims(
    origin: str,
    *,
    key: IssuerKey = KEY,
    run: str = "lab/coin@0",
    run_uid: str = "fixture",
    attempt: str = "first",
    attempt_number: int | None = 1,
    repair: bool = False,
) -> AttemptGrant:
    now = int(time.time())
    return AttemptGrant(
        v=1,
        kid=key.kid,
        origin=origin,
        iat=now,
        exp=now + 600,
        run=run,
        run_uid=run_uid,
        attempt=attempt,
        attempt_number=attempt_number,
        repair=repair,
    )


def _experiment_token(origin: str, experiment: str, body: bytes, *, key: IssuerKey = KEY) -> str:
    now = int(time.time())
    return ExperimentGrant(
        v=1,
        kid=key.kid,
        origin=origin,
        iat=now,
        exp=now + 60,
        experiment=experiment,
        sha256=sha256(body).hexdigest(),
    ).sign(key)


@pytest.fixture
def postgres_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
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
            yield url
        finally:
            subprocess.run(
                [binaries / "pg_ctl", "-D", data, "-m", "immediate", "-w", "stop"],
                check=True,
                capture_output=True,
            )


@pytest.fixture
def postgres(postgres_database: str) -> str:
    assert main(["server", "upgrade"]) == 0
    create_key(postgres_database, KEY, owner="fixture")
    return postgres_database


@contextmanager
def _server(
    probe: Path, port: int = 0, *, host: str = "127.0.0.1", local_database: Path | None = None
) -> Iterator[str]:
    with subprocess.Popen(
        [
            Path(sys.executable).with_name("etude"),
            "server",
            "run",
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
            origin, _, description = process.stdout.readline().strip().partition("  (")
            assert origin.startswith("http://127.0.0.1:")
            assert description == (
                f"local Postgres: {local_database})" if local_database else "external Postgres)"
            )
            yield origin.rstrip("/")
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
    # Real servers and processes share a loaded host; the wait ends as soon as the condition holds.
    until = time.monotonic() + 30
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


def _card_charts(html: str) -> dict[str, CardChart]:
    charts = {}
    for article in html.split('data-experiment="')[1:]:
        name, _, body = article.partition('"')
        body = body.split("</article>", 1)[0]
        _, _, payload = body.partition(
            '<figure class="card-charts"><script type="application/json">'
        )
        if payload:
            assert body.count("<figure") == 1
            charts[name] = CardChart.model_validate_json(payload.split("</script>", 1)[0])
    return charts


def _card_versions(html: str) -> dict[str, str]:
    return dict(re.findall(r'data-experiment="([^"]+)" data-chart-version="([^"]+)"', html))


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
    files: Mapping[str, bytes],
) -> int:
    for path, data in files.items():
        if path.endswith(".parquet"):
            status = _post(origin, token, path, data)
            if status != 200:
                return status
    return _post(origin, token, key, body)


@contextmanager
def _live_server(
    postgres: str,
    *,
    audience: str | None = None,
    port: int = 0,
    request_timeout: float = 10,
    request_limit: int = 8,
) -> Iterator[str]:
    """A loopback server accepting grants from issuer keys, such as `KEY`."""
    store = ServerStore(postgres)
    try:
        with EtudeServer(
            ("127.0.0.1", port),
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

    def observe(view: ServerStore, grant: AttemptGrant, observation: AttemptObservation) -> None:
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
    with _live_server(postgres) as origin:
        first = _claims(origin, run=address)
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


def test_courier_publishes_eval_tables_before_bucket_delivery(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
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
    indexes: list[str] = []
    for name in ("duel", "metrics", "final"):
        staged = tmp_path / "sealed" / name
        play_tournament(
            tournament(name),
            experiment="grouped",
            play=play_with_evidence,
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
        indexes.append(index.relative_to(staged).as_posix())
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
        RunRecord(
            id=address,
            uid="fixture",
            experiment="grouped",
            kind="evaluation",
            members=tuple(members),
        ).model_dump_json()
    )
    first = next(iter(members))
    early = root / first
    early.parent.mkdir(parents=True)
    members.pop(first).rename(early)
    declared = ExperimentDeclaration(
        experiment="grouped",
        declared_at=datetime.now(UTC),
        report=Report(score=Score(table="plays", value="hits")),
    )
    prefix = f"runs/{address}/"
    transport = BucketTransport()
    form = PostForm(url="https://journals.s3.amazonaws.com", fields={})
    courier = Courier(
        session,
        Grant(prefix="sessions/s/out/", form=form),
        "unused",
        transport,
        {address: Grant(prefix=prefix, form=form)},
    )
    with _live_server(postgres) as origin, ExitStack() as lifecycle:
        lifecycle.callback(courier.close_publishers)
        post_experiment(ServerSigner(origin, KEY), declared.capture(), seconds=5)
        grant = _claims(origin, run=address, attempt="a")
        token = grant.sign(KEY)
        ServerGrantTarget(
            origin=origin,
            token=token,
            context=AttemptContext(
                machine="pod", hardware=None, max_attempts=1, until=None, source=None, config=None
            ),
        ).place(session, "a")
        courier.start_publication("a", address)
        files_url = f"{origin}/runs/fixture?tab=files"
        with psycopg.connect(postgres, autocommit=True) as db:
            _wait_for(
                lambda: (
                    db.execute(
                        "SELECT 1 FROM run_files WHERE run_uid=%s AND key=%s",
                        (grant.run_uid, indexes[0]),
                    ).fetchone()
                    == (1,)
                )
            )
        assert indexes[0] in _get(files_url)
        assert not transport.objects
        assert f"<code>{first}/outcome.json</code>" not in _get(files_url)
        report = f"{origin}/experiments/grouped/report"
        assert any(cell.value == 3 for cell in _training(_get(report)).cells)

        with publish_attempt(session, "a", address, threading.Event(), None):
            for member, staged in members.items():
                staged.rename(root / member)
            writer = RunWriter(writer="0123456789ab", started_ms=0, host="pod")
            (root / "metrics").mkdir()
            (root / "metrics" / f"{writer.writer}.json").write_text(writer.model_dump_json())
            (root / "outcome.json").write_text(
                RunOutcome(
                    state="finished", counters=RunCounters(), writer=writer.writer
                ).model_dump_json()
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
        _wait_for(lambda: "Finished playing." in _get(origin + "/runs/fixture"))
        assert "<code>outcome.json</code>" not in _get(files_url)
        courier.carry_out(final=True)
        files = _get(files_url)
        assert all(key in files for key in indexes)
        assert '<span class="pill">finished</span>' in files
        assert "<code>outcome.json</code>" in files
        assert "blobs.zip" not in files and any(
            key.endswith("/blobs.zip") for key in transport.objects
        )
        assert Matches(tournament="metrics") in _training(_get(report)).selections

        with ConnectionPool(postgres, open=False) as connections, connections.connection() as db:
            listing = _report_evidence(db, connections, "grouped", {"grouped"}, set()).listing
        outcomes = {run.address: run.stored_state for run in read_all(listing, "grouped")}
        assert outcomes["grouped/cached"] == "finished"
        assert outcomes["grouped/blocks"] == "failed"
        assert outcomes["grouped/metrics"] == "finished"
        replacement = grant.model_copy(update={"attempt": "b", "attempt_number": 2})
        assert (
            _post(origin, replacement.sign(KEY), "run.json", (root / "run.json").read_bytes())
            == 200
        )
        files = _get(files_url)
        assert "outcome.json" not in files
        assert all(key in files for key in indexes)

        with mock_aws():
            raw = boto3.client("s3", region_name="us-east-1")
            raw.create_bucket(Bucket="journals")
            retained = {
                key: value for key, value in transport.objects.items() if key.startswith(prefix)
            }
            for key, value in retained.items():
                raw.put_object(Bucket="journals", Key=key, Body=value)
            counted = CountedClient(raw)
            bucket = S3Storage("journals", prefix, client=counted, cache=Cache(tmp_path / "cache"))

            def open_bucket(uri: str, *, region: str | None = None) -> S3Storage:
                assert uri == bucket.uri("").rstrip("/")
                return bucket

            monkeypatch.setattr("etude.recovery.storage_from_uri", open_bucket)
            monkeypatch.setenv("ETUDE_SERVER_URL", origin)
            monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
            with psycopg.connect(postgres) as db:
                db.execute("DELETE FROM runs WHERE uid=%s", (grant.run_uid,))
                db.execute("DELETE FROM reports WHERE experiment=%s", ("grouped",))
            assert main(["push", "run", "--root", bucket.uri("").rstrip("/")]) == 0
            assert counted.list_pages == 1
            assert {
                key: size for key, size in counted.read.items() if key.endswith(".parquet")
            } == {key: len(value) for key, value in retained.items() if key.endswith(".parquet")}
            assert not any(key.endswith("/blobs.zip") for key in counted.read)
            requests = counted.requests
            assert any(cell.value == 3 for cell in _training(_get(report)).cells)
            files = _get(files_url)
            assert all(key in files for key in indexes)
            assert counted.requests == requests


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

    def receive(view: ServerStore, grant: AttemptGrant, observation: AttemptObservation) -> None:
        if observation.console and "Reaped during training" in observation.console.body:
            observing.set()
            assert release_observation.wait(5)
        accept(view, grant, observation)

    def receive_file(
        view: ServerStore,
        grant: AttemptGrant,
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
    with _live_server(postgres) as origin, ExitStack() as lifecycle:
        lifecycle.callback(courier.close_publishers)

        def target(run: str, attempt: str, number: int = 1) -> ServerGrantTarget:
            return ServerGrantTarget(
                origin=origin,
                token=_claims(
                    origin,
                    run=run,
                    run_uid=uid if run == address else "second-fixture",
                    attempt_number=number,
                    attempt=attempt,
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
    with _live_server(postgres) as origin, ExitStack() as lifecycle:
        lifecycle.callback(courier.close_publishers)
        grant = _claims(origin, run=address, attempt="a")
        ServerGrantTarget(
            origin=origin,
            token=grant.sign(KEY),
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


def test_hosted_report_includes_pushed_baseline(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "tracked"
    sql_log = tmp_path / "sql.log"
    mark: int | None = None
    projections: list[str] = []

    def chart(storage: Storage, data: RunData, report: Report, clock: str) -> RunCharts:
        if mark is not None:
            projections.append(sql_log.read_bytes()[mark:].decode())
        return run_chart_data(storage, data, report, clock)

    monkeypatch.setattr(postgres_store, "run_chart_data", chart)
    with _live_server(postgres) as origin:

        def push(experiment: str, job: str, seed: int, loss: float, report: Report) -> None:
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
            declaration = (
                ExperimentDeclaration(
                    experiment=experiment, declared_at=datetime.now(UTC), report=report
                )
                .model_dump_json()
                .encode()
            )
            grant = _claims(origin, run=address, run_uid=_run_uid(root), attempt=name)
            token = grant.sign(KEY)
            experiment_token = _experiment_token(origin, experiment, declaration)
            assert (
                _post(origin, experiment_token, None, declaration, route="/api/experiments") == 200
            )
            if experiment == "baseline" and seed == 1:
                _wait_for(lambda: "Revised loss" in _get(origin))
            assert _post(origin, token, "run.json", (root / "run.json").read_bytes()) == 200
            _wait_projection(postgres, grant.run_uid)
            for path in sorted(root.rglob("*")):
                key = path.relative_to(root).as_posix()
                if path.is_file() and key != "run.json" and run_file(key):
                    mark = sql_log.stat().st_size
                    assert _post(origin, token, key, path.read_bytes()) == 200
                    _wait_projection(postgres, grant.run_uid)
                    mark = None

        push(
            "baseline", "control", 0, 7, Report(ml=(Series(title="Original loss", keys=("loss",)),))
        )
        push(
            "candidate",
            "new",
            0,
            3,
            Report(
                baseline="control", include=(Include(experiment="baseline"),), other_metrics=True
            ),
        )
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
        with urlopen(
            Request(origin + "/experiments/baseline/report", data=b"", headers={"Origin": origin})
        ) as refreshed:
            assert refreshed.status == 200
        assert "Original loss" in _get(origin)
        assert {
            trace.mean[0] for trace in _training(_get(url)).training.series["steps"]["loss"]
        } == {3, 7}
        assert built_at() == built

        push(
            "baseline", "control", 1, 5, Report(ml=(Series(title="Revised loss", keys=("loss",)),))
        )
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
    with _live_server(postgres) as origin:
        token = _claims(origin, run=record.id, attempt="a").sign(KEY)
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


def test_experiment_declaration_redraws_training_runs(postgres: str, tmp_path: Path) -> None:
    source = tmp_path / "tracking"
    captured = datetime.now(UTC)
    with _live_server(postgres) as origin:

        def push_train(seed: int) -> None:
            clock = "steps"
            name = f"coin@{seed}"
            with open_run(
                experiment="lab", run=name, job="coin", seed=seed, clocks=[clock], directory=source
            ) as run:
                run.log({"loss": seed}, **{clock: 1})
            address = f"lab/{name}"
            root = source / address
            token = _claims(origin, run=address, run_uid=_run_uid(root), attempt="a").sign(KEY)
            assert _post(origin, token, "run.json", (root / "run.json").read_bytes()) == 200
            keys = [
                path.relative_to(root).as_posix()
                for path in sorted((root / "metrics").iterdir())
                if run_file(path.relative_to(root).as_posix())
            ]
            for key in (*keys, "outcome.json"):
                assert _post(origin, token, key, (root / key).read_bytes()) == 200
            _wait_projection(postgres, _run_uid(root))

        def siblings() -> list[tuple[int, int, int, str, str]]:
            with psycopg.connect(postgres) as db:
                return db.execute(
                    """SELECT accepted_rev,projection_rev,published_rev,panel_definition,state FROM runs
                       WHERE address IN ('lab/coin@0','lab/coin@1') ORDER BY address"""
                ).fetchall()

        def push_report(title: str, at: datetime) -> None:
            body = (
                ExperimentDeclaration(
                    experiment="lab",
                    declared_at=at,
                    report=Report(ml=(Series(title=title, keys=("loss",)),)),
                )
                .model_dump_json()
                .encode()
            )
            token = _experiment_token(origin, "lab", body)
            assert _post(origin, token, None, body, route="/api/experiments") == 200

        record = RunRecord(id="lab/eval@0", experiment="lab", kind="evaluation")
        eval_token = _claims(origin, run=record.id, run_uid="evaluation").sign(KEY)
        assert _post(origin, eval_token, "run.json", record.model_dump_json().encode()) == 200
        push_report("Original loss", captured)
        push_train(0)
        push_train(1)
        original = siblings()
        assert "Original loss" in _get(origin + "/experiments/lab/report")
        push_report("Revised loss", captured + timedelta(seconds=1))

        def redrawn() -> bool:
            return all(
                new_evidence == old_evidence
                and new_rev == published == old_rev + 1
                and new_panel != old_panel
                and state == "finished"
                for (new_evidence, new_rev, published, new_panel, state), (
                    old_evidence,
                    old_rev,
                    _,
                    old_panel,
                    _,
                ) in zip(siblings(), original, strict=True)
            )

        _wait_for(redrawn)
        for seed in (0, 1):
            uid = _run_uid(source / f"lab/coin@{seed}")
            assert "Revised loss" in _get(origin + f"/runs/{uid}?tab=charts")


def test_default_experiment_card_uses_loss_when_a_counter_is_logged_first(
    postgres: str, tmp_path: Path
) -> None:
    with _live_server(postgres) as origin:
        for name, clock in (("learner", "steps"), ("warmup", "updates")):
            with open_run(experiment="lab", run=name, clocks=[clock], directory=tmp_path) as run:
                run.log({"rl/nonfinite_count": 0}, **{clock: 1})
                if name == "learner":
                    run.log({"rl/loss": 0.25}, **{clock: 2})
            address = f"lab/{name}"
            folder = tmp_path / address
            uid = _run_uid(folder)
            token = _claims(origin, run=address, run_uid=uid).sign(KEY)
            assert _post(origin, token, "run.json", (folder / "run.json").read_bytes()) == 200
            for block in (folder / "metrics").glob("*.blk"):
                key = block.relative_to(folder).as_posix()
                assert _post(origin, token, key, block.read_bytes()) == 200
            _wait_projection(postgres, uid)

        chart = _card_charts(_get(origin + "/"))["lab"]
        assert (chart.kind, chart.title, chart.metric, chart.value, chart.clock) == (
            "training",
            "Losses",
            "rl/loss",
            "0.25",
            "steps",
        )
        assert [trace.owner for trace in chart.series] == ["learner"]
        table = _get(origin + "/experiments/lab")
        assert "rl/loss 0.25" in table
        assert "rl/nonfinite_count 0" not in table


def test_experiment_cards_merge_runs_and_keep_their_chart_when_evaluations_fall_behind(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = Report(
        score=Score(table="plays", value="won", reference=0.5, range=(0, 1)),
        evals=(
            Curve(title="Future ladder", matches=Matches(tournament="future")),
            Curve(title="Score vs heuristic"),
        ),
        ml=(Series(title="Total loss", keys=("loss", "val_loss"), unit="nats"),),
        baseline="large",
        labels={"small": "Small model", "large": "Large model"},
    )
    root = tmp_path.resolve() / "runs"
    matches: list[tuple[Match, int]] = []
    heuristic = pair(tmp_path)[1].model_copy(update={"name": "heuristic"})
    with _live_server(postgres) as origin:

        def token(address: str, uid: str) -> str:
            return _claims(
                origin,
                run=address,
                run_uid=uid,
                attempt="a",
            ).sign(KEY)

        for experiment, job, seed, metrics in (
            ("lab", "large", 0, ("val_loss",)),
            ("lab", "large", 1, ("loss", "val_loss")),
            ("lab", "small", 0, ("loss",)),
            ("lab", "small", 1, ("loss", "val_loss")),
            ("training", "a", 0, ("cost",)),
            ("training", "b", 0, ("loss",)),
            ("training", "c", 0, ("loss",)),
        ):
            address = f"{experiment}/{job}@{seed}"
            with open_run(
                experiment=experiment, run=f"{job}@{seed}", job=job, seed=seed, clocks=["steps"],
                directory=root,
            ) as run:  # fmt: skip
                for step in (1, 2):
                    run.log({key: 3 - step for key in metrics}, steps=step)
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
            assert _post(origin, grant, "run.json", (folder / "run.json").read_bytes()) == 200
            for path in sorted(folder.rglob("*")):
                key = path.relative_to(folder).as_posix()
                if path.is_file() and key != "run.json" and run_file(key):
                    assert _post(origin, grant, key, path.read_bytes()) == 200
            _wait_projection(postgres, _run_uid(folder))

        def declare(report: Report) -> None:
            payload = (
                ExperimentDeclaration(
                    experiment="lab", declared_at=datetime.now(UTC), report=report
                )
                .model_dump_json()
                .encode()
            )
            token = _experiment_token(origin, "lab", payload)
            assert _post(origin, token, None, payload, route="/api/experiments") == 200

        report_url = origin + "/experiments/lab/report"
        reports_url = origin + "/reports"
        home = origin + "/"
        poll = home + "?observe=1"
        status = origin + "/status"
        declare(report)
        _wait_for(lambda: "<td>loss 1 nats</td>" in _get(reports_url))
        training_runs = [("large", "large@1"), ("small", "small@0"), ("small", "small@1")]

        def training_arrived() -> bool:
            chart = _card_charts(_get(home)).get("lab")
            return (
                chart is not None
                and chart.title == "Total loss"
                and [(t.owner, t.run) for t in chart.series] == training_runs
            )

        _wait_for(training_arrived)
        html = _get(home)
        initial = _card_charts(html)
        versions = _card_versions(html)
        assert "Update report" not in html
        chart = initial["lab"]
        assert (chart.kind, chart.title, chart.metric, chart.value) == (
            "training", "Total loss", "loss", "1 nats",
        )  # fmt: skip
        chart = initial["training"]
        assert chart.title == chart.metric == "loss"
        assert [t.run for t in chart.series] == ["b@0", "c@0"]

        scenarios = Scenarios(
            table="plays", version="v1", items=(Scenario(name="opening", category="tactics"),)
        )
        env = Environment(name="duel", files="0" * 64, scenarios=scenarios)
        address = "lab/eval@0"
        matches.extend(
            (
                (matches[0][0].model_copy(update={"index": 1}), 1),
                (matches[-1][0].model_copy(update={"index": 1}), 0),
            )
        )
        with _open_evaluation(env, experiment="lab", run=address, directory=root,
                              matches=[match for match, _ in matches], assigned=False) as evaluation:  # fmt: skip
            for i, (match, won) in enumerate(matches, start=1):
                evaluation.store(match, Result(tables={"plays": [{"item": "opening", "won": won}]}))
                if i in (1, len(matches) - 2, len(matches) - 1):
                    evaluation._seal()
        folder = root / address
        grant = token(address, _run_uid(folder))
        for key in ("run.json", "environment.json"):
            assert _post(origin, grant, key, (folder / key).read_bytes()) == 200
        observation = _get(poll)
        assert observation.count("Update report") == 1
        assert _card_versions(observation) == versions
        assert "Update report" in _get(home)

        first, second, third, last = sorted(folder.glob("blocks/*/block.json"))

        def push_block(index: Path) -> None:
            block = Block.model_validate_json(index.read_bytes())
            objects = {
                file_key(block.name, name): index.with_name(name).read_bytes()
                for name in block.files
            }
            assert (
                _post_block(
                    origin, grant, file_key(block.name, index.name), index.read_bytes(), objects
                )
                == 200
            )

        entered, release = threading.Event(), threading.Event()

        def render_after_pushes(page: Page, *, built: datetime) -> server_reports.ServedReport:
            entered.set()
            assert release.wait(10), "report build was not released"
            return server_reports.render_report(page, built=built)

        log = tmp_path / "sql.log"
        build_offset = log.stat().st_size
        with monkeypatch.context() as paused:
            paused.setattr(postgres_store, "render_report", render_after_pushes)
            try:
                push_block(first)
                assert entered.wait(5)
                observation = _get(poll)
                assert '<a href="/experiments/lab#report">Update report</a>' in observation
                assert _card_versions(observation) == versions
                assert _card_charts(_get(home)) == initial
                push_block(second)
                push_block(third)
                push_block(third)  # Replaying committed evidence is harmless.

                # The training projector can publish while a report is rendering.
                training_address = "training/b@0"
                uid = _run_uid(root / training_address)
                writer = "0123456789ab"
                rows = Builder(("steps",))
                rows.add(time.time_ns() // 1_000_000, {"steps": 3}, {"loss": 0.25})
                assert _post(origin, token(training_address, uid), tail_key(0, writer),
                             encode(rows.columns(writer, 0))) == 200  # fmt: skip
                _wait_projection(postgres, uid)
                training = _card_charts(_get(home))["training"]
                assert training.value == "0.25–1"
                before = _card_versions(_get(poll))
            finally:
                release.set()

        routes = (home, poll, status)

        def current_evaluation() -> bool:
            observation = _get(poll)
            return "Evaluations as of" in observation and "Update report" not in observation

        _wait_for(current_evaluation)
        assert log.read_bytes()[build_offset:].count(b"INSERT INTO reports") == 2
        # The primary curve is pending, so the reports index keeps its training headline.
        assert "<td>loss 1 nats</td>" in _get(reports_url)

        def unexpected_read(*args: object, **kwargs: object) -> None:
            raise AssertionError("Experiment cards must read only their Postgres projection")

        with monkeypatch.context() as reading:
            reading.setattr(duckdb, "connect", unexpected_read)
            reading.setattr(postgres_store._FileBody, "read", unexpected_read)
            html = _get(home)
            updated = _card_charts(html)
            offset = log.stat().st_size
            observation = _get(poll)
            sql = log.read_bytes()[offset:].decode()
            fragment = _get(status)
        assert _observation_version(observation) == _observation_version(html)
        assert "Last push" in observation and "application/json" not in observation
        assert sql.count(": SELECT") == 4
        assert sql.count("card_chart") == sql.count("card_chart IS NOT NULL") == 1
        assert all(blob not in sql for blob in ("html", "run_charts", "run_files"))
        assert "NULL AS headline" in sql
        built = _card_versions(observation)
        assert built == _card_versions(fragment) == _card_versions(html)
        assert built["lab"] != before["lab"] and built["training"] == before["training"]
        assert updated["training"] == training
        chart = updated["lab"]
        assert (chart.kind, chart.title, chart.metric, chart.value, chart.unit, chart.clock) == (
            "evaluation", "Score vs heuristic", "plays.won", "1", "", "steps",
        )  # fmt: skip
        assert chart.range == (0, 1) and chart.reference == 0.5
        assert [(t.owner, t.x, t.mean) for t in chart.series] == [
            ("Large model · 2 runs", [1, 2], [1, 1]),
            ("Small model · 2 runs", [1, 2], [0, 1]),
        ]
        assert chart.baseline == (0,)

        with open_run(experiment="lab", run="new@0", job="new", seed=0, clocks=["steps"],
                      directory=root) as run:  # fmt: skip
            run.log({"loss": 0.5}, steps=1)
        trained = root / "lab/new@0"
        training_grant = token("lab/new@0", _run_uid(trained))
        (metric,) = (trained / "metrics").glob("*.blk")
        for path in (trained / "run.json", metric):
            key = path.relative_to(trained).as_posix()
            assert _post(origin, training_grant, key, path.read_bytes()) == 200
            for url in routes:
                current = _get(url)
                assert "Evaluations as of" in current and "Update report" not in current
                assert _card_versions(current) == built

        _get(report_url)
        current = _get(home)
        built_from_training = _card_versions(current)
        assert built_from_training["lab"] != built["lab"]
        assert _card_charts(current) == updated
        as_of = re.search(r"Evaluations as of <time[^>]+>[^<]+</time>", current)
        assert as_of is not None

        entered.clear()
        release.clear()
        with monkeypatch.context() as paused:
            paused.setattr(postgres_store, "render_report", render_after_pushes)
            try:
                push_block(last)
                assert entered.wait(5)
                for url in routes:
                    stale = _get(url)
                    assert (
                        as_of.group() + ' · <a href="/experiments/lab#report">Update report</a>'
                        in stale
                    )
                    assert _card_versions(stale) == built_from_training
                assert _card_charts(_get(home)) == updated
            finally:
                release.set()
        _wait_for(current_evaluation)
        rebuilt_versions = _card_versions(_get(poll))
        assert rebuilt_versions["lab"] != built_from_training["lab"]
        assert rebuilt_versions["training"] == built_from_training["training"]
        rebuilt_chart = _card_charts(_get(home))["lab"]
        assert rebuilt_chart.value != updated["lab"].value

        declare(report.model_copy(update={"evals": (*report.evals, Scorecard(title="Tactics"))}))
        _wait_for(lambda: "<td>plays.won 0.75–1</td>" in _get(reports_url))
        page = _training(_get(report_url))
        assert list(page.scorecards.items.values()) == [scenarios.items]
        assert len(page.scorecards.matches) == len(matches)
        assert _card_charts(_get(home))["lab"] == rebuilt_chart

        address = "lab/eval@1"
        new_evaluation = RunRecord(id=address, experiment="lab", kind="evaluation")
        new_grant = token(address, "new-evaluation")
        before = _card_versions(_get(poll))
        assert (
            _post(origin, new_grant, "run.json", new_evaluation.model_dump_json().encode()) == 200
        )
        observation = _get(poll)
        assert "Update report" in observation and "Evaluations as of" in observation
        assert _card_versions(observation) == before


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
    with _live_server(postgres) as origin:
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
    with _live_server(postgres) as origin, ExitStack() as lifecycle:
        lifecycle.callback(courier.close_publishers)
        grant = _claims(origin, run=run, attempt="retry")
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
    secret = _create_issuer_key("alice")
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
    with _live_server(postgres) as origin:
        grant = _claims(origin, key=secret, run=run, attempt="a")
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


def test_inline_index_requires_its_tables_and_refreshes_files_independently_of_charts(
    postgres: str,
) -> None:
    address = "lab/games@0"
    with _live_server(postgres) as origin:
        token = _claims(origin, run=address, attempt="a").sign(KEY)
        record = RunRecord(id=address, experiment="lab", kind="evaluation")
        assert _post(origin, token, "run.json", record.model_dump_json().encode()) == 200
        environment = Environment(name="lab", files="0" * 64)
        assert (
            _post(origin, token, "environment.json", environment.model_dump_json().encode()) == 200
        )
        index, body, tables = _block(1)
        (table,) = tables
        run = origin + "/runs/fixture"

        def version(tab: str) -> str:
            return _observation_version(_get(f"{run}?tab={tab}&observe=1"))

        _wait_projection(postgres, "fixture")
        files, charts = version("files"), version("charts")
        assert _post(origin, token, table, b"", length=MAX_FILE_BYTES + 1) == 413
        assert _post(origin, token, index, body) == 409
        assert version("files") == files
        assert _post(origin, token, table, tables[table]) == 200
        assert index not in _get(f"{run}?tab=files")
        assert _post(origin, token, index, body) == 200
        assert _post(origin, token, table, b"other scores") == 409
        files_page = _get(f"{run}?tab=files")
        assert index in files_page and table in files_page
        assert version("files") != files
        assert version("charts") == charts


def _block(written_ns: int) -> tuple[str, bytes, dict[str, bytes]]:
    """The index and table for a one-table block."""
    block = Block(writer="ab", written_ns=written_ns, matches=(), tables=("scores",))
    key = f"blocks/{block.name}/scores.parquet"
    return f"blocks/{block.name}/block.json", block.model_dump_json().encode(), {key: b"scores"}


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
    with _live_server(postgres) as origin, ThreadPoolExecutor(2) as readers:
        grant = _claims(origin, run="lab/job@0", attempt="a")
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


def test_hosted_report_accepts_only_the_issuer_declaration(postgres: str) -> None:
    key = _create_issuer_key("report <owner>")
    with _live_server(postgres) as origin:
        url = origin + "/experiments/lab/report"
        route = "/api/experiments"
        captured = datetime.now(UTC).replace(microsecond=0)
        declaration = ExperimentDeclaration(
            experiment="lab", declared_at=captured, report=Report(baseline="accepted")
        )
        body = declaration.model_dump_json().encode()
        token = _experiment_token(origin, "lab", body, key=key)
        assert _post(origin, token, None, body.replace(b'"lab"', b'"other"'), route=route) == 403
        assert _post(origin, _claims(origin).sign(KEY), None, body, route=route) == 401
        wrong_name = _experiment_token(origin, "other", body, key=key)
        assert _post(origin, wrong_name, None, body, route=route) == 403
        modified = declaration.model_copy(update={"report": Report(baseline="different panels")})
        assert _post(origin, token, None, modified.model_dump_json().encode(), route=route) == 403
        malformed = b'{"report": "python_code"}'
        invalid = _experiment_token(origin, "lab", malformed)
        assert _post(origin, invalid, None, malformed, route=route) == 422
        assert _post(origin, token, "run.json", body) == 401
        with ThreadPoolExecutor(8) as workers:
            pushes = [
                workers.submit(
                    _post,
                    origin,
                    token,
                    None,
                    body,
                    route=route,
                )
                for _ in range(8)
            ]
            assert [push.result() for push in pushes] == [200] * 8
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT experiment,owner FROM experiments").fetchall() == [
                ("lab", "report <owner>")
            ]
            assert db.execute("SELECT count(*) FROM runs").fetchone() == (0,)

        assert main(["server", "key", "revoke", key.kid]) == 0
        assert _post(origin, token, None, body, route=route) == 401
        run_grant = _claims(origin).sign(KEY)
        assert _post(origin, run_grant, "run.json", _DECLARATION.encode()) == 200
        index = _get(origin + "/reports")
        assert "<th>Report from</th>" in index
        assert (
            f'<time datetime="{captured.isoformat()}">{captured:%Y-%m-%d %H:%M:%S UTC}</time>'
            " · report &lt;owner&gt;"
        ) in index
        assert "<th>Owner</th>" in _get(origin + "/experiments/lab/status")
        assert "Owner fixture" in _get(origin + "/runs/fixture")
        assert _training(_get(url)).report.baseline == "accepted"


def test_hosted_report_keeps_the_newest_capture(postgres: str) -> None:
    captured = datetime.now(UTC)
    later_issuer = _create_issuer_key("report editor")
    with _live_server(postgres) as origin:
        url = origin + "/experiments/lab/report"
        assert _post(origin, _claims(origin).sign(KEY), "run.json", _DECLARATION.encode()) == 200

        def push(issuer: IssuerKey, title: str, declared_at: datetime) -> int:
            body = (
                ExperimentDeclaration(
                    experiment="lab", declared_at=declared_at, report=Report(baseline=title)
                )
                .model_dump_json()
                .encode()
            )
            token = _experiment_token(origin, "lab", body, key=issuer)
            return _post(origin, token, None, body, route="/api/experiments")

        assert push(KEY, "current", captured) == 200
        original = _get(url)
        assert _training(original).report.baseline == "current"
        assert push(later_issuer, "late", captured - timedelta(days=1)) == 200
        assert push(later_issuer, "same time", captured) == 200
        assert (
            push(
                later_issuer,
                "too far ahead",
                datetime.now(UTC) + timedelta(seconds=CLOCK_SKEW_SECONDS + 60),
            )
            == 422
        )
        assert _get(url) == original
        assert " · fixture" in _get(origin + "/reports")
        assert push(later_issuer, "updated", captured + timedelta(seconds=1)) == 200
        assert _training(_get(url)).report.baseline == "updated"
        assert push(KEY, "current", captured) == 200
        assert " · report editor" in _get(origin + "/reports")
        with urlopen(Request(url, data=b"", headers={"Origin": origin}), timeout=5) as response:
            assert _training(response.read().decode()).report.baseline == "updated"


def test_report_refresh_requires_the_configured_browser_origin(postgres: str) -> None:
    public = "https://etude.example:443"
    with _live_server(postgres, audience=public) as origin:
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
        closing(ServerStore(postgres)) as store,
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
    with _live_server(postgres, audience=audience) as origin:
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
        _live_server(postgres, audience=audience, request_limit=1) as origin,
        ThreadPoolExecutor(1) as client,
    ):
        token = _claims(audience).sign(KEY)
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
    with _live_server(postgres, request_timeout=0.5) as origin:
        address = urlsplit(origin)
        assert address.hostname is not None
        token = _claims(origin).sign(KEY)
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
    with _live_server(postgres) as origin:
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
    with _live_server(postgres) as origin:
        for fault, code in (
            (ValueError("invalid card"), 500),
            (StorageUnavailable("offline"), 503),
        ):
            with pytest.raises(HTTPError) as failed:
                _get(origin + "/")
            with failed.value as response:
                assert response.code == code and str(fault) in response.read().decode()


def test_server_commands_refuse_a_preview_schema_revision(
    postgres: str, capsys: pytest.CaptureFixture[str]
) -> None:
    # Alembic can resolve a partial revision as current.
    for revision in ("initial_server_ordered_reports", "initial_experiment_reports"):
        with psycopg.connect(postgres) as db:
            db.execute("UPDATE alembic_version SET version_num=%s", (revision,))
        for command in (
            ["run"],
            ["upgrade"],
            ["key", "create", "--owner", "alice"],
            ["key", "list"],
        ):
            assert main(["server", *command]) == 1
            assert "create a fresh database" in capsys.readouterr().err


def test_server_commands_require_upgrade_before_using_local_postgres(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    for variable in (
        "ETUDE_SERVER_DATABASE_URL",
        "ETUDE_SERVER_URL",
        "ETUDE_SERVER_ENCRYPTION_KEY",
    ):
        monkeypatch.delenv(variable, raising=False)
    for command in (
        ["run"],
        ["key", "create", "--owner", "alice"],
        ["key", "list"],
        ["key", "revoke", KEY.kid],
        ["token", "create", "--owner", "alice"],
        ["token", "list"],
        ["encryption-key", "rewrap"],
    ):
        assert main(["server", *command]) == 1
        assert (
            "set ETUDE_SERVER_DATABASE_URL, or run etude server upgrade to create a local database"
            in capsys.readouterr().err
        )
    assert not home.exists()


def test_server_upgrade_refuses_an_unquoted_local_postgres_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "with spaces"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.delenv("ETUDE_SERVER_DATABASE_URL", raising=False)
    assert main(["server", "upgrade"]) == 1
    error = capsys.readouterr().err
    assert str(home / "postgres") in error and "ETUDE_SERVER_DATABASE_URL" in error
    assert not home.exists()


def test_local_postgres_serves_and_releases_the_database_after_the_last_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # A real hosted listener and separate CLI client must share one postmaster.
    data = tmp_path / "postgres"
    postmaster = data / "postmaster.pid"
    (tmp_path / "server").write_text("alice@controller.example")
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    for variable in ("ETUDE_SERVER_DATABASE_URL", "ETUDE_CONTROLLER_LOCAL"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("ETUDE_SERVER_URL", "https://etude.example")
    old = generate_encryption_key()
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", old)

    assert main(["server", "upgrade"]) == 0
    assert f"created local Postgres at {data}" in capsys.readouterr().out
    assert selected() == "alice@controller.example"
    assert not postmaster.exists()
    assert main(["server", "key", "create", "--owner", "alice"]) == 0
    first = IssuerKey.parse(capsys.readouterr().out.strip())
    assert not postmaster.exists()

    with _server(tmp_path, host="0.0.0.0", local_database=data) as origin:
        pid, _, _, port, socket_dir, tcp_host, *_ = postmaster.read_text().splitlines()
        assert not tcp_host
        socket = Path(socket_dir) / f".s.PGSQL.{port}"
        assert stat.S_IMODE(socket.stat().st_mode) == 0o700

        assert main(["server", "key", "create", "--owner", "bob"]) == 0
        second = IssuerKey.parse(capsys.readouterr().out.strip())
        assert main(["server", "token", "create", "--owner", "alice"]) == 0
        assert capsys.readouterr().out.startswith("etudejoin_")
        assert main(["server", "token", "list"]) == 0
        assert "unused" in capsys.readouterr().out
        assert postmaster.read_text().splitlines()[0] == pid
        assert _get(origin + "/healthz") == "ok"
    assert not postmaster.exists()
    assert not socket.exists()

    new = generate_encryption_key()
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", f"{new},{old}")
    assert main(["server", "encryption-key", "rewrap"]) == 0
    assert "Rewrapped 2 active issuer keys." in capsys.readouterr().out
    assert main(["server", "key", "revoke", first.kid]) == 0
    assert main(["server", "key", "list"]) == 0
    listed = capsys.readouterr().out
    assert f"{first.kid}  alice  operator  —  revoked" in listed
    assert f"{second.kid}  bob  operator  —  active" in listed
    assert not postmaster.exists()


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
        grant = _claims(origin)
        run = b'{"id":"lab/coin@0","experiment":"lab","kind":"training"}'
        assert _post(origin, grant.sign(KEY), "run.json", run) == 403
        granted = grant.model_copy(update={"origin": configured})
        assert _post(origin, granted.sign(KEY), "run.json", run) == 200


def _create_issuer_key(owner: str) -> IssuerKey:
    key = IssuerKey.generate()
    create_key(os.environ["ETUDE_SERVER_DATABASE_URL"], key, owner=owner)
    return key


def test_server_key_creation_prints_the_issuer_key_once(
    postgres: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["server", "encryption-key", "generate"]) == 0
    encryption_key = capsys.readouterr().out.strip()
    assert encryption_key.startswith("etudeenc_")
    assert len(decode_base64url(encryption_key.removeprefix("etudeenc_"))) == 32
    # The fixture's issuer key is wrapped under the original encryption key.
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", encryption_key)
    assert encryption_key not in sanitize(encryption_key)
    with psycopg.connect(postgres) as db:
        db.execute("DELETE FROM issuer_keys WHERE key_id=%s", (KEY.kid,))

    assert main(["server", "key", "create", "--owner", "alice"]) == 0
    created = capsys.readouterr()
    key = IssuerKey.parse(created.out.strip())
    assert not created.err
    assert main(["server", "key", "list"]) == 0
    listed = capsys.readouterr().out
    assert f"{key.kid}  alice  operator  —  active" in listed and key.text() not in listed

    binaries = Path(str(distribution("pgserver").locate_file("pgserver/pginstall/bin")))
    dump = subprocess.run(
        [binaries / "pg_dump", "--data-only", "--table=issuer_keys", postgres],
        check=True,
        capture_output=True,
    ).stdout
    assert key.kid.encode() in dump
    assert all(
        value not in dump
        for value in (key.secret, key.secret.hex().encode(), encode_base64url(key.secret).encode())
    )
    with _live_server(postgres) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", key.text())
        signer = ServerSigner.configured()
        assert signer is not None and signer.key == key
        token = _claims(origin, key=signer.key).sign(signer.key)
        payload, signature = token.split(".")
        claims = json.loads(decode_base64url(payload))
        assert claims["v"] == 1 and "alg" not in claims
        assert decode_base64url(signature) == hmac.digest(key.secret, payload.encode(), "sha384")
        assert _post(origin, token, "run.json", _DECLARATION.encode()) == 200


@pytest.mark.parametrize(
    "value",
    [
        encode_base64url(bytes(32)),
        "etudeenc_" + encode_base64url(bytes(31)),
        "etudeenc_!",
        generate_encryption_key() + ",",
        generate_encryption_key() + ",etudeenc_!",
    ],
    ids=["unprefixed", "wrong-length", "invalid-encoding", "empty-tail", "invalid-tail"],
)
def test_server_rejects_malformed_encryption_keys_before_connecting(
    value: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", value)
    for command in (["run"], ["key", "create", "--owner", "alice"], ["encryption-key", "rewrap"]):
        assert main(["server", *command, "--database-url", "postgresql://127.0.0.1/db"]) == 1
        rejected = capsys.readouterr()
        assert "set ETUDE_SERVER_ENCRYPTION_KEY" in rejected.err
        assert not rejected.out


@pytest.mark.parametrize("has_issuer_keys", [False, True], ids=["new-server", "existing-server"])
def test_missing_encryption_key_guidance(
    has_issuer_keys: bool,
    postgres_database: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["server", "upgrade"]) == 0
    if has_issuer_keys:
        create_key(postgres_database, KEY, owner="fixture")
    monkeypatch.delenv("ETUDE_SERVER_ENCRYPTION_KEY")

    for command in (["run"], ["key", "create", "--owner", "alice"], ["encryption-key", "rewrap"]):
        assert main(["server", *command]) == 1
        rejected = capsys.readouterr()
        assert "set ETUDE_SERVER_ENCRYPTION_KEY" in rejected.err and not rejected.out
        if has_issuer_keys:
            assert "this server's encryption key" in rejected.err
            assert "A newly generated key cannot read existing issuer keys" in rejected.err
            assert "encryption-key generate" not in rejected.err
        else:
            assert "etude server encryption-key generate" in rejected.err


def test_server_sanitizes_keys_and_join_tokens_outside_the_environment() -> None:
    key = IssuerKey.generate()
    encryption_keys = ",".join(generate_encryption_key() for _ in range(2))
    join_token = "etudejoin_" + encode_base64url(os.urandom(48))
    assert sanitize(f"values {key.text()} {encryption_keys} {join_token}") == (
        f"values {key.kid}:[redacted] [redacted],[redacted] [redacted]"
    )


@pytest.mark.parametrize("change", ["encryption_key", "owner", "key_id", "role", "machine_pin"])
def test_server_refuses_to_start_with_an_active_key_it_cannot_unwrap(
    change: str,
    postgres: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def listen(server: EtudeServer) -> None:
        pytest.fail("the server listened with an unreadable active key")

    monkeypatch.setattr(server_http, "serve", listen)
    if change == "encryption_key":
        monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    elif change == "machine_pin":
        key = IssuerKey.generate()
        create_key(postgres, key, owner="fixture", role="machine", machine_name="mini")
        with psycopg.connect(postgres) as db:
            db.execute("UPDATE issuer_keys SET machine_name='other' WHERE key_id=%s", (key.kid,))
    else:
        with psycopg.connect(postgres) as db:
            if change == "owner":
                db.execute("UPDATE issuer_keys SET owner='other' WHERE key_id=%s", (KEY.kid,))
            elif change == "role":
                db.execute("UPDATE issuer_keys SET role='attempt' WHERE key_id=%s", (KEY.kid,))
            else:
                db.execute(
                    "UPDATE issuer_keys SET key_id=%s WHERE key_id=%s",
                    (IssuerKey.generate().kid, KEY.kid),
                )
    _create_issuer_key("other")
    capsys.readouterr()
    assert main(["server", "run", "--port", "0"]) == 1
    rejected = capsys.readouterr()
    assert "could not unwrap issuer key. Check ETUDE_SERVER_ENCRYPTION_KEY" in rejected.err
    assert not rejected.out


def test_server_starts_without_unwrapping_revoked_keys(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "key", "revoke", KEY.kid]) == 0
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    active = _create_issuer_key("fixture")
    with _live_server(postgres) as origin:
        assert _post(origin, _claims(origin).sign(KEY), "run.json", _DECLARATION.encode()) == 401
        grant = _claims(origin, key=active).sign(active)
        assert _post(origin, grant, "run.json", _DECLARATION.encode()) == 200


def test_server_rewrap_is_atomic_and_skips_revoked_keys(
    postgres: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Sort the unreadable row after the readable row so a partial rotation would change evidence.
    unreadable = IssuerKey("etudekey_" + "f" * 32, os.urandom(48))
    old = os.environ["ETUDE_SERVER_ENCRYPTION_KEY"]
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    create_key(postgres, unreadable, owner="unknown wrapping key")
    new = generate_encryption_key()
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", f"{new},{old}")
    with psycopg.connect(postgres) as db:
        query = "SELECT key_id,wrapped_key FROM issuer_keys ORDER BY key_id"
        before: dict[str, bytes] = dict(db.execute(query).fetchall())
        assert main(["server", "encryption-key", "rewrap"]) == 1
        rejected = capsys.readouterr()
        assert unreadable.kid in rejected.err and not rejected.out
        assert dict(db.execute(query).fetchall()) == before

        late = _create_issuer_key("created during rotation")
        assert main(["server", "key", "revoke", unreadable.kid]) == 0
        assert main(["server", "encryption-key", "rewrap"]) == 0
        assert "Rewrapped 2 active issuer keys." in capsys.readouterr().out
        after: dict[str, bytes] = dict(db.execute(query).fetchall())
        assert after[unreadable.kid] == before[unreadable.kid]
        assert after[KEY.kid] != before[KEY.kid]

    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", new)
    with _live_server(postgres) as origin:
        for uid, key in (("original", KEY), ("created-during-rotation", late)):
            token = _claims(origin, key=key, run_uid=uid).sign(key)
            assert _post(origin, token, "run.json", _DECLARATION.encode()) == 200


_DECLARATION = RunRecord(id="lab/coin@0", experiment="lab", kind="training").model_dump_json()


def test_portable_files_accept_additions_and_grants_require_known_claims(postgres: str) -> None:
    with _live_server(postgres) as origin:
        grant = _claims(origin)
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
            payload = encode_base64url(json.dumps(invalid).encode())
            signed = payload + "." + encode_base64url(KEY.sign(payload.encode()))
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
    rotated, other = _create_issuer_key("fixture"), _create_issuer_key("other")
    with _live_server(postgres) as origin:
        declaration = _DECLARATION.encode()
        assert _post(origin, _claims(origin).sign(KEY), "run.json", declaration) == 200
        # A valid issuer cannot take over another owner's run, even as a newer attempt.
        hijack = _claims(origin, key=other, attempt="hijack", attempt_number=9)
        assert _post(origin, hijack.sign(other), "run.json", declaration) == 403
        # A rotated key of the same owner continues the run.
        second = _claims(origin, key=rotated, attempt="second", attempt_number=2)
        assert _post(origin, second.sign(rotated), "run.json", declaration) == 200
        # The other owner's own runs are unaffected.
        own = _claims(origin, key=other, run="lab/coin@1", run_uid="other")
        record = RunRecord(id="lab/coin@1", experiment="lab", kind="training")
        assert _post(origin, own.sign(other), "run.json", record.model_dump_json().encode()) == 200
    with psycopg.connect(postgres) as db:
        owners: dict[str, str] = dict(db.execute("SELECT uid,owner FROM runs").fetchall())
        attempts = db.execute("SELECT run_uid,attempt_id FROM attempts ORDER BY 1,2").fetchall()
    assert owners == {"fixture": "fixture", "other": "other"}
    assert attempts == [("fixture", "first"), ("fixture", "second"), ("other", "first")]


def test_server_checks_grant_audience_and_lifetime(postgres: str) -> None:
    declaration = _DECLARATION.encode()
    public = "https://etude.example"
    # Behind a loopback reverse proxy, the pinned public origin is the only audience.
    with _live_server(postgres, audience=public) as origin:
        assert _post(origin, _claims(origin).sign(KEY), "run.json", declaration) == 403
        assert _post(origin, _claims(public).sign(KEY), "run.json", declaration) == 200
    now = int(time.time())
    with _live_server(postgres) as origin:
        # An unpinned loopback server accepts only loopback audiences.
        assert _post(origin, _claims(public).sign(KEY), "run.json", declaration) == 403
        for refused in (
            {"exp": now - 1},
            {"iat": now - 60, "exp": now - 60 + MAX_GRANT_SECONDS + 1},
            {"iat": now + 3600, "exp": now + 7200},
        ):
            grant = _claims(origin).model_copy(update=refused)
            assert _post(origin, grant.sign(KEY), "run.json", declaration) == 403, refused
        forged = _claims(origin, run_uid="forged").sign(KEY).split(".")[0]
        valid = _claims(origin).sign(KEY)
        assert _post(origin, forged + "." + valid.split(".")[1], "run.json", declaration) == 401
        unknown = IssuerKey.generate()
        assert (
            _post(origin, _claims(origin, key=unknown).sign(unknown), "run.json", declaration)
            == 401
        )
        assert _post(origin, valid, "run.json", declaration) == 200
    with closing(ServerStore(postgres)) as store:
        for audience in (None, "http://127.0.0.1:8765"):
            with pytest.raises(ValueError, match="ETUDE_SERVER_URL"):
                EtudeServer(("0.0.0.0", 0), store, audience, request_timeout=10, request_limit=8)


def test_revocation_applies_at_once_on_every_server(postgres: str, tmp_path: Path) -> None:
    key = _create_issuer_key("lab")
    declaration = _DECLARATION.encode()
    with _live_server(postgres) as first, _live_server(postgres) as second:
        token = _claims(first, key=key).sign(key)
        assert _post(first, token, "run.json", declaration) == 200
        assert _post(second, _claims(second, key=key).sign(key), "run.json", declaration) == 200
        assert main(["server", "key", "revoke", key.kid]) == 0
        assert _post(first, token, "run.json", declaration) == 401
        assert _post(second, _claims(second, key=key).sign(key), "run.json", declaration) == 401


def test_unknown_keys_refresh_issuer_keys_once_per_interval(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tick = 10.0
    monkeypatch.setattr(postgres_store, "time", SimpleNamespace(monotonic=lambda: tick))
    log = tmp_path / "sql.log"
    mark = log.stat().st_size
    with closing(ServerStore(postgres)) as store:
        assert store.issuer_key(KEY.kid) == KEY
        assert all(store.issuer_key(IssuerKey.generate().kid) is None for _ in range(20))
        late = _create_issuer_key("late")
        # The new key becomes visible after the cache refresh interval.
        assert store.issuer_key(late.kid) is None
        reads = log.read_bytes()[mark:].decode().count("FROM issuer_keys WHERE revoked_at")
        assert reads == 1
        tick += 5
        assert store.issuer_key(late.kid) == late
        assert log.read_bytes()[mark:].decode().count("FROM issuer_keys WHERE revoked_at") == 2


def test_push_reports_a_failed_issuer_key_refresh(
    postgres: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    tick = 10.0
    monkeypatch.setattr(postgres_store, "time", SimpleNamespace(monotonic=lambda: tick))
    with _live_server(postgres) as origin:
        monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
        unreadable = _create_issuer_key("other")
        tick += 5
        target = ServerGrantTarget(
            origin=origin,
            token=_claims(origin, key=unreadable).sign(unreadable),
            context=AttemptContext(
                machine="local",
                hardware=None,
                max_attempts=None,
                until=None,
                source=None,
                config=None,
            ),
        )
        with pytest.raises(
            OSError, match=r"could not load issuer keys \(HTTP 503\)\. Check the server logs\."
        ):
            post_file(target, "run.json", _DECLARATION.encode(), datetime.now(UTC))
        assert "Check ETUDE_SERVER_ENCRYPTION_KEY" in capsys.readouterr().err
        assert _post(origin, _claims(origin).sign(KEY), "run.json", _DECLARATION.encode()) == 200


@pytest.mark.parametrize("numbered", [True, False], ids=["controller", "local"])
def test_run_pages_follow_the_active_attempt_and_its_stored_outcome(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, numbered: bool
) -> None:
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    with _server(tmp_path) as origin:
        run = origin + "/runs/fixture"
        charts = run + "?tab=charts"
        table = origin + "/experiments/lab/status"
        grant = _claims(origin, attempt_number=1 if numbered else None)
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

    def paused(db: psycopg.Connection, experiment: str) -> Report:
        projections.append(experiment)
        if len(projections) == 1:
            started.set()
            assert release.wait(5)
        return panels(db, experiment)

    def chart(storage: Storage, data: RunData, report: Report, clock: str) -> RunCharts:
        chart_files.extend(storage.keys(""))
        return run_chart_data(storage, data, report, clock)

    with _live_server(postgres) as origin:
        first = _claims(origin, run_uid="coin")
        token = first.sign(KEY)
        assert _post(origin, token, "run.json", record) == 200
        _wait_projection(postgres, first.run_uid)
        monkeypatch.setattr(ServerStore, "_panels", staticmethod(paused))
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
        return _claims(
            origin,
            run=address,
            run_uid=_run_uid(root),
            attempt_number=attempt,
            attempt=str(attempt),
        ).sign(KEY)

    def published() -> int:
        with psycopg.connect(postgres) as db:
            row = db.execute("SELECT published_rev FROM runs WHERE address=%s", (address,))
            return int((row.fetchone() or (0,))[0])

    sql_log = tmp_path / "sql.log"
    with _live_server(postgres) as origin:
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

    with _live_server(postgres) as origin:
        grant = _claims(origin, run=address, run_uid=uid, attempt="a2", attempt_number=2)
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
    with _live_server(postgres) as origin, psycopg.connect(postgres) as db:
        grant = _claims(origin, run=address, run_uid=uid, attempt="one")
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
    with _live_server(postgres) as origin:
        token = _claims(origin, run=record.id, run_uid=uid, attempt_number=2, attempt="b").sign(KEY)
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
    with _live_server(postgres) as origin:
        grant = _claims(origin, run=child.id, attempt="a")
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
            grant = AttemptGrant.verify(token, {KEY.kid: KEY}.get, origin)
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
            assert main(["push", "run", address]) == 0
            assert main(["push", "run", address, "--root", str(source.root / address)]) == 0
            assert main(["push", "run", address, "--root", str(tmp_path)]) == 1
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
        assert AttemptGrant.verify(grant.token, {KEY.kid: KEY}.get, origin).run == run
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
    with closing(b.store), _live_server(postgres) as origin:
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
        grant = _claims(origin, run=run, run_uid=uid, attempt=attempt.id, repair=True)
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
    old = AttemptGrant.verify(old_target.token, {KEY.kid: KEY}.get, origin)
    shutil.rmtree(worker_root)
    assert not worker_root.exists()
    prefix = f"etude/t/{run}/"
    receipt_key = f"attempts/{attempt.id}.json"
    receipt = AttemptRecord.model_validate_json(c.storage.objects[prefix + receipt_key])
    assert receipt.exited is not None and receipt.delivered
    uri = f"s3://journals/{prefix.rstrip('/')}"
    with mock_aws(), _live_server(postgres) as origin, psycopg.connect(postgres) as db:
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
        command = ["push", "run", run, "--timeout", "10"]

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
        assert main([*command, "--root", "s3://other-bucket/other-run"]) == 1
        assert uri in capsys.readouterr().err
        assert (counted.list_pages, counted.requests) == (2, requests)
        assert db.execute(result).fetchone() == facts
        assert main([*command, "--root", uri + "/"]) == 0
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

        # A job without tracking can still send its ledger exit.
        db.execute("DELETE FROM runs WHERE uid=%s", (uid,))
        db.commit()
        source.delete("run.json")
        listings, requests = counted.list_pages, counted.requests
        assert main(command) == 0
        assert (counted.list_pages, counted.requests) == (listings, requests + 1)
        assert db.execute("SELECT key FROM run_files").fetchall() == []
        assert db.execute("SELECT experiment FROM experiments").fetchall() == []
        assert db.execute(
            "SELECT number,producer_seq,controller_exit->>'outcome' FROM attempts"
        ).fetchall() == [(1, 0, "lost")]

        db.execute("DELETE FROM runs WHERE uid=%s", (uid,))
        db.commit()
        # A numbered controller exit can be the first evidence.
        assert _post(origin, repair.sign(KEY), None, exit_body, route="/api/attempts/exit") == 200
        assert db.execute("SELECT state FROM runs").fetchone() == ("lost",)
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
    with _live_server(postgres) as origin, psycopg.connect(postgres) as db:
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
    with _live_server(postgres) as origin:
        for attempt in ("initial", "kept"):
            run = f"lab/{attempt}@0"
            work = _work(run, attempt, "true")
            grant = _claims(origin, run=run, run_uid=attempt, attempt=attempt)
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


def test_group_results_and_pushed_report_survive_restart(
    postgres: str, tmp_path: Path, command_python: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    probe = tmp_path / "offline"
    probe.mkdir()
    (probe / "sitecustomize.py").write_text("""
import sys

def offline(event: str, args: tuple[object, ...]) -> None:
    if event in ("sqlite3.connect", "socket.connect", "subprocess.Popen"):
        raise RuntimeError("hosted reports must use Postgres evidence")
    if event == "import" and args[0] == "boto3":
        raise RuntimeError("hosted reports must start without a bucket client")

sys.addaudithook(offline)
""")
    file = tmp_path / "grouped.py"
    declaration = """from etude.report import Report, Score, Series

def report() -> Report:
    return Report(score=Score(table="scores",value="score"),baseline="first",
                  ml=(Series(title="Progress",keys=("first",)),))
"""
    file.write_text(declaration)
    captured = capture_experiment(read_experiment(file), None, experiment="grouped")
    file.unlink()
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
    with _server(probe) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        (address,) = scheduler.launch(request, declaration=captured)
        (status,) = scheduler.wait(address, every=0.05, timeout=45)
        assert status.outcome == "succeeded"
        (attempt,) = scheduler.attempts(address)
        private = host / "sessions" / attempt.session / ".server" / (attempt.id + ".json")
        target = ServerGrantTarget.model_validate_json(private.read_bytes())
        token = target.token
        grant = AttemptGrant.verify(token, {KEY.kid: KEY}.get, origin)
        assert set(json.loads(private.read_bytes())) == {"origin", "token", "context"}
        assert set(json.loads(decode_base64url(token.split(".")[0]))) == {
            "v",
            "kid",
            "origin",
            "iat",
            "exp",
            "run",
            "run_uid",
            "attempt",
            "attempt_number",
        }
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
        page = _training(_get(origin + report))
        assert page.report.baseline == "first" and any(cell.value == 7 for cell in page.cells)
        assert "Eval only" in _get(origin + "/reports")
        root = host / "track" / address
        assert all(
            key.relative_to(root).as_posix()
            in _get(origin + "/runs/" + grant.run_uid + "?tab=files")
            for key in root.rglob("*.parquet")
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
    with _server(probe) as origin:
        restored = _training(_get(origin + report))
        assert restored.report.baseline == "first" and any(
            cell.value == 7 for cell in restored.cells
        )


@pytest.mark.parametrize("command", ["train", "run", "eval"])
def test_local_cli_publishes_to_postgres(
    command: str,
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
    recipe = tmp_path / f"{experiment}.py"
    recipe.write_text(
        """
import os

from pydantic import BaseModel

from etude import EvalJob, ExperimentState, track
from etude.eval.match import environment
from etude.eval.records import Code, Match, RoundRobin
from etude.eval.result import Tables
from etude.report import Report, Score, Series

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    assert not any(name.startswith("ETUDE_SERVER_") for name in os.environ)
    with track(config=config, clocks=["steps"], strict=True) as run:
        run.log({"loss": 2.0}, steps=1)

def play(match: Match) -> Tables:
    assert not any(name.startswith("ETUDE_SERVER_") for name in os.environ)
    return {"scores": [{"seat": 0, "score": 7}]}

def report() -> Report:
    return Report(
        score=Score(table="scores", value="score"),
        ml=(Series(title="Authored loss", keys=("loss",)),),
    )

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
    with monkeypatch.context() as without_s3, _live_server(postgres) as origin:
        without_s3.setitem(sys.modules, "boto3", None)
        monkeypatch.setenv("ETUDE_MACHINE", "owned-mini")
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        args = [command, str(recipe), "--source", str(source)]
        if command == "train":
            args.append("--json")
        assert main(args) == 0
        capture = capsys.readouterr()
        recipe.unlink()
        report_url = f"{origin}/experiments/{experiment}/report"
        page = _training(_get(report_url))
        assert page.origin == f"{recipe.name}:report"
        assert page.report.ml == (Series(title="Authored loss", keys=("loss",)),)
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
            with db.cursor(row_factory=dict_row) as cursor:
                saved = cursor.execute(
                    "SELECT experiment,declared_at,report,origin,tournaments FROM experiments WHERE experiment=%s",
                    (experiment,),
                ).fetchone()
            assert saved
            declaration = ExperimentDeclaration.model_validate(saved)
            assert [each.definition.name for each in declaration.tournaments] == ["comparison"]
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
                assert observation.context.machine == "owned-mini"
                assert observation.console is None
                assert KEY.text() not in json.dumps(body)
                link = f"{origin}/runs/{uid}"
                assert (
                    f"server: {link}"
                    in (capture.err if command == "train" else capture.out).splitlines()
                )
                if kind != "evaluation":
                    writers = {
                        RunWriter.model_validate_json(path.read_bytes()).host
                        for path in (source / address / "metrics").glob("*.json")
                        if writer_name(f"metrics/{path.name}") is not None
                    }
                    assert writers == {"owned-mini"}
                    assert observation.clocks["steps"] == 1
                    _wait_projection(postgres, uid)
                    chart = _get(f"{link}?tab=charts")
                    assert _training(chart).training.series["steps"]["loss"][0].mean == [2.0]
                else:
                    assert (
                        observation.tally and observation.tally.done == observation.tally.total == 1
                    )
                    received = db.execute(
                        "SELECT key FROM run_files WHERE run_uid=%s AND right(key,8)='.parquet'",
                        (uid,),
                    ).fetchone()
                    assert received is not None
                    key = received[0]
                    assert (source / address / key).is_file()
                    report = f"{origin}/experiments/{experiment}/report"
                    assert _training(_get(report)).cells
                    files = _get(f"{link}?tab=files")
                    assert key in files and "outcome.json" in files
                    if command == "eval":
                        db.execute("DELETE FROM runs WHERE uid=%s", (uid,))
                        db.commit()
                        assert push_run(root=source / address) == uid
                        _wait_projection(postgres, uid)
                        assert db.execute(
                            """SELECT state,number,producer_seq FROM runs
                               JOIN attempts ON attempts.run_uid=runs.uid WHERE uid=%s""",
                            (uid,),
                        ).fetchone() == ("finished", 1, 0)
                        assert key in _get(f"{link}?tab=files")
                        assert _training(_get(report)).cells


def test_queued_report_uses_the_declaration_from_submission(
    postgres: str, tmp_path: Path, command_python: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = tmp_path / "host"
    host.mkdir()
    scheduler = local(host)
    monkeypatch.setattr("etude.launch.client._client", lambda: scheduler)
    monkeypatch.setattr("tests.launch.tasks.RUNTIME", Runtime(python=command_python))
    monkeypatch.setenv("ETUDE_HOME", str(host))
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    source = host / "track"
    train = tmp_path / "train.py"
    train.write_text("""from etude import track
with track(clocks=["steps"]) as run:
    run.log({"loss": 3}, steps=1)
""")
    command = shlex.join([command_python, str(train)])
    declaration = """from etude import TrainingJob
from etude.report import Report, Series
from tests.launch.tasks import Command, RUNTIME, train_command

def training_jobs() -> TrainingJob:
    return TrainingJob(name="base", train=train_command, config=Command(command=%r),
                       max_hours=0.05, repo=None, runtime=RUNTIME, seeds=(0, 1))

def report() -> Report:
    return Report(ml=(Series(title=%r, keys=("loss",)),))
"""
    recipe = tmp_path / "queued.py"
    with _live_server(postgres) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        url = origin + "/experiments/queued/report"
        for seed, title in enumerate(("Original title", "Revised title")):
            recipe.write_text(declaration % (command, title))
            assert main(["queue", str(recipe), "--source", str(source), "--seed", str(seed)]) == 0
            recipe.unlink()
            address = f"queued/base@{seed}"
            (status,) = scheduler.wait(address, every=0.05, timeout=30)
            assert status.outcome == "succeeded", job_text(
                scheduler.logs(refresh=True, run=address)
            )
            assert _training(_get(url)).report.ml == (Series(title=title, keys=("loss",)),)
        mark = (tmp_path / "sql.log").stat().st_size
        recipe.write_text(declaration % (command, "Edited after completion"))
        assert push_experiment(file=recipe, timeout=10) == "queued"
        assert _training(_get(url)).report.ml == (
            Series(title="Edited after completion", keys=("loss",)),
        )
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT count(*) FROM runs WHERE experiment='queued'").fetchone() == (
                2,
            )
            assert db.execute("SELECT count(*) FROM attempts").fetchone() == (2,)
        assert push_run("queued/base@1") == scheduler.record("queued/base@1").uid
        assert _training(_get(url)).report.ml == (
            Series(title="Edited after completion", keys=("loss",)),
        )
        assert (tmp_path / "sql.log").read_bytes()[mark:].count(b"INSERT INTO experiments(") == 1


def test_controller_retries_queued_experiment_independently_of_attempts(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = tmp_path / "controller"
    host.mkdir()
    scheduler = local(host)
    db = launcher_file(host)
    monkeypatch.setattr("etude.launch.client._client", lambda: scheduler)
    monkeypatch.setenv("ETUDE_HOME", str(host))
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    recipe = tmp_path / "pending.py"
    recipe.write_text("""from etude import TrainingJob
from etude.report import Report
from tests.launch.tasks import Command, train_command

def training_jobs() -> TrainingJob:
    return TrainingJob(name="base", train=train_command, config=Command(command="true"),
                       max_hours=1, repo=None)

def report() -> Report:
    return Report(baseline="pending panel")
""")
    scheduler.add_pool(Pool(name="waiting"))

    def pushed_at() -> str | None:
        with closing(sqlite3.connect(db)) as store:
            row = store.execute(
                "SELECT pushed_at FROM experiment_declarations WHERE experiment='pending'"
            ).fetchone()
        assert row is not None
        value = row[0]
        assert value is None or isinstance(value, str)
        return value

    source = tmp_path / "runs"
    source.mkdir()
    with socket.socket() as offline:
        offline.bind(("127.0.0.1", 0))
        monkeypatch.setenv("ETUDE_SERVER_URL", f"http://127.0.0.1:{offline.getsockname()[1]}")
        assert main(["queue", str(recipe), "--source", str(source), "--pool", "waiting"]) == 0
        assert pushed_at() is None
        with closing(sqlite3.connect(db)) as ledger:
            failed_pushes = """SELECT count(*) FROM diagnostics
                               WHERE json_extract(body,'$.message') LIKE 'could not push experiment pending%'"""
            assert ledger.execute(failed_pushes).fetchone() == (0,)
            scheduler.tick()
            assert pushed_at() is None
            assert ledger.execute(failed_pushes).fetchone() == (1,)
    recipe.unlink()
    assert scheduler.attempts("pending/base@0") == ()
    mark = (tmp_path / "sql.log").stat().st_size
    with _live_server(postgres) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        scheduler.tick()
        assert pushed_at() is not None
        scheduler.tick()
        with psycopg.connect(postgres) as server:
            assert server.execute("SELECT report->>'baseline' FROM experiments").fetchall() == [
                ("pending panel",)
            ]
            assert server.execute("SELECT count(*) FROM attempts").fetchone() == (0,)
    assert (tmp_path / "sql.log").read_bytes()[mark:].count(b"INSERT INTO experiments(") == 1


def test_local_training_continues_when_declaration_push_is_offline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    source = tmp_path / "runs"
    recipe = tmp_path / "offline_train.py"
    recipe.write_text("""from pydantic import BaseModel
from etude import track
from etude.report import Report

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    with track(config=config, clocks=["steps"]) as run:
        run.log({"loss": 1.0}, steps=1)

def report() -> Report:
    return Report(baseline="offline")
""")
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    with socket.socket() as offline:
        offline.bind(("127.0.0.1", 0))
        monkeypatch.setenv("ETUDE_SERVER_URL", f"http://127.0.0.1:{offline.getsockname()[1]}")
        assert main(["train", str(recipe), "--source", str(source), "--json"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out)["outcome"] == "finished"
    (warning,) = [
        line for line in output.err.splitlines() if "could not push experiment declaration" in line
    ]
    assert f"etude push experiment {recipe}" in warning
    assert (source / "offline_train" / "outcome.json").is_file()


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

    with _live_server(postgres) as origin:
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

    with _live_server(postgres) as origin:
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
            grant = _claims(origin, run=address, run_uid=uid, attempt="a")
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
            assert _post_block(origin, token, key, index.read_bytes(), objects) == 200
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
        with ConnectionPool(postgres, open=False) as connections:
            with connections.connection() as db:
                evidence = _report_evidence(db, connections, "lab", {"lab"}, set())
                assert db.execute(
                    "SELECT count(DISTINCT run_uid) FROM run_files WHERE right(key,8)='.parquet'"
                ).fetchone() == (2,)
            assert set(evidence.revisions) == {"first", "second"}
            listed = [run for run in evidence.listing.declarations if run.file.members is None]
            assert len(listed) == 2 and listed[0].file.uid != listed[1].file.uid
            assert listed[0].file.id == listed[1].file.id
            with _open_statsdb("lab", evidence.listing) as stats:
                expected = {member.key for member in listed}
                for table in ("matches", "plays"):
                    assert {
                        run
                        for (run,) in stats.execute(f"SELECT DISTINCT run FROM {table}").fetchall()
                    } == expected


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
        _live_server(postgres) as origin,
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
            token = _claims(origin, run=address, run_uid=uid, attempt="a1").sign(KEY)
            declaration = RunRecord(id=address, uid=uid, experiment="lab", kind="evaluation")
            assert _post(origin, token, "run.json", declaration.model_dump_json().encode()) == 200
            assert _post(origin, token, "environment.json", env.model_dump_json().encode()) == 200
            assert _post_block(origin, token, *blocks[number]) == 200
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
        old_token = _claims(origin, run=address, run_uid=uid, attempt="a1").sign(KEY)
        failed_key = f"blocks/{failed.name}/block.json"
        assert (
            _post_block(origin, old_token, failed_key, failed.model_dump_json().encode(), {}) == 200
        )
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
        _live_server(postgres) as origin,
        ConnectionPool(postgres, open=False) as connections,
    ):

        def publish(run: RunRecord, number: int) -> str:
            assert run.uid
            token = _claims(
                origin,
                run=run.id,
                run_uid=run.uid,
                attempt=f"a{number}",
                attempt_number=number,
            ).sign(KEY)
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
            token = publish(run, 1)
            assert _post(origin, token, "environment.json", env.model_dump_json().encode()) == 200
            assert _post_block(origin, token, *seal) == 200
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
        _live_server(postgres) as origin,
        ConnectionPool(postgres, open=False) as connections,
    ):
        for index, (run, time_ms, score) in enumerate(order):
            assert run.uid
            # Attempt and discovery order follow delivery, independently of seal time.
            base = offline.root / str(index)
            sealed = _seal_lab_match(base, run, env, match, time_ms=time_ms, score=score)
            token = _claims(
                origin,
                run=run.id,
                run_uid=run.uid,
                attempt=f"attempt-{index + 1}",
                attempt_number=index + 1,
            ).sign(KEY)
            assert _post(origin, token, "run.json", run.model_dump_json().encode()) == 200
            assert _post(origin, token, "environment.json", env.model_dump_json().encode()) == 200
            assert _post_block(origin, token, *sealed) == 200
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
    delayed: list[AttemptGrant] = []

    def receive(handler: _ServerHandler) -> None:
        token = handler.headers["Authorization"].removeprefix("Bearer ")
        grant = AttemptGrant.verify(token, {KEY.kid: KEY}.get, None)
        if grant.attempt_number == 1 and not replaying:
            if not delayed:
                delayed.append(grant)
            handler._reply(503)
        else:
            post(handler)

    replaying = False
    monkeypatch.setattr(_ServerHandler, "do_POST", receive)
    with _live_server(postgres) as origin:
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
        assert (old.attempt_number, old.run_uid) == (1, prior.uid)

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
            assert db.execute("SELECT uid,latest_attempt_number FROM runs").fetchall() == [
                (prior.uid, 2)
            ]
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
    with _live_server(postgres) as origin:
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


def test_local_run_reports_scores_for_checkpoints_trained_in_the_same_command(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    recipe = tmp_path / "trained_then_scored.py"
    recipe.write_text("""
from pydantic import BaseModel
import etude

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    with etude.track(config=config) as run:
        for update in run.steps("updates", to=2):
            run.log({"loss": 1.0})
        path = run.out / "model.txt"
        path.write_text("model")
        run.checkpoint(path)

def play(match: etude.Match[Config]) -> etude.Tables:
    return {"scores": [{"seat": seat, "won": seat == 0} for seat in range(2)]}

def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play, checkpoints=state.checkpoints, vs=etude.Code(name="fair"), games=2
    )
""")
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    with _live_server(postgres) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        assert main(["run", str(recipe)]) == 0
        capsys.readouterr()
        # The declaration pushed before training wanted no checkpoints yet.
        page = _training(_get(f"{origin}/experiments/{recipe.stem}/report"))
        assert [(each.played, each.unplayed) for each in page.coverage] == [(2, 0)]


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
    with _live_server(postgres) as origin:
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
    postgres: str, first_push: str
) -> None:
    address = "lab/games@0"
    uid = secrets.token_hex(16)
    old_block = _block(1)
    new_block = _block(2)
    late_block = _block(3)
    outcome = RunOutcome(state="finished", counters=RunCounters()).model_dump_json().encode()
    failed = RunOutcome(state="failed", counters=RunCounters()).model_dump_json().encode()
    record = RunRecord(id=address, uid=uid, experiment="lab", kind="evaluation")
    declaration = record.model_dump_json().encode()
    environment = Environment(name="lab", files="0" * 64).model_dump_json().encode()
    began = datetime.now(UTC)

    def grant(origin: str, number: int) -> AttemptGrant:
        return _claims(
            origin,
            run=address,
            run_uid=uid,
            attempt=f"a{number}",
            attempt_number=number,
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

    with _live_server(postgres) as origin:
        newer = grant(origin, 2)
        token = newer.sign(KEY)
        payload = encode_base64url(newer.model_dump_json(exclude={"run_uid"}).encode()).encode()
        invalid = payload.decode() + "." + encode_base64url(KEY.sign(payload))
        assert _post(origin, invalid, None, heartbeat("wrong", 2)) == 401
        if first_push == "observation":
            assert _post(origin, token, None, heartbeat("newer host", 2)) == 200
        elif first_push == "declaration":
            assert _post(origin, token, "run.json", declaration) == 200
        else:
            # Attempt 2 first contacts the server with a seal whose portable
            # prerequisites were already delivered by the original attempt.
            prior = grant(origin, 1).sign(KEY)
            assert _post(origin, prior, None, heartbeat("older host", 1)) == 200
            assert _post(origin, prior, "run.json", declaration) == 200
            assert _post(origin, prior, "environment.json", environment) == 200
            assert _post_block(origin, prior, *old_block) == 200
            assert _post_block(origin, token, *new_block) == 200
        assert _post(origin, token, "run.json", declaration) == 200
        assert _post(origin, token, "environment.json", environment) == 200
        assert _post(origin, token, None, heartbeat("newer host", 2)) == 200
        old = grant(origin, 1).sign(KEY)
        assert _post(origin, old, None, heartbeat("older host", 1)) == 409
        assert _post(origin, old, "run.json", declaration) == 409
        assert _post(origin, old, "outcome.json", failed) == 409
        assert _post_block(origin, old, *old_block) == 409
        assert _post(origin, token, "outcome.json", outcome) == 200
        assert _post(origin, token, None, heartbeat("newer host", 2, done=True)) == 200

    with _live_server(postgres) as origin:
        old = grant(origin, 1).sign(KEY)
        assert _post_block(origin, old, *old_block) == 409
        assert _post_block(origin, old, *late_block) == 409
        assert _post(origin, old, None, heartbeat("older host", 1, done=True)) == 409
        assert _post(origin, old, "outcome.json", failed) == 409
        newer = grant(origin, 2)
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
                          attempt_progress->'clocks'
                   FROM runs WHERE uid=%s""",
                (uid,),
            ).fetchone() == (2, "finished", "newer host", True, {"steps": 2})
            assert db.execute(
                "SELECT number,attempt_id FROM attempts WHERE run_uid=%s ORDER BY number", (uid,)
            ).fetchall() == ([(1, "a1"), (2, "a2")] if first_push == "block" else [(2, "a2")])
            assert db.execute(
                "SELECT body FROM run_files WHERE run_uid=%s AND key='outcome.json'", (uid,)
            ).fetchone() == (outcome,)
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
