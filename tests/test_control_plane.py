"""Exercise the shared scheduler against both stores and upgrade real Postgres evidence."""

import hmac
import json
from base64 import b64encode, urlsafe_b64encode
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from hashlib import sha256
from http.client import HTTPConnection
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Literal
from urllib.parse import parse_qs, urlsplit
from urllib.parse import quote as quote_path

import psycopg
import pytest
from alembic import command
from sqlalchemy import create_engine, make_url

from etude import push
from etude.aws import Credentials, Keys
from etude.cache import Content
from etude.cli import main
from etude.errors import EtudeError, LauncherError
from etude.launch import client as launch_client
from etude.launch.client import ServerClient
from etude.launch.executor import ProviderService
from etude.launch.provisioner.machines import Safeguards
from etude.launch.records import (
    Diagnostic,
    ExperimentCeiling,
    Machine,
    Offer,
    OnDemand,
    Pool,
    Provider,
    Rental,
    RunStandings,
    Session,
    Stale,
    Storage,
)
from etude.launch.scheduler.costs import Place
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import (
    LaunchAdmission,
    LaunchOrder,
    MachineHeartbeat,
    SourceUploadPlan,
    SourceUploadRequest,
)
from etude.launch.source import source_archive
from etude.launch.store import LauncherStore
from etude.launch.usage import Transfer
from etude.push import (
    MAX_LAUNCH_REQUEST_BYTES,
    ControlGrant,
    ControlMethod,
    IssuerKey,
    ServerSigner,
    control_request,
)
from etude.s3 import Bucket, put
from etude.server import http as server_http
from etude.server import sources as server_sources
from etude.server.billing import billing_hours
from etude.server.control import PostgresLauncherStore
from etude.server.keys import configured_encryption_keyring, create_key, revoke_key, run_issuer
from etude.server.pages import Pages
from etude.server.schema import _migrations, head
from etude.server.secrets import read_secret
from etude.server.store import Snapshot
from etude.spec import Job, RunRequest
from etude.transport import HTTPReply
from tests.launch.counting import Counting, query_plan
from tests.launch.fake import L4, Clock, FakeService, stage_archives, submit
from tests.launch.test_source import git
from tests.launch.test_source import repository as repository
from tests.postgres import fresh_database
from tests.served import HARDWARE, join_host, live_server, operating, pool_scheduler
from tests.test_server import _dump_postgres, _get, _observation_version
from tests.test_server import postgres_database as postgres_database


@pytest.fixture
def launcher_store() -> Iterator[LauncherStore]:
    with psycopg.connect(fresh_database(), autocommit=True) as db:
        yield PostgresLauncherStore(db, owner="fixture")


def test_shared_scheduler_recovers_a_lost_create_and_settles_the_rental(
    launcher_store: LauncherStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_KEY", raising=False)
    clock = Clock()
    service = FakeService(clock)
    service.lose_reply = 1
    scheduler = Scheduler(
        launcher_store,
        {"runpod": ProviderService(lambda demand: service, Safeguards(), startup_seconds=0)},
        clock=clock,
        sleep=clock.advance,
    )
    scheduler.add_storage(
        Storage(name="test", provider="s3", bucket="bucket", prefix="prefix", region="us-west-2")
    )
    scheduler.set_provider(Provider(name="fake", kind="runpod", registry="", storage="test"))
    scheduler.add_ondemand(OnDemand(name="l4", template=L4, max_machines=1))
    job = Job(command="train", max_hours=1, max_usd=Decimal(5), experiment="demo")
    (run,) = submit(scheduler, job, rent="l4")
    assert launcher_store.run(run).launch.spec == job.model_copy(update={"revision": "HEAD"})
    assert scheduler.read(run).phase == "queued"

    scheduler.tick()
    assert scheduler.read(run).phase == "renting"
    (attempt,) = launcher_store.attempts(run=run)
    claimed = launcher_store.session(attempt.session)
    assert claimed.claimed_at is not None and claimed.provider_id is None

    clock.advance(1)
    scheduler.tick()
    assert scheduler.read(run).phase == "setting_up"
    assert launcher_store.session(attempt.session).provider_id is not None
    with pytest.raises(Stale):
        launcher_store.record_provider_id(claimed, "stale")

    clock.advance(700)
    scheduler.tick()
    status = scheduler.read(run)
    assert status.outcome == "succeeded" and status.rental_ended is True
    assert launcher_store.session(attempt.session).ended_at is not None
    assert service.creates == 1


def test_control_plane_upgrade_preserves_slice_two_rows(postgres_database: str) -> None:
    engine = create_engine(make_url(postgres_database).set(drivername="postgresql+psycopg"))
    try:
        with engine.begin() as connection:
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "role_scoped_keys_and_join_tokens")
    finally:
        engine.dispose()

    with psycopg.connect(postgres_database) as db:
        db.execute(
            "INSERT INTO runs(uid,address,experiment,owner) VALUES ('run','lab/a','lab','alice')"
        )
        db.execute("INSERT INTO attempts(run_uid,number,attempt_id) VALUES ('run',1,'attempt')")
        db.execute(
            "INSERT INTO issuer_keys(key_id,owner,wrapped_key) VALUES ('issuer','alice',%s)",
            (b"key",),
        )
        db.execute(
            """INSERT INTO issuer_keys(key_id,owner,role,machine_name,wrapped_key)
               VALUES ('worker','alice','attempt',NULL,%s),('host','hosts','machine','mini',%s)""",
            (b"key", b"key"),
        )
        db.execute(
            "INSERT INTO join_tokens(token_hash,owner,pool,expires_at) VALUES (%s,'alice','lab',now())",
            ("sha384:" + "a" * 96,),
        )
        db.execute("INSERT INTO machines(name,labels) VALUES ('mini',ARRAY['lab'])")

    assert main(["server", "upgrade"]) == 0
    with psycopg.connect(postgres_database) as db:
        assert db.execute("SELECT version_num FROM alembic_version").fetchone() == (head(),)
        assert db.execute("SELECT uid,address,owner FROM runs").fetchall() == [
            ("run", "lab/a", "alice")
        ]
        assert db.execute("SELECT run_uid,number,attempt_id FROM attempts").fetchall() == [
            ("run", 1, "attempt")
        ]
        assert db.execute(
            """SELECT key_id,owner,role,wrapped_key,revoked_at IS NOT NULL
               FROM issuer_keys ORDER BY key_id"""
        ).fetchall() == [
            ("host", "hosts", "machine", b"key", True),
            ("issuer", "alice", "admin", b"key", True),
            ("worker", "alice", "member", b"key", True),
        ]
        assert db.execute("SELECT owner,pool FROM join_tokens").fetchall() == [("alice", "lab")]
        assert db.execute("SELECT name,labels,kind,off FROM machines").fetchall() == [
            ("mini", ["lab"], "joined", False)
        ]


def test_owned_dispatch_upgrade_keeps_the_original_rental_storage(postgres_database: str) -> None:
    engine = create_engine(make_url(postgres_database).set(drivername="postgresql+psycopg"))
    try:
        with engine.begin() as connection:
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "control_plane")
    finally:
        engine.dispose()

    with psycopg.connect(postgres_database) as db:
        db.execute(
            """INSERT INTO storages(name,bucket,prefix,provider,region)
               VALUES ('west','journals','west','s3','us-west-2')"""
        )
        db.execute(
            "INSERT INTO providers(name,kind,registry,storage) VALUES ('fake','runpod','','west')"
        )
        db.execute(
            "INSERT INTO ondemands(name,body) VALUES ('l4',%s::jsonb - 'capacity' || '{\"slots\":4}')",
            (OnDemand(name="l4", template=L4).model_dump_json(),),
        )
        db.execute("INSERT INTO pools(name,slots) VALUES ('lab',4)")
        db.execute(
            """INSERT INTO machines(name,kind,pool,ondemand,storage,provider) VALUES
               ('rental','rented',NULL,'l4','west','fake'), ('mini','local','lab',NULL,NULL,NULL)"""
        )
        db.execute(
            """INSERT INTO sessions(id,machine,planned_at,ended_at,autorun)
               SELECT name,name,now(),now(),false FROM machines"""
        )

    assert main(["server", "upgrade"]) == 0
    with psycopg.connect(postgres_database) as db:
        store = PostgresLauncherStore(db)
        assert store.session("rental").storage == "west"
        assert store.session("mini").storage is None
        assert store.pool("lab").capacity is None and store.ondemand("l4").capacity is None
        assert db.execute("SELECT body ? 'slots' FROM ondemands WHERE name='l4'").fetchone() == (
            False,
        )


def test_upgrade_retires_launch_leases_but_keeps_admission_logs(
    postgres_database: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    engine = create_engine(make_url(postgres_database).set(drivername="postgresql+psycopg"))
    try:
        with engine.begin() as connection:
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "ephemeral_rental_join")
    finally:
        engine.dispose()

    at = datetime.now(UTC)
    with psycopg.connect(postgres_database) as db:
        for state in ("preparing", "admitting", "failed"):
            body = {
                "id": state,
                "state": state,
                "created_at": at.isoformat(),
                "expires_at": (at + timedelta(hours=1)).isoformat(),
                "requests": [
                    {"run": "demo/train@0", "fingerprint": "fixture", "requested_revision": None}
                ],
            }
            db.execute(
                "INSERT INTO launches(id,body) VALUES (%s,%s::jsonb)", (state, json.dumps(body))
            )
            db.execute("INSERT INTO launch_runs(launch,run) VALUES (%s,'demo/train@0')", (state,))
        PostgresLauncherStore(db).retain_diagnostic(
            Diagnostic(
                id="refusal",
                observed_at=at,
                operation="admission",
                message="ceiling full",
                launch="failed",
            )
        )

    assert main(["server", "upgrade"]) == 0
    with psycopg.connect(postgres_database) as db:
        assert db.execute(
            """SELECT to_regclass('launcher_experiment_declarations'),
                      to_regclass('launch_sessions'), to_regclass('pending_launches')"""
        ).fetchone() == (None, None, None)
        assert db.execute("SELECT count(*) FROM launches WHERE body ? 'expires_at'").fetchone() == (
            0,
        )
    with operating(postgres_database, monkeypatch):
        capsys.readouterr()
        assert main(["logs", "--run", "demo/train@0"]) == 0
        output = capsys.readouterr().out
    for launch in ("preparing", "admitting", "failed"):
        assert f"launch {launch}: failed" in output
    assert "admission: ceiling full" in output
    assert "[snapshot complete;" in output


def test_hourly_rental_cost_preserves_each_run_share() -> None:
    start = datetime(2026, 10, 11, 12, tzinfo=UTC)
    joined = start + timedelta(minutes=15)
    stopped = start + timedelta(minutes=45)
    end = start + timedelta(hours=1)
    rental = Rental(machine="gpu", usd_per_hour=Decimal(1), cap_usd=Decimal(1), deadline=end)
    machine = Machine(name="gpu", kind="rented", claimed_at=start, deleted_at=end)
    places = [
        Place(run="demo/a", start=start, active_until=stopped, held_until=stopped),
        Place(run="demo/b", start=joined, active_until=stopped, held_until=stopped),
    ]
    hours = billing_hours(rental, machine, places, end)
    assert {hour.run: hour.usd for hour in hours} == {
        "demo/a": Decimal("0.625"),
        "demo/b": Decimal("0.375"),
    }
    assert {hour.hour_start for hour in hours} == {start}


def test_postgres_stages_archives_up_to_the_launch_limit() -> None:
    archive = b"\0" * (40 * 1024 * 1024)
    digest = sha256(archive).hexdigest()
    with psycopg.connect(fresh_database(), autocommit=True) as db:
        store = PostgresLauncherStore(db, owner="fixture", clock=Clock())
        assert store._stage_source_archive(archive) == Content(
            sha256=digest, size_bytes=len(archive)
        )
        row = db.execute("SELECT size_bytes FROM source_archives").fetchone()
        assert row == (len(archive),)


def test_prune_source_archives_keeps_finished_identity_and_receipts() -> None:
    now = Clock()()
    archive = b"source bytes"
    digest = sha256(archive).hexdigest()
    with psycopg.connect(fresh_database(), autocommit=True) as db:
        store = PostgresLauncherStore(db, owner="fixture", clock=lambda: now)
        store.add_pool(Pool(name="lab"))
        storage = Storage(
            name="primary", provider="s3", bucket="bucket", prefix="runs", region="us-east-1"
        )
        store.add_storage(storage)
        job = Job(command="train", experiment="demo", repo="fixture", revision="ab123", max_hours=1)
        order = LaunchOrder(
            experiment="demo",
            pool="lab",
            runs=(RunRequest(id="first", job=job), RunRequest(id="second", job=job)),
            source_archive=b64encode(archive).decode(),
        )
        admission = store.submit_request(order)
        assert isinstance(admission, LaunchAdmission)
        first, second = admission.runs
        assert store.record_source_upload(Content.of(archive), storage)

        store.request_cancel(first.uid, now)
        with Counting(store).record() as counts:
            assert store.prune_source_archives(limit=1) == 0
        assert counts.snapshot().database == 1
        plan = query_plan(store, lambda: store.prune_source_archives(limit=1))
        assert any("Index Scan using launcher_runs_by_source_archive" in row for row in plan), plan
        assert store.run(second.address).launch.archive == Content.of(archive)

        store.request_cancel(second.uid, now)
        orphan = b"another staged archive"
        db.execute(
            "INSERT INTO source_archives(sha256,body) VALUES (%s,%s)",
            (sha256(orphan).hexdigest(), orphan),
        )
        with Counting(store).record() as counts:
            assert store.prune_source_archives(limit=1) == 1
        assert counts.snapshot().database == 2
        assert store.prune_source_archives(limit=1) == 1
        assert store.prune_source_archives(limit=1) == 0
        assert db.execute(
            "SELECT DISTINCT source_archive_sha256 FROM launcher_runs"
        ).fetchall() == [(digest,)]
        readings = store.standings(now, done=True).runs
        assert {reading.record.id for reading in readings} == {first.address, second.address}
        assert all(reading.record.launch.archive == Content.of(archive) for reading in readings)
        assert db.execute("SELECT count(*) FROM source_archives").fetchone() == (0,)

        resumed = store.submit_request(
            order.model_copy(update={"runs": (RunRequest(id=first.address, job=job, resume=True),)})
        )
        assert isinstance(resumed, LaunchAdmission)
        assert resumed.runs[0].uid == first.uid
        assert store.run(first.address).launch.archive == Content.of(archive)
        assert store.has_source_upload(digest, storage)


def test_prune_source_archives_skips_a_digest_being_readmitted() -> None:
    url = fresh_database()
    with psycopg.connect(url, autocommit=True) as web, psycopg.connect(url, autocommit=True) as gc:
        store = PostgresLauncherStore(web, owner="fixture")
        store.add_pool(Pool(name="lab"))
        job = Job(command="train", experiment="demo", repo="fixture", revision="ab123", max_hours=1)
        order = LaunchOrder(
            experiment="demo",
            pool="lab",
            runs=(RunRequest(id="first", job=job),),
            source_archive=b64encode(b"source bytes").decode(),
        )
        admission = store.submit_request(order)
        assert isinstance(admission, LaunchAdmission)
        (first,) = admission.runs
        store.request_cancel(first.uid, Clock()())
        resumed = order.model_copy(
            update={"runs": (RunRequest(id=first.address, job=job, resume=True),)}
        )

        sweeper = PostgresLauncherStore(gc)
        gc.execute("SET lock_timeout = '2s'")
        with web.transaction():
            assert isinstance(store.submit_request(resumed), LaunchAdmission)
            assert sweeper.prune_source_archives(limit=1) == 0
        assert sweeper.prune_source_archives(limit=1) == 0
        assert sweeper.run(first.address).launch.archive == Content.of(b"source bytes")


def test_old_source_writer_can_replace_the_archive_on_resume() -> None:
    with psycopg.connect(fresh_database(), autocommit=True) as db:
        store = PostgresLauncherStore(db, owner="fixture")
        store.add_pool(Pool(name="lab"))
        job = Job(command="train", experiment="demo", repo="fixture", revision="ab123", max_hours=1)
        order = LaunchOrder(
            experiment="demo",
            pool="lab",
            runs=(RunRequest(id="first", job=job),),
            source_archive=b64encode(b"first source").decode(),
        )
        admission = store.submit_request(order)
        assert isinstance(admission, LaunchAdmission)
        (run,) = admission.runs
        new = b"replacement source"
        content = Content.of(new)
        # A previous writer stages the replacement body but doesn't know about the size column.
        with db.transaction():
            db.execute(
                "INSERT INTO source_archives(sha256,body) VALUES (%s,%s)", (content.sha256, new)
            )
            db.execute(
                "UPDATE launcher_runs SET source_archive_sha256=%s WHERE id=%s",
                (content.sha256, run.address),
            )
        store.request_cancel(run.uid, Clock()())
        assert store.prune_source_archives(limit=2) == 2
        assert store.run(run.address).launch.archive == content


@pytest.mark.parametrize("repoint", [False, True])
def test_source_upload_admission_keeps_bucket_io_outside_postgres(
    postgres_database: str, monkeypatch: pytest.MonkeyPatch, repoint: bool
) -> None:
    assert main(["server", "upgrade"]) == 0
    content = Content.of(b"the frozen source")
    storage = Storage(
        name="primary", provider="s3", bucket="example", prefix="runs", region="us-east-1"
    )
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice")
    with (
        psycopg.connect(postgres_database, autocommit=True) as db,
        live_server(postgres_database) as origin,
    ):
        store = PostgresLauncherStore(db)
        store.add_storage(storage)
        store.add_pool(Pool(name="lab", storage=storage.name))
        signer = ServerSigner(origin, key)
        object_body: bytes | None = None

        def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
            with psycopg.connect(postgres_database, autocommit=True) as independent:
                assert independent.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND state='idle in transaction'"
                ).fetchone() == (0,)
                if object_body is not None and repoint:
                    PostgresLauncherStore(independent).set_storage(
                        storage.model_copy(update={"bucket": "replacement"})
                    )
            if object_body is None:
                return HTTPReply(404, b"")
            return HTTPReply(
                200,
                b"",
                {
                    "content-length": str(len(object_body)),
                    "x-amz-checksum-sha256": b64encode(sha256(object_body).digest()).decode(),
                },
            )

        counts = Counting(store)
        bucket = Bucket(
            storage.bucket,
            "us-east-1",
            Keys(access_key="test", secret_key="test"),
            counts.transport("bucket", send),
        )
        monkeypatch.setattr(server_http, "open_source_bucket", lambda _: bucket)
        request = SourceUploadRequest(
            sha256=content.sha256, size_bytes=content.size_bytes, pool="lab"
        )
        with counts.record():
            plan = SourceUploadPlan.model_validate(
                control_request(signer, "POST", "/api/source-uploads", body=request)
            )
            (upload,) = plan.uploads
            assert not upload.present and upload.key == storage.source_key(content.sha256)
            assert upload.headers["Content-Length"] == str(content.size_bytes)
            assert counts.snapshot().bucket == 1

        order = LaunchOrder(
            experiment="demo",
            pool="lab",
            runs=(
                RunRequest(
                    id="first",
                    job=Job(
                        command="train",
                        experiment="demo",
                        repo="fixture",
                        revision="ab123",
                        max_hours=1,
                    ),
                ),
            ),
            source_archive_sha256=content.sha256,
            source_archive_size_bytes=content.size_bytes,
        )
        with pytest.raises(EtudeError, match="source_archive_not_staged"):
            control_request(signer, "POST", "/api/launch", body=order)
        object_body = b"the frozen source"
        if repoint:
            with pytest.raises(EtudeError, match="source_archive_not_staged"):
                control_request(signer, "POST", "/api/launch", body=order)
            assert db.execute("SELECT count(*) FROM source_uploads").fetchone() == (0,)
            assert not store.waiting("lab")
            return

        for invalid, code in (
            (b"short", "source_archive_size_mismatch"),
            (b"!" * content.size_bytes, "source_archive_digest_mismatch"),
        ):
            object_body = invalid
            with pytest.raises(EtudeError, match=code):
                control_request(signer, "POST", "/api/launch", body=order)
            assert not store.waiting("lab")
            assert not store.has_source_upload(content.sha256, storage)
        object_body = b"the frozen source"

        with counts.record():
            reply = LaunchAdmission.model_validate(
                control_request(signer, "POST", "/api/launch", body=order)
            )
            assert counts.snapshot().bucket == 1
        assert store.run(reply.runs[0].address).launch.archive == content
        assert db.execute("SELECT count(*) FROM source_archives").fetchone() == (0,)
        assert store.source_upload_size(content.sha256, storage) == content.size_bytes
        lookup = query_plan(store, lambda: store.source_upload_size(content.sha256, storage))
        assert any("Index Scan using source_uploads_pkey" in row for row in lookup), lookup
        with counts.record():
            hit = SourceUploadPlan.model_validate(
                control_request(signer, "POST", "/api/source-uploads", body=request)
            )
            assert hit.uploads[0].present and hit.uploads[0].upload_url is None
            assert counts.snapshot().bucket == 0


def test_source_bucket_failures_are_logged_without_exposing_details_to_clients(
    postgres_database: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["server", "upgrade"]) == 0
    content = Content.of(b"frozen source")
    prefix = "fixture-secret-in-key"
    monkeypatch.setenv("FIXTURE_TOKEN", prefix)
    storage = Storage(
        name="primary", provider="s3", bucket="example", prefix=prefix, region="us-east-1"
    )
    reply = HTTPReply(403, b"<Error><Code>AccessDenied</Code></Error>")
    methods: list[str] = []

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        methods.append(method)
        return reply

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "fixture-access-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fixture-secret-key")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.setattr(server_sources, "Bucket", partial(Bucket, send=send))
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice")
    with (
        psycopg.connect(postgres_database, autocommit=True) as db,
        live_server(postgres_database) as origin,
    ):
        store = PostgresLauncherStore(db)
        store.add_storage(storage)
        store.add_pool(Pool(name="lab"))
        store.set_provider(Provider(name="fake", kind="runpod", registry="", storage=storage.name))
        store.add_ondemand(OnDemand(name="gpu", template=L4))
        signer = ServerSigner(origin, key)
        order = LaunchOrder(
            experiment="demo",
            pool="lab",
            rent="gpu",
            runs=(
                RunRequest(
                    id="first",
                    job=Job(
                        command="train",
                        experiment="demo",
                        repo="fixture",
                        revision="ab123",
                        max_hours=1,
                        max_usd=Decimal(1),
                    ),
                ),
            ),
            source_archive_sha256=content.sha256,
            source_archive_size_bytes=content.size_bytes,
        )
        request = SourceUploadRequest(
            sha256=content.sha256, size_bytes=content.size_bytes, pool="lab", rent="gpu"
        )
        for path, body in (("/api/source-uploads", request), ("/api/launch", order)):
            with pytest.raises(EtudeError, match="^source_storage_unavailable$") as refused:
                control_request(signer, "POST", path, body=body)
            assert refused.value.status == 503
            log = capsys.readouterr().err
            assert "Denied: HEAD [redacted]/sources/" in log and "status 403 AccessDenied" in log
            assert prefix not in log

        reply = HTTPReply(200, b"", {"content-length": str(content.size_bytes)})
        control_request(signer, "POST", "/api/launch", body=order)
        host = join_host(postgres_database, origin, "lab", tmp_path / "host")
        pool_scheduler(db, origin).tick()
        reply = HTTPReply(500, b"<Error><Code>InternalError</Code></Error>")
        with pytest.raises(OSError, match=r"\(HTTP 503, source_storage_unavailable\)$"):
            push.get_machine_source(host.signer, host.name, content.sha256, seconds=5)
        log = capsys.readouterr().err
        assert "StorageUnavailable: GET [redacted]/sources/" in log
        assert "status 500 InternalError" in log and prefix not in log
        assert methods == ["HEAD", "HEAD", "HEAD", "GET", "GET", "GET"]


@pytest.mark.parametrize("target", ["two-buckets", "hybrid-race", "inline"])
def test_source_upload_from_frozen_git_to_admission_and_machine(
    postgres_database: str,
    repository: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    target: Literal["two-buckets", "hybrid-race", "inline"],
) -> None:
    assert main(["server", "upgrade"]) == 0
    repo, _ = repository
    commit = git(repo, "rev-parse", "HEAD")
    archive = source_archive(str(repo), commit)
    content = Content.of(archive)
    job = Job(
        command="true",
        experiment="demo",
        repo=str(repo),
        revision=commit,
        max_hours=1,
        max_usd=Decimal(1),
    )
    member = IssuerKey.generate()
    create_key(postgres_database, member, owner="alice")
    rent = None if target == "inline" else "gpu"
    storages = tuple(
        Storage(name=name, bucket=name, provider="s3", prefix="runs", region="us-east-1")
        for name in {"two-buckets": ("lab", "rental"), "hybrid-race": ("rental",), "inline": ()}[
            target
        ]
    )
    keys = Keys(access_key="fixture", secret_key="fixture")
    objects: dict[str, bytes] = {}
    transfers: list[tuple[str, str, int]] = []
    orders: list[bytes] = []

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        address = urlsplit(url)
        storage = address.netloc.split(".")[0]
        transfers.append((method, storage, len(body or b"")))
        key = f"{address.netloc}{address.path}"
        assert address.path == "/" + by_name[storage].source_key(content.sha256)
        if method == "PUT":
            assert body == archive
            assert headers["content-length"] == str(len(body))
            assert headers["if-none-match"] == "*"
            assert headers["content-type"] == "application/octet-stream"
            assert headers["x-amz-checksum-sha256"] == b64encode(sha256(body).digest()).decode()
            assert parse_qs(address.query)["X-Amz-SignedHeaders"] == [
                "content-length;host;if-none-match;x-amz-checksum-sha256"
            ]
            # In the race, another uploader writes between the planning HEAD and this PUT.
            if target == "hybrid-race":
                objects[key] = archive
            if key in objects:
                return HTTPReply(412, b"")
            objects[key] = body
            return HTTPReply(200, b"")
        found = objects.get(key)
        if found is None:
            return HTTPReply(404, b"")
        if method == "GET":
            return HTTPReply(200, found)
        assert method == "HEAD" and headers["x-amz-checksum-mode"] == "ENABLED"
        return HTTPReply(
            200,
            b"",
            {
                "content-length": str(len(found)),
                "x-amz-checksum-sha256": b64encode(sha256(found).digest()).decode(),
            },
        )

    by_name = {storage.name: storage for storage in storages}
    buckets = {name: Bucket(name, "us-east-1", keys, send) for name in by_name}
    read_body = server_http._ServerHandler._read_body

    def capture(handler: server_http._ServerHandler, size: int) -> bytes:
        body = read_body(handler, size)
        if handler.path == "/api/launch":
            orders.append(body)
        return body

    monkeypatch.setattr(server_http._ServerHandler, "_read_body", capture)
    monkeypatch.setattr(launch_client, "put", partial(put, send=send))
    with (
        psycopg.connect(postgres_database, autocommit=True) as db,
        live_server(postgres_database) as origin,
    ):
        store = PostgresLauncherStore(db)
        for storage in storages:
            store.add_storage(storage)
        store.add_pool(Pool(name="lab", storage="lab" if target == "two-buckets" else None))
        if rent is not None:
            store.set_provider(Provider(name="fake", kind="runpod", registry="", storage="rental"))
            store.add_ondemand(OnDemand(name=rent, template=L4))
        client = ServerClient(ServerSigner(origin, member))
        first, second = (RunRequest(id=name, job=job) for name in ("first", "second"))
        monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
        if storages:
            with pytest.raises(EtudeError, match="source_storage_unavailable") as refused:
                client.launch(first, pool="lab", rent=rent)
            assert refused.value.status == 503 and not orders

            monkeypatch.setenv("AWS_ACCESS_KEY_ID", keys.access_key)
            monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", keys.secret_key)
            monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
        monkeypatch.setattr(server_sources, "Bucket", partial(Bucket, send=send))
        (run,) = client.launch(first, pool="lab", rent=rent)
        record = store.run(run)
        assert record.launch.archive == content
        if storages:
            assert transfers == [
                (method, storage.name, length)
                for method, length in (("HEAD", 0), ("PUT", len(archive)), ("HEAD", 0))
                for storage in storages
            ]
            transfers.clear()
            client.launch(second, pool="lab", rent=rent)
            stage = stage_archives(store, buckets.__getitem__)
            for storage in storages:
                stage(storage.name, [record])
            assert transfers == []
            assert db.execute("SELECT count(*) FROM source_archives").fetchone() == (0,)
            assert db.execute(
                "SELECT storage,sha256,size_bytes FROM source_uploads ORDER BY storage"
            ).fetchall() == [
                (storage.name, content.sha256, content.size_bytes) for storage in storages
            ]
            assert len(orders) == 2
            for wire in orders:
                assert len(wire) < 4096 and "source_archive" not in json.loads(wire)
                order = LaunchOrder.model_validate_json(wire)
                assert order.source_archive_sha256 == content.sha256
                assert order.source_archive_size_bytes == content.size_bytes
        else:
            (wire,) = orders
            assert json.loads(wire)["source_archive"] == b64encode(archive).decode()
            assert store.staged_source_archive(content.sha256) == archive

        if target != "two-buckets":
            scheduler = pool_scheduler(db, origin)
            host = join_host(postgres_database, origin, "lab", tmp_path / "host")
            with pytest.raises(OSError, match="server_machine_scope_refused"):
                push.get_machine_source(host.signer, host.name, content.sha256, seconds=5)
            assert transfers == []
            scheduler.tick()  # Place work without starting a worker.
            (outbox,) = host.host.heartbeat(MachineHeartbeat(hardware=HARDWARE)).sessions
            assert any(work.run == run and work.archive == content for work in outbox.packet.work)
            assert (
                push.get_machine_source(host.signer, host.name, content.sha256, seconds=5)
                == archive
            )
            assert transfers == ([("GET", "rental", 0)] if storages else [])
            if storages:
                (key,) = objects
                objects[key] = b"!" * content.size_bytes
                with pytest.raises(OSError, match="source_archive_digest_mismatch"):
                    push.get_machine_source(host.signer, host.name, content.sha256, seconds=5)


def test_prune_transfers_preserves_unfinished_and_recent_run_usage() -> None:
    now = Clock()()
    window = timedelta(hours=24)
    cutoff = now - window
    older = cutoff - window
    url = fresh_database()
    with (
        psycopg.connect(url, autocommit=True) as db,
        psycopg.connect(url, autocommit=True) as writer,
    ):
        store = PostgresLauncherStore(db, owner="fixture", clock=lambda: now)
        db.execute("SET lock_timeout = '2s'")
        store.add_pool(Pool(name="lab"))
        db.execute("INSERT INTO machines(name, pool) VALUES ('mini', 'lab')")
        db.execute(
            "INSERT INTO sessions(id,machine,planned_at,autorun) VALUES ('always','mini',%s,true)",
            (older,),
        )
        names = ("old", "recent", "queued", "retryable", "active")
        job = Job(command="train", experiment="demo", max_hours=1, max_attempts=2)
        admission = store.submit_request(
            LaunchOrder(
                experiment="demo",
                pool="lab",
                runs=tuple(RunRequest(id=name, job=job) for name in names),
            )
        )
        assert isinstance(admission, LaunchAdmission)
        old, recent, queued, retryable, active = admission.runs
        with db.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO launcher_attempts
                       (id,run,session,machine,number,position,limit_seconds,limit_kind,
                        added,finished_at,outcome,cause)
                   VALUES (%s,%s,'always','mini',1,%s,3600,'out_of_time',true,%s,%s,%s)""",
                [
                    ("old", old.address, 1, cutoff, "succeeded", None),
                    ("recent", recent.address, 2, now, "succeeded", None),
                    ("retryable", retryable.address, 3, older, "lost", "machine_lost"),
                    ("active", active.address, 4, None, None, None),
                ],
            )
        event = Transfer(
            id="shared-old",
            observed_at=older,
            backend="s3",
            key="result",
            operation="PUT",
            purpose="result",
            session="always",
            completed=True,
            status=200,
        )
        store.retain_transfers(
            (
                event,
                event.model_copy(update={"id": "unmatched", "run": "unknown"}),
                event.model_copy(update={"id": "shared-recent", "observed_at": now}),
                event.model_copy(
                    update={"id": "recent-last", "run": recent.address, "observed_at": now}
                ),
                *(
                    event.model_copy(update={"id": id, "run": run.address, "attempt": id})
                    for id, run in zip(names, admission.runs, strict=True)
                ),
            )
        )
        with writer.transaction():
            writer.execute("SELECT FROM transfers WHERE id='old' FOR UPDATE")
            with Counting(store).record() as counts:
                assert store.prune_transfers(cutoff, limit=1) == 1
            assert counts.snapshot().database == 1
            assert [transfer.id for transfer in store.usage(run=old.address).events] == ["old"]
            assert [transfer.id for transfer in store.usage(run=old.address).shared_events] == [
                "shared-recent"
            ]

        assert store.prune_transfers(cutoff, limit=1) == 1
        assert store.prune_transfers(cutoff, limit=10) == 1
        assert store.prune_transfers(cutoff, limit=10) == 0
        plan = query_plan(store, lambda: store.prune_transfers(cutoff, limit=10))
        for index in (
            "transfers_by_observed_at",
            "transfers_pkey",
            "launcher_runs_pkey",
            "launcher_attempts_run_number_key on launcher_attempts recent",
        ):
            assert any(index in row and "Index" in row for row in plan), "\n".join(plan)
        assert store.usage(run=old.address).events == ()
        assert [transfer.id for transfer in store.usage(run=recent.address).events] == [
            "recent",
            "recent-last",
        ]
        for run in (queued, retryable, active):
            (retained,) = store.usage(run=run.address).events
            assert retained.observed_at == older
        assert store.last_delivery("active") == older
        assert {transfer.id for transfer in store.usage(machine="mini").events} == {
            "active",
            "queued",
            "recent",
            "recent-last",
            "retryable",
            "shared-recent",
        }
        assert store.session("always").ended_at is None


def test_postgres_admission_stages_source_and_termination_retains_the_rental(
    postgres_database: str,
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    now = clock()
    archive = b"opaque archive"
    digest = sha256(archive).hexdigest()
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="fixture", role="admin")
    with (
        psycopg.connect(postgres_database, autocommit=True) as db,
        psycopg.connect(postgres_database, autocommit=True) as independent,
    ):
        web = PostgresLauncherStore(db, owner="fixture")
        worker = PostgresLauncherStore(independent)
        storage = Storage(
            name="test", provider="s3", bucket="bucket", prefix="prefix", region="us-west-2"
        )
        web.add_storage(storage)
        web.set_provider(Provider(name="fake", kind="runpod", registry="", storage=storage.name))
        demand = OnDemand(name="l4", template=L4, storage=storage.name)
        web.add_ondemand(demand)
        assert worker.record_ondemand_offer(demand, Offer.unavailable("fixture"), now)
        updated = demand.model_copy(update={"max_machines": 2})
        web.change_ondemand(updated)
        assert not worker.record_ondemand_offer(
            demand, Offer.unavailable("stale settings"), now + timedelta(seconds=1)
        )
        job = Job(command="train", max_hours=3, max_usd=Decimal(3), experiment="demo")
        archived = job.model_copy(update={"repo": "fixture", "revision": "ab123"})
        admission = web.submit_request(
            LaunchOrder(
                experiment="demo",
                rent="l4",
                runs=(RunRequest(id="train@0", job=archived), RunRequest(id="plain", job=job)),
                source_archive=b64encode(archive).decode(),
            )
        )
        assert isinstance(admission, LaunchAdmission)
        run, plain = admission.runs
        assert [(item.id, item.launch.archive) for item in worker.waiting("l4")] == [
            (run.address, Content.of(archive)),
            (plain.address, None),
        ]
        worker.request_cancel(plain.uid, now)
        assert worker.staged_source_archive(digest) == archive
        assert not worker.has_source_upload(digest, storage)
        assert worker.record_source_upload(Content.of(archive), storage)
        assert worker.has_source_upload(digest, storage)

        older = Transfer(
            id="earlier",
            observed_at=now,
            backend="s3",
            key="result",
            operation="PUT",
            purpose="result",
            attempt="first",
            completed=True,
            status=200,
        )
        recent = older.model_copy(
            update={"id": "later", "observed_at": now + timedelta(milliseconds=50)}
        )
        worker.retain_transfer(recent)
        worker.retain_transfer(older)
        assert web.last_delivery("first") == recent.observed_at

        machine = Machine(name="rented", kind="rented", ondemand="l4", provider="fake")
        session = Session(
            id="session",
            supply="l4",
            machine=machine.name,
            planned_at=now,
            claimed_at=None,
            provider_id=None,
            started_at=None,
            refused_at=None,
            ended_at=None,
            version=1,
            autorun=True,
        )
        rental = Rental(
            machine=machine.name,
            usd_per_hour=Decimal(1),
            cap_usd=Decimal(3),
            deadline=now + timedelta(hours=3),
        )
        with worker.lock("l4", clock) as acquired:
            assert acquired
            with web.lock("l4", clock) as competing:
                assert not competing
            worker.plan(session, rented=machine, rental=rental)
        web.set_limit(ExperimentCeiling(experiment="demo", max_usd=Decimal(5), set_at=now))
        with live_server(postgres_database) as origin:
            signer = ServerSigner(origin, key)
            db.execute("INSERT INTO machines(name) VALUES ('joined')")
            for name, code in {
                "absent": "machine_not_found",
                "joined": "machine_not_rented",
            }.items():
                with pytest.raises(EtudeError, match=code):
                    control_request(signer, "POST", f"/api/machines/{name}/terminate")
            storage_route = f"/api/storages/{storage.name}"
            control_request(signer, "PUT", storage_route, body=storage)
            change = storage.model_copy(update={"bucket": "moved-bucket"})
            with pytest.raises(EtudeError, match="storage_in_use"):
                control_request(signer, "PUT", storage_route, body=change)
            route = f"/api/machines/{machine.name}/terminate"
            assert control_request(signer, "POST", route) == {"cancel_requested_runs": []}
            requested = worker.session(session.id)
            assert requested.terminate_requested_at is not None and requested.ended_at is None
            control_request(signer, "POST", route)
            assert worker.session(session.id) == requested
            assert worker.rentals(held_only=True) == (rental,)
            with pytest.raises(Stale):
                worker.confirm_ended(session, now)
            worker.confirm_ended(requested, now)
            assert control_request(signer, "POST", route) == {"cancel_requested_runs": []}
            assert web.machine(machine.name).deleted_at == now
            assert web.rentals(held_only=True) == ()

            # A settled session still has logs and its storage name cannot be repointed.
            with pytest.raises(EtudeError, match="storage_in_use"):
                control_request(signer, "PUT", storage_route, body=change)
            assert worker.storage(storage.name) == storage

            unused = storage.model_copy(update={"name": "unused"})
            unused_route = f"/api/storages/{unused.name}"
            control_request(signer, "PUT", unused_route, body=unused)
            assert worker.record_source_upload(Content.of(archive), unused)
            control_request(
                signer, "PUT", unused_route, body=change.model_copy(update={"name": unused.name})
            )
            assert not worker.record_source_upload(Content.of(archive), unused)
            assert not worker.has_source_upload(digest, worker.storage(unused.name))
            assert worker.staged_source_archive(digest) == archive
            db.execute(
                """INSERT INTO billing_hours(rental_machine,hour_start,run,experiment,usd,estimated)
                   SELECT %s,hour,%s,'demo',1,true
                   FROM unnest(%s::timestamptz[]) AS hour""",
                (machine.name, run.uid, [now, now + timedelta(hours=1)]),
            )
            (limit,) = web.experiment_spending("demo")
            assert limit.committed_usd == 3 and limit.reserved_usd == 1 and not limit.estimated
            assert "$3.00 of $5.00 committed ($1.00 in flight)" in _get(
                origin + "/experiments/demo"
            )
            with pytest.raises(EtudeError, match="experiment_limit_exceeded"):
                control_request(
                    signer,
                    "POST",
                    "/api/launch",
                    body={
                        "experiment": "demo",
                        "rent": "l4",
                        "runs": [
                            RunRequest(
                                id="other",
                                job=Job(
                                    command="train",
                                    max_hours=1,
                                    max_usd=Decimal(3),
                                    experiment="demo",
                                ),
                            ).model_dump(mode="json")
                        ],
                    },
                )
            control_request(signer, "POST", f"/api/runs/{quote_path(run.address, safe='')}/cancel")
            (settled,) = web.experiment_spending("demo")
            assert settled.committed_usd == 2 and settled.reserved_usd == 0 and settled.estimated
            db.execute("DELETE FROM runs WHERE uid=%s", (run.uid,))
            assert web.experiment_spending("demo") == (settled,)
            web.unset_limit("demo")
            assert web.experiment_spending() == (
                settled.model_copy(update={"max_usd": None, "set_at": None}),
            )


def test_credential_construction_reads_rotated_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("ETUDE_SECRETS_DIR", str(tmp_path))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "environment")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_SESSION_TOKEN_FILE", raising=False)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID_FILE", raising=False)
    access = tmp_path / "aws_access_key_id"
    access.write_text("mounted\n")
    explicit = tmp_path / "key"
    explicit.write_text("fixture-secret\n")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY_FILE", str(explicit))
    assert Credentials(read_secret).keys().access_key == "mounted"
    access.write_text("rotated\n")
    assert Credentials(read_secret).keys().access_key == "rotated"
    access.unlink()
    assert Credentials(read_secret).keys().access_key == "environment"
    explicit.unlink()
    with pytest.raises(LauncherError, match="AWS_SECRET_ACCESS_KEY_FILE"):
        Credentials(read_secret)


def _control_http(
    origin: str,
    method: ControlMethod,
    route: str,
    token: str | None,
    body: bytes = b"",
    *,
    content_length: int | None = None,
) -> tuple[int, dict[str, object]]:
    url = urlsplit(origin)
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if content_length is not None:
        headers["Content-Length"] = str(content_length)
    with closing(HTTPConnection(url.hostname or "localhost", url.port, timeout=3)) as http:
        http.request(method, route, body, headers)
        with http.getresponse() as response:
            return response.status, json.loads(response.read())


def _browser_ask(
    origin: str, route: str, *, headers: dict[str, str] | None = None
) -> tuple[int, str | None, str]:
    url = urlsplit(origin)
    assert url.hostname is not None
    with closing(HTTPConnection(url.hostname, url.port, timeout=3)) as http:
        http.request(
            "POST",
            route,
            b"",
            {"Origin": origin, "Sec-Fetch-Site": "same-origin"} if headers is None else headers,
        )
        with http.getresponse() as response:
            return response.status, response.getheader("Location"), response.read().decode()


def test_control_grant_preserves_v1_wire_format(monkeypatch: pytest.MonkeyPatch) -> None:
    key = IssuerKey("etudekey_" + "0" * 32, bytes(48))
    origin = "https://etude.example"
    path = "/api/runs?experiment=demo"
    monkeypatch.setattr(push, "time", SimpleNamespace(time=lambda: 100))
    wire = (
        f'{{"v":1,"kid":"{key.kid}","origin":"{origin}","iat":100,"exp":160,'
        f'"method":"GET","path":"{path}","sha256":"{sha256(b"").hexdigest()}"}}'
    ).encode()
    payload = urlsafe_b64encode(wire).rstrip(b"=")
    signature = urlsafe_b64encode(hmac.digest(key.secret, payload, "sha384")).rstrip(b"=")
    assert ServerSigner(origin, key).control_grant("GET", path).encode() == (
        payload + b"." + signature
    )


def test_control_grants_bind_each_request_and_enforce_roles(postgres_database: str) -> None:
    assert main(["server", "upgrade"]) == 0
    admin, machine, member, revoked = (IssuerKey.generate() for _ in range(4))
    create_key(postgres_database, admin, owner="alice", role="admin")
    create_key(postgres_database, machine, owner="hosts", role="machine", machine_name="mini")
    create_key(postgres_database, member, owner="bob")
    create_key(postgres_database, revoked, owner="former")
    revoke_key(postgres_database, revoked.kid)
    reads: tuple[tuple[ControlMethod, str], ...] = (
        ("GET", "/api/status"),
        ("GET", "/api/runs?experiment=demo"),
        ("GET", "/api/logs?experiment=demo"),
        ("GET", "/api/usage"),
        ("GET", "/api/limits"),
        ("GET", "/api/machines"),
    )
    asks: tuple[tuple[ControlMethod, str], ...] = (
        ("POST", "/api/quote"),
        ("POST", "/api/launch"),
        ("POST", "/api/observation"),
        ("POST", "/api/runs/demo%2Ftrain%400/cancel"),
        ("GET", "/api/outputs?run=demo"),
    )
    admin_routes: tuple[tuple[ControlMethod, str], ...] = (
        ("PUT", "/api/default"),
        ("DELETE", "/api/limits/demo"),
        ("POST", "/api/machines/mini/terminate"),
        ("POST", "/api/machines/mini/off"),
        ("POST", "/api/machines/mini/on"),
        ("POST", "/api/ondemands/gpu/rent"),
        ("PUT", "/api/pools/mini"),
        ("PUT", "/api/storages/primary"),
        ("PUT", "/api/providers/cloud"),
        ("PUT", "/api/ondemands/gpu"),
        ("PUT", "/api/limits/demo"),
    )
    with live_server(postgres_database) as origin:
        assert _control_http(origin, "GET", "/api/status", None) == (
            401,
            {"code": "missing_server_grant"},
        )
        assert _control_http(origin, "GET", "/api/status", "invalid") == (
            401,
            {"code": "invalid_server_grant"},
        )
        for key in (admin, member):
            for method, route in reads:
                token = ServerSigner(origin, key).control_grant(method, route)
                assert _control_http(origin, method, route, token)[0] == 200
        for key, routes in ((machine, reads + asks + admin_routes), (member, admin_routes)):
            for method, route in routes:
                body = b"{}" if method == "PUT" else b""
                token = ServerSigner(origin, key).control_grant(method, route, body)
                assert _control_http(origin, method, route, token, body) == (
                    403,
                    {"code": "server_key_role_refused"},
                )
        with pytest.raises(EtudeError) as refused:
            push.control_request(
                ServerSigner(origin, member), "DELETE", "/api/limits/demo", seconds=5
            )
        assert refused.value.code == "server_key_role_refused"
        assert refused.value.fix is not None and "admin key" in refused.value.fix
        signer = ServerSigner(origin, admin)
        route = "/api/quote"
        mismatches: tuple[tuple[ControlMethod, str, bytes], ...] = (
            ("PUT", route, b"{}"),
            ("POST", "/api/launch", b"{}"),
            ("POST", route, b'{"changed":true}'),
        )
        for method, path, body in mismatches:
            token = signer.control_grant(method, path, body)
            assert _control_http(origin, "POST", route, token, b"{}") == (
                403,
                {"code": "server_grant_refused"},
            )
        token = ServerSigner("https://other.example", admin).control_grant("GET", "/api/status")
        assert _control_http(origin, "GET", "/api/status", token) == (
            403,
            {"code": "server_grant_refused"},
        )
        token = ServerSigner("http://127.0.0.1", admin).control_grant("GET", "/api/status")
        assert _control_http(origin, "GET", "/api/status", token) == (
            403,
            {"code": "server_grant_refused"},
        )
        expired = ControlGrant(
            v=1,
            kid=admin.kid,
            origin=origin,
            method="GET",
            path="/api/status",
            sha256=sha256(b"").hexdigest(),
            iat=0,
            exp=60,
        )
        assert _control_http(origin, "GET", "/api/status", expired.sign(admin)) == (
            403,
            {"code": "server_grant_refused"},
        )
        token = signer.control_grant("POST", "/api/launch")
        assert MAX_LAUNCH_REQUEST_BYTES == 64 * 1024 * 1024
        assert _control_http(
            origin, "POST", "/api/launch", token, content_length=MAX_LAUNCH_REQUEST_BYTES + 1
        ) == (413, {"code": "payload_too_large"})
        for key in (revoked, admin):
            if key is admin:
                revoke_key(postgres_database, admin.kid)
            token = ServerSigner(origin, key).control_grant("GET", "/api/status")
            assert _control_http(origin, "GET", "/api/status", token) == (
                401,
                {"code": "server_key_revoked"},
            )


@pytest.mark.parametrize(("action", "limit_mib"), [("launch", 2), ("quote", 1)])
def test_control_client_reports_oversized_json_before_sending(
    monkeypatch: pytest.MonkeyPatch, action: str, limit_mib: int
) -> None:
    monkeypatch.setattr(push, "MAX_LAUNCH_REQUEST_BYTES", 2 * 1024 * 1024)
    monkeypatch.setattr(push, "_response", lambda *_: pytest.fail("sent an oversized request"))
    signer = ServerSigner("https://etude.example", IssuerKey.generate())
    # The field fits exactly. Its JSON encoding puts the request just over the limit.
    body = {"source": "x" * (limit_mib * 1024 * 1024)}

    with pytest.raises(EtudeError) as error:
        control_request(signer, "POST", f"/api/{action}", body=body)

    assert (error.value.status, error.value.code) == (413, "payload_too_large")
    assert error.value.detail == f"{action} request is {limit_mib}.1 MiB (limit {limit_mib} MiB)"


@pytest.mark.parametrize("size", [64, 65])
def test_machine_source_uses_the_launch_limit(monkeypatch: pytest.MonkeyPatch, size: int) -> None:
    monkeypatch.setattr(push, "MAX_LAUNCH_REQUEST_BYTES", 64)
    archive = b"x" * size
    response = SimpleNamespace(status=200, read=BytesIO(archive).read)
    monkeypatch.setattr(push, "_response", lambda *_: nullcontext(response))
    signer = ServerSigner("https://etude.example", IssuerKey.generate())

    digest = sha256(archive).hexdigest()
    if size == 64:
        assert push.get_machine_source(signer, "mini", digest, seconds=None) == archive
    else:
        with pytest.raises(OSError, match="exceeds the launch request limit"):
            push.get_machine_source(signer, "mini", digest, seconds=None)


def test_member_can_only_cancel_or_resume_runs_owned_by_their_key(postgres_database: str) -> None:
    assert main(["server", "upgrade"]) == 0
    admin, member = IssuerKey.generate(), IssuerKey.generate()
    create_key(postgres_database, admin, owner="alice", role="admin")
    create_key(postgres_database, member, owner="bob")
    with live_server(postgres_database) as origin:
        alice, bob = ServerSigner(origin, admin), ServerSigner(origin, member)
        control_request(alice, "PUT", "/api/pools/owned", body={})
        job = Job(command="train", max_hours=1, experiment="demo")

        def order(seed: int, *, resume: bool = False) -> dict[str, object]:
            run = RunRequest(job=job, id=f"train@{seed}", seed=seed, resume=resume)
            return {"experiment": "demo", "pool": "owned", "runs": [run.model_dump(mode="json")]}

        alice_cancel = "/api/runs/demo%2Ftrain%400/cancel"
        bob_cancel = "/api/runs/demo%2Ftrain%401/cancel"
        control_request(alice, "POST", "/api/launch", body=order(0))
        control_request(bob, "POST", "/api/launch", body=order(1))
        with pytest.raises(EtudeError, match="run_not_started") as outputs:
            control_request(bob, "GET", "/api/outputs?run=demo%2Ftrain%401")
        assert outputs.value.status == 409
        with pytest.raises(EtudeError, match="run_owner_mismatch") as cancel:
            control_request(bob, "POST", alice_cancel)
        with pytest.raises(EtudeError, match="run_owner_mismatch") as resume:
            control_request(bob, "POST", "/api/launch", body=order(0, resume=True))
        assert cancel.value.status == resume.value.status == 403

        control_request(bob, "POST", bob_cancel)
        admitted = LaunchAdmission.model_validate(
            control_request(bob, "POST", "/api/launch", body=order(1, resume=True))
        )
        assert admitted.runs[0].state == "queued"
        control_request(alice, "POST", bob_cancel)
        with psycopg.connect(postgres_database) as db:
            uid = admitted.runs[0].uid
            keyring = configured_encryption_keyring(postgres_database)
            assert run_issuer(db, keyring, uid) == member
            plan = query_plan(PostgresLauncherStore(db), lambda: run_issuer(db, keyring, uid))
            assert any("Index Scan using active_user_keys_by_owner" in node for node in plan)
            assert db.execute(
                "SELECT id,cancel_requested_at IS NOT NULL FROM launcher_runs ORDER BY id"
            ).fetchall() == [("demo/train@0", False), ("demo/train@1", True)]


def test_control_api_quotes_and_admits_under_the_shared_ceiling(
    postgres_database: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    with (
        psycopg.connect(postgres_database, autocommit=True) as db,
        live_server(postgres_database) as origin,
    ):
        signer = ServerSigner(origin, key)
        storage = {"provider": "s3", "bucket": "example", "prefix": "runs", "region": "us-east-1"}
        secret = "fixture-provider-credential"
        monkeypatch.setenv("ETUDE_FIXTURE_KEY", secret)
        with pytest.raises(EtudeError, match="storage_not_found"):
            control_request(
                signer, "PUT", "/api/providers/cloud", body={"kind": "runpod", "storage": "primary"}
            )
        with pytest.raises(EtudeError, match="invalid_request.*Storage.secret_key") as extra:
            control_request(
                signer, "PUT", "/api/storages/primary", body={**storage, "secret_key": secret}
            )
        assert extra.value.status == 422 and secret not in str(extra.value)
        control_request(signer, "PUT", "/api/storages/primary", body=storage)
        template = L4.model_copy(update={"provider": "cloud"})
        template_body = template.model_dump(mode="json")
        demand = {
            "template": template_body,
            "max_machines": 2,
            "startup_seconds": 1,
        }
        with pytest.raises(EtudeError, match="provider_not_found"):
            control_request(signer, "PUT", "/api/ondemands/gpu", body=demand)
        control_request(
            signer, "PUT", "/api/providers/cloud", body={"kind": "runpod", "storage": "primary"}
        )
        control_request(
            signer, "PUT", "/api/providers/notebooks", body={"kind": "colab", "storage": "primary"}
        )
        with pytest.raises(EtudeError, match="invalid_request.*no spot machines from Colab"):
            control_request(
                signer,
                "PUT",
                "/api/ondemands/notebooks",
                body={"template": {"provider": "notebooks", "gpu": "L4", "spot": True}},
            )
        with pytest.raises(
            EtudeError, match=r"invalid_request.*OnDemand\.template\.extra"
        ) as error:
            control_request(
                signer,
                "PUT",
                "/api/ondemands/gpu",
                body={**demand, "template": {**template_body, "extra": secret}},
            )
        assert error.value.status == 422 and secret not in str(error.value)
        control_request(signer, "PUT", "/api/ondemands/gpu", body=demand)
        with pytest.raises(EtudeError) as obsolete:
            control_request(signer, "PUT", "/api/ondemands/gpu", body={**demand, "slots": 1})
        assert obsolete.value.status == 422
        with pytest.raises(EtudeError) as pool_route:
            control_request(signer, "PUT", "/api/pools/gpu", body={})
        assert (pool_route.value.status, pool_route.value.code) == (409, "ondemand_name_in_use")
        for invalid_storage in ({"region": ""}, {"prefix": "\x00"}):
            with pytest.raises(EtudeError, match="^invalid_request$") as db_error:
                control_request(
                    signer, "PUT", "/api/storages/invalid", body={**storage, **invalid_storage}
                )
            assert db_error.value.status == 422
        control_request(signer, "PUT", "/api/limits/demo", body={"max_usd": "5"})

        job = Job(
            command="train",
            max_hours=1,
            max_usd=Decimal(3),
            experiment="demo",
            repo="repo",
            revision="ab123",
        )
        request = RunRequest(job=job, id="train@0", seed=0)
        quote_body = {
            "experiment": "demo",
            "rent": "gpu",
            "runs": [request.model_dump(mode="json")],
        }
        route = "/api/quote"
        with pytest.raises(EtudeError, match=r"invalid_request.*no pool named 'owned'"):
            control_request(signer, "POST", route, body={**quote_body, "pool": "owned"})
        with pytest.raises(EtudeError, match=r"invalid_request.*no default; name a pool"):
            control_request(
                signer, "POST", route, body={"experiment": "demo", "runs": quote_body["runs"]}
            )
        encoded_archive = b64encode(b"fixture private archive").decode()
        run_body = request.model_dump(mode="json")
        for changed, reason in (
            ({"job": {**job.model_dump(mode="json"), "max_usd": None}}, "job needs max_usd"),
            ({"resume": True}, "no run named"),
            ({"seed": encoded_archive}, r"runs\.0\.seed: Input should be a valid integer"),
            (
                {
                    "job": {
                        **job.model_dump(mode="json"),
                        "prepare": {"command": "setup", "paths": [f"/{encoded_archive}"]},
                    }
                },
                "prepare paths must be within the source",
            ),
        ):
            with pytest.raises(EtudeError, match=f"invalid_request.*{reason}") as error:
                control_request(
                    signer,
                    "POST",
                    "/api/launch",
                    body={
                        **quote_body,
                        "runs": [{**run_body, **changed}],
                        "source_archive": encoded_archive,
                    },
                )
            assert error.value.status == 422 and encoded_archive not in str(error.value)
        with pytest.raises(EtudeError, match=r"invalid source commit.*\[redacted\]") as error:
            control_request(
                signer,
                "POST",
                "/api/launch",
                body={
                    **quote_body,
                    "runs": [
                        {
                            **run_body,
                            "job": {**job.model_dump(mode="json"), "revision": f"/{secret}"},
                        }
                    ],
                    "source_archive": encoded_archive,
                },
            )
        assert secret not in str(error.value) and encoded_archive not in str(error.value)
        log = tmp_path / "sql.log"
        mark = log.stat().st_size
        with pytest.raises(
            EtudeError,
            match="^ondemand_offer_unavailable: no cached offer for on-demand 'gpu' yet$",
        ) as missing_offer:
            control_request(signer, "POST", "/api/quote", body=quote_body)
        assert missing_offer.value.status == 409
        missing_offer_sql = log.read_bytes()[mark:]
        assert all(
            verb not in missing_offer_sql
            for verb in (b"UPDATE ", b"INSERT ", b"DELETE ", b"COMMIT")
        )
        now = datetime.now(UTC)
        launcher = PostgresLauncherStore(db)
        assert launcher.record_ondemand_offer(
            launcher.ondemand("gpu"),
            Offer.unavailable(
                f"region is full\nProvider request https://provider.invalid/{secret} was refused"
            ),
            now - timedelta(seconds=1),
        )
        raw_quote = json.dumps(quote_body).encode()
        quote_route = "/api/quote"
        assert _control_http(
            origin,
            "POST",
            quote_route,
            signer.control_grant("POST", quote_route, raw_quote),
            raw_quote,
        ) == (
            409,
            {
                "code": "quote_unavailable",
                "message": "cannot launch on gpu: region is full Provider request [redacted URL] "
                "was refused",
            },
        )
        assert launcher.record_ondemand_offer(
            launcher.ondemand("gpu"),
            Offer(available=True, hardware=None, usd_per_hour=Decimal(1)),
            now,
        )
        quote = control_request(signer, "POST", "/api/quote", body=quote_body)
        assert quote["ask_usd"] == "3"
        assert datetime.fromisoformat(str(quote["offer_observed_at"])) == now
        assert db.execute("SELECT count(*) FROM launches").fetchone() == (0,)

        def submit(seed: int) -> tuple[int, dict[str, object]]:
            run = RunRequest(job=job, id=f"train@{seed}", seed=seed)
            raw = json.dumps(
                {
                    **quote_body,
                    "runs": [run.model_dump(mode="json")],
                    "source_archive": b64encode(f"staged archive {seed}".encode()).decode(),
                }
            ).encode()
            route = "/api/launch"
            return _control_http(
                origin, "POST", route, signer.control_grant("POST", route, raw), raw
            )

        with ThreadPoolExecutor(max_workers=2) as workers:
            replies = sorted(workers.map(submit, (0, 1)), key=lambda reply: reply[0])
        (admitted_status, admitted), (refused_status, refused) = replies
        assert admitted_status == 200
        assert refused_status == 409 and refused == {
            "code": "experiment_limit_exceeded",
            "message": "experiment 'demo' is limited to $5.00: $3.00 committed ($3.00 in flight)"
            " and this launch asks $3.00. Use `etude limit set demo --max-usd D` to raise the limit",
            "experiment": "demo",
            "max_usd": "5",
            "committed_usd": "3",
            "reserved_usd": "3",
            "ask_usd": "3",
        }
        assert db.execute("SELECT body ->> 'state' FROM launches ORDER BY 1").fetchall() == [
            ("admitted",),
            ("failed",),
        ]
        (run,) = launcher.waiting("gpu")
        assert db.execute("SELECT uid,owner,attempt_state FROM runs").fetchall() == [
            (run.uid, "alice", "queued")
        ]
        archive = f"staged archive {run.seed}".encode()
        assert db.execute("SELECT sha256,body FROM source_archives").fetchall() == [
            (sha256(archive).hexdigest(), archive)
        ]
        assert launcher.staged_source_archive(sha256(archive).hexdigest()) == archive
        mark = log.stat().st_size
        status = control_request(signer, "GET", "/api/status")
        queries = log.read_bytes()[mark:].decode()
        # Seven of these read the default target, pools and held machines' statuses;
        # one reads waiting and refused rental requests.
        assert queries.count(": SELECT") + queries.count(": WITH") == 18
        assert all(table not in queries for table in ("source_archives", "run_files", "run_charts"))
        assert status["runs"] == admitted["runs"]
        assert isinstance(admitted["runs"], list)
        assert status["pools"] == [] and admitted["runs"][0]["pool"] is None
        assert status["warning"] == "work is waiting and no pass has completed in 30 seconds"
        assert status["rentals"] == []
        assert isinstance(status["diagnostics"], list)
        (diagnostic,) = status["diagnostics"]
        assert (
            diagnostic["operation"] == "admission" and refused["message"] in diagnostic["message"]
        )
        run_path = f"/runs/{run.uid}"
        cancel = run_path + "/cancel"
        for path in ("/experiments/demo", "/experiments/demo/status"):
            page = _get(origin + path)
            assert "$3.00 of $5.00 committed ($3.00 in flight)" in page
            assert f'action="{cancel}"' in page and ">queued</span>" in page
            assert status["warning"] in page
        run_page = _get(origin + run_path)
        assert f'action="{cancel}"' in run_page
        assert "No evidence received yet." in run_page and ">queued</span>" in run_page
        assert status["warning"] in _get(origin + "/machines")
        launcher.record_provisioner_pass(now, {})
        status = control_request(signer, "GET", "/api/status")
        assert (
            status["warning"] is None
            and status["provisioner_last_pass_at"] == quote["offer_observed_at"]
        )
        assert "no pass has completed" not in _get(origin + "/experiments/demo/status")
        db.execute(
            "UPDATE launcher_settings SET value=%s WHERE name='provisioner_last_pass_at'",
            ((now - timedelta(seconds=31)).isoformat(),),
        )
        assert "no pass has completed" in _get(origin + "/machines/status")

        with pytest.raises(EtudeError, match="run_not_found"):
            control_request(signer, "POST", "/api/runs/absent/cancel")
        db.execute(
            "INSERT INTO runs(uid,address,experiment,owner) VALUES ('evidence','other/run','other','alice')"
        )
        with pytest.raises(EtudeError, match="run_not_found"):
            control_request(signer, "POST", "/api/runs/other%2Frun/cancel")
        for headers in (
            {"Origin": "https://elsewhere.example", "Sec-Fetch-Site": "same-origin"},
            {"Origin": origin, "Sec-Fetch-Site": "same-site"},
            {"Origin": origin},
            {"Sec-Fetch-Site": "same-origin"},
        ):
            for route in (cancel, "/machines/absent/terminate"):
                assert _browser_ask(origin, route, headers=headers) == (
                    403,
                    None,
                    "server_origin_refused",
                )
        assert launcher.run(run.id).launch.cancel_requested_at is None
        assert _browser_ask(origin, "/runs/evidence/cancel") == (409, None, "run_not_managed")
        assert 'method="post"' not in _get(origin + "/runs/evidence")
        old_home = _get(origin + "/?observe=1")
        assert "1 queued" in old_home.split('data-experiment="demo"', 1)[1].split("</article>")[0]
        snapshot = Snapshot(db)
        plan = query_plan(launcher, lambda: snapshot.rows(None, observe=True))
        assert any("launcher_attempts_run_number_key" in step for step in plan), plan
        assert _browser_ask(
            origin,
            cancel,
            headers={"Referer": origin + "/experiments/demo", "Sec-Fetch-Site": "none"},
        ) == (303, run_path, "")
        requested = launcher.run(run.id).launch.cancel_requested_at
        assert requested is not None
        cancelled = control_request(
            signer, "POST", f"/api/runs/{quote_path(run.id, safe='')}/cancel"
        )
        (standing,) = RunStandings.model_validate(cancelled).runs
        assert standing.status.outcome == "cancelled"
        assert launcher.run(run.id).launch.cancel_requested_at == requested
        assert launcher.waiting("gpu") == ()
        page = _get(origin + "/experiments/demo")
        assert "$0.00 of $5.00 committed" in page and ">cancelled</span>" in page
        assert f'action="{cancel}"' not in page
        home = _get(origin + "/")
        demo_card = home.split('data-experiment="demo"', 1)[1].split("</article>")[0]
        assert "1 cancelled" in demo_card and "1 queued" not in demo_card
        observed = _get(origin + "/?observe=1")
        assert _observation_version(observed) != _observation_version(old_home)
        for path in (
            run_path,
            run_path + "?tab=charts",
            run_path + "?tab=console",
            run_path + "?tab=config",
            "/experiments/demo?tab=console",
            "/experiments/demo?tab=config",
            "/experiments/demo?tab=curves",
        ):
            page = _get(origin + path)
            assert "Cancelled before starting." in page, path
            assert not any(
                f"Waiting for {expected}" in page
                for expected in ("retained console.", "an attempt observation.", "sealed metrics.")
            ), path
        assert run.uid is not None
        public_pages = Pages(Snapshot(db), public=True)
        for tab in ("overview", "charts"):
            public_html = public_pages.run(run.uid, tab=tab)
            assert public_html is not None and "Cancelled before starting." in public_html
            assert "Waiting for sealed metrics." not in public_html
            assert "?tab=console" not in public_html
        assert "no pass has completed" not in _get(origin + "/machines")
        assert secret.encode() not in _dump_postgres(postgres_database)

        uncapped = RunRequest(job=Job(command="train", max_usd=Decimal(3), experiment="uncapped"))
        control_request(
            signer,
            "POST",
            "/api/launch",
            body={
                "experiment": "uncapped",
                "rent": "gpu",
                "runs": [uncapped.model_dump(mode="json")],
            },
        )
        mark = log.stat().st_size
        page = _get(origin + "/experiments/uncapped/status")
        assert "$3.00 committed ($3.00 in flight), no limit" in page
        assert log.read_bytes()[mark:].count(b"FROM billing_hours") == 1
        status = control_request(signer, "GET", "/api/status")
        assert "limits" not in status
        assert isinstance(status["spending"], list)
        assert status["spending"][1] == {
            "experiment": "uncapped",
            "max_usd": None,
            "set_at": None,
            "committed_usd": "3",
            "reserved_usd": "3",
            "estimated": False,
        }
