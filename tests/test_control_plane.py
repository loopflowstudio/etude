"""Exercise the shared scheduler against both stores and upgrade real Postgres evidence."""

from collections.abc import Iterator
from contextlib import closing
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

import psycopg
import pytest
from alembic import command
from sqlalchemy import create_engine, make_url

from etude.aws import Credentials
from etude.cli import main
from etude.errors import LauncherError
from etude.launch.database import launcher_file
from etude.launch.executor import ProviderService
from etude.launch.provisioner.machines import Safeguards
from etude.launch.records import (
    Launch,
    LaunchRequest,
    Machine,
    Offer,
    OnDemand,
    Provider,
    Rental,
    Session,
    Stale,
    Storage,
)
from etude.launch.scheduler.loop import Scheduler
from etude.launch.store import LauncherStore
from etude.launch.usage import Transfer
from etude.records import RunRecord, RunSubmission
from etude.server.control import PostgresLauncherStore
from etude.server.schema import _migrations
from etude.server.secrets import read_secret
from etude.spec import Job
from tests.launch.fake import L4, Clock, FakeService, open_database
from tests.test_server import postgres_database as postgres_database


@pytest.fixture(params=("sqlite", "postgres"))
def launcher_store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[LauncherStore]:
    if request.param == "sqlite":
        with closing(open_database(launcher_file(tmp_path))) as store:
            yield store
    else:
        url = str(request.getfixturevalue("postgres_database"))
        assert main(["server", "upgrade"]) == 0
        with psycopg.connect(url, autocommit=True) as db:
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
    (run,) = scheduler.queue(job, rent="l4")
    assert launcher_store.run(run).launch.spec == job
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
            "INSERT INTO join_tokens(token_hash,owner,pool,expires_at) VALUES (%s,'alice','lab',now())",
            ("sha384:" + "a" * 96,),
        )
        db.execute("INSERT INTO machines(name,labels) VALUES ('mini',ARRAY['lab'])")

    assert main(["server", "upgrade"]) == 0
    with psycopg.connect(postgres_database) as db:
        assert db.execute("SELECT version_num FROM alembic_version").fetchone() == (
            "control_plane",
        )
        assert db.execute("SELECT uid,address,owner FROM runs").fetchall() == [
            ("run", "lab/a", "alice")
        ]
        assert db.execute(
            "SELECT run_uid,number,attempt_id,machine_name,session_id FROM attempts"
        ).fetchall() == [("run", 1, "attempt", None, None)]
        assert db.execute("SELECT key_id,owner,wrapped_key FROM issuer_keys").fetchall() == [
            ("issuer", "alice", b"key")
        ]
        assert db.execute("SELECT owner,pool FROM join_tokens").fetchall() == [("alice", "lab")]
        assert db.execute("SELECT name,labels,kind FROM machines").fetchall() == [
            ("mini", ["lab"], "joined")
        ]


def test_postgres_admission_stages_source_and_termination_retains_the_rental(
    postgres_database: str,
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    now = clock()
    archive = b"opaque archive"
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
        run = RunRecord(
            id="demo/train@0",
            uid="source-run",
            experiment="demo",
            submission=RunSubmission(
                spec=Job(command="train", max_hours=1, max_usd=Decimal(5), experiment="demo"),
                rent="l4",
                created_at=now,
                queued=True,
                autorun=True,
            ),
        )
        launch = web.claim_launch(
            Launch(
                id="admission",
                created_at=now,
                requests=(
                    LaunchRequest(
                        run=run.id,
                        fingerprint="fixture",
                        requested_revision=None,
                        experiment="demo",
                    ),
                ),
            ),
            clock,
            lambda requests, at: None,
        )
        web.finish_preparation(launch.id, clock)
        web.launch((run,), launch=launch.id, clock=clock, source_archive=archive)
        assert worker.waiting("l4") == (run,)
        assert worker.pending_source_archive(run.id, storage.name, "source.tar") == archive
        worker.record_source_upload(sha256(archive).hexdigest(), storage.name, "source.tar", now)
        assert worker.pending_source_archive(run.id, storage.name, "source.tar") is None
        assert worker.pending_source_archive(run.id, storage.name, "other.tar") == archive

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
            cap_usd=Decimal(1),
            deadline=now + timedelta(hours=1),
        )
        with worker.lock("l4", clock) as acquired:
            assert acquired
            with web.lock("l4", clock) as competing:
                assert not competing
            worker.plan(session, rented=machine, rental=rental)
        web.request_terminate(machine.name, now)
        web.request_terminate(machine.name, now + timedelta(seconds=1))
        requested = worker.session(session.id)
        assert requested.terminate_requested_at == now and requested.ended_at is None
        assert worker.rentals(held_only=True) == (rental,)
        with pytest.raises(Stale):
            worker.confirm_ended(session, now)
        worker.confirm_ended(requested, now)
        assert web.machine(machine.name).deleted_at == now
        assert web.rentals(held_only=True) == ()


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
