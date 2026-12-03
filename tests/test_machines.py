"""Verify the outbound registration protocol against the served Postgres registry."""

import os
import platform
import shutil
import signal
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from decimal import Decimal
from http.client import HTTPConnection
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote, urlsplit

import psycopg
import pytest
from alembic import command
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from etude import hardware
from etude.cli import main
from etude.push import (
    MAX_MACHINE_REQUEST_BYTES,
    MachineActiveRun,
    MachineAnnouncement,
    MachineGPU,
    MachineGrant,
    MachineHardware,
    ServerGrant,
)
from etude.server.schema import _migrations
from tests.test_server import _live_server, _wait_for
from tests.test_server import postgres as postgres
from tests.test_server import postgres_database as postgres_database

_ORIGIN = "https://etude.example"
_SECRET = b"fixture"


def _put(
    origin: str,
    machine_id: str,
    token: str | None,
    body: bytes,
    *,
    length: str | None,
    content_type: str = "application/json",
) -> tuple[int, str]:
    url = urlsplit(origin)
    assert url.hostname is not None
    client = HTTPConnection(url.hostname, url.port, timeout=5)
    try:
        client.putrequest("PUT", "/api/machines/" + quote(machine_id, safe=""))
        if token is not None:
            client.putheader("Authorization", "Bearer " + token)
        if length is not None:
            client.putheader("Content-Length", length)
        client.putheader("Content-Type", content_type)
        client.endheaders(body)
        with client.getresponse() as response:
            return response.status, response.read().decode()
    finally:
        client.close()


def test_registry_upgrade_preserves_existing_evidence(postgres_database: str) -> None:
    engine = create_engine(make_url(postgres_database).set(drivername="postgresql+psycopg"))
    try:
        with engine.begin() as connection:
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "observation_store")
    finally:
        engine.dispose()

    with psycopg.connect(postgres_database) as db:
        db.execute("INSERT INTO runs (uid, address, experiment) VALUES ('one','lab/train@0','lab')")
    assert main(["server", "upgrade"]) == 0
    with psycopg.connect(postgres_database) as db:
        assert db.execute("SELECT version_num FROM alembic_version").fetchone() == (
            "machine_registry",
        )
        assert db.execute("SELECT uid, experiment FROM runs").fetchall() == [("one", "lab")]
        assert db.execute("SELECT machine_id FROM machines").fetchall() == []


def test_machine_upsert_replaces_the_announcement_and_recovers_after_deletion(
    postgres: str, tmp_path: Path
) -> None:
    machine_id = "mini at home"
    grant = MachineGrant(origin=_ORIGIN, machine_id=machine_id, exp=int(time.time()) + 60)
    announcement = MachineAnnouncement(
        name="mac-mini",
        provider="example",
        pool="home",
        labels=("apple", "owned"),
        hardware=MachineHardware(
            cpus=16, memory_gb=128, accelerator="metal", gpus=(MachineGPU(name="Apple M4 Max"),)
        ),
        ephemeral=True,
        hourly_rate=Decimal("1.2345"),
        active_runs=(MachineActiveRun(run_uid="abc", attempt_id="attempt"),),
    )
    token = grant.sign(_SECRET)

    def send(url: str, record: MachineAnnouncement) -> None:
        body = record.model_dump_json().encode()
        assert _put(url, machine_id, token, body, length=str(len(body))) == (200, "")

    first = datetime(2000, 1, 1, tzinfo=UTC)
    with _live_server(postgres, None, _SECRET, origin=_ORIGIN) as url:
        send(url, announcement)
        with psycopg.connect(postgres) as db:
            assert db.execute("""
                SELECT machine_id,name,provider,pool,labels,hardware,ephemeral,
                       hourly_rate,state,active_runs,ended_at FROM machines
                """).fetchall() == [
                (
                    machine_id,
                    "mac-mini",
                    "example",
                    "home",
                    ["apple", "owned"],
                    announcement.hardware.model_dump(mode="json"),
                    True,
                    Decimal("1.2345"),
                    "online",
                    [{"run_uid": "abc", "attempt_id": "attempt"}],
                    None,
                )
            ]
            db.execute("UPDATE machines SET registered_at=%s,last_heartbeat_at=%s", (first, first))
        send(url, announcement.model_copy(update={"state": "draining"}))
        with psycopg.connect(postgres) as db:
            assert db.execute(
                """
                SELECT state,registered_at=%s,last_heartbeat_at>%s,ended_at FROM machines
                """,
                (first, first),
            ).fetchall() == [("draining", True, True, None)]
        send(url, announcement.model_copy(update={"state": "offline", "active_runs": ()}))
        with psycopg.connect(postgres) as db:
            assert db.execute("""
                SELECT state,ended_at=last_heartbeat_at,active_runs FROM machines
                """).fetchall() == [("offline", True, [])]
        send(url, announcement)
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT state,ended_at FROM machines").fetchall() == [
                ("online", None)
            ]
            db.execute("DELETE FROM machines")
        send(url, announcement)
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT machine_id,state FROM machines").fetchall() == [
                (machine_id, "online"),
            ]
    assert (tmp_path / "sql.log").read_text().count("INSERT INTO machines") == 5


def test_machine_write_rejects_invalid_grants_and_bodies(postgres: str) -> None:
    grant = MachineGrant(origin=_ORIGIN, machine_id="mini", exp=int(time.time()) + 60)
    attempt = ServerGrant(
        origin=_ORIGIN, run="lab/train@0", run_uid="abc", attempt="one", exp=grant.exp
    )
    body = MachineAnnouncement(name="mini", hardware=MachineHardware()).model_dump_json().encode()
    size = str(len(body))
    token = grant.sign(_SECRET)
    with _live_server(postgres, None, _SECRET, origin=_ORIGIN) as url:
        for signed, machine_id, expected in (
            (None, "mini", (401, "missing_server_grant")),
            (grant.sign(b"wrong"), "mini", (401, "invalid_server_grant")),
            (token.partition(".")[0] + ".é", "mini", (401, "invalid_server_grant")),
            (attempt.sign(_SECRET), "mini", (401, "invalid_server_grant")),
            (token, "another", (403, "server_grant_refused")),
            (
                grant.model_copy(update={"exp": 0}).sign(_SECRET),
                "mini",
                (403, "server_grant_refused"),
            ),
            (
                grant.model_copy(update={"origin": "https://wrong.example"}).sign(_SECRET),
                "mini",
                (403, "server_grant_refused"),
            ),
        ):
            assert _put(url, machine_id, signed, body, length=size) == expected
        for length in (None, "-1"):
            assert _put(url, "mini", token, b"", length=length) == (411, "content_length_required")
        assert _put(url, "mini", token, b"", length=str(MAX_MACHINE_REQUEST_BYTES + 1)) == (
            413,
            "server_file_too_large",
        )
        assert _put(url, "mini", token, b"", length="0", content_type="text/plain") == (
            415,
            "expected_json",
        )
        assert _put(url, "mini", token, b"{}", length="2") == (422, "invalid_server_machine")
    with psycopg.connect(postgres) as db:
        assert db.execute("SELECT machine_id FROM machines").fetchall() == []


def test_worker_join_heartbeats_through_restart_and_drains_on_term(
    postgres: str, tmp_path: Path
) -> None:
    errors = tmp_path / "stderr"
    with ExitStack() as scope, psycopg.connect(postgres, autocommit=True) as db:
        # Record committed state changes so a missed draining write is observable.
        db.execute("""
            CREATE TABLE machine_changes (id bigint GENERATED ALWAYS AS IDENTITY, state text);
            CREATE FUNCTION record_machine_change() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO machine_changes (state) VALUES (NEW.state);
                RETURN NEW;
            END $$;
            CREATE TRIGGER machine_change AFTER INSERT OR UPDATE OF state ON machines
                FOR EACH ROW EXECUTE FUNCTION record_machine_change();
            """)
        server = scope.enter_context(ExitStack())
        url = server.enter_context(_live_server(postgres, None, _SECRET))
        process = scope.enter_context(
            subprocess.Popen(
                [
                    Path(sys.executable).with_name("etude"),
                    "worker",
                    "join",
                    "--name",
                    "mini at home",
                    "--provider",
                    "fixture",
                    "--pool",
                    "home",
                    "--label",
                    "one",
                    "--label",
                    "two",
                    "--ephemeral",
                    "--hourly-rate",
                    "0.1234",
                    "--heartbeat-seconds",
                    "0.25",
                ],
                env={
                    **os.environ,
                    "ETUDE_SERVER_URL": url,
                    "ETUDE_SERVER_SECRET": _SECRET.decode(),
                    "ETUDE_RUN_UID": "abc",
                    "ETUDE_ATTEMPT": "attempt",
                },
                stdout=subprocess.PIPE,
                stderr=scope.enter_context(errors.open("w")),
                text=True,
            )
        )

        def stop_process() -> None:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)

        def has_updates() -> bool:
            return (
                db.execute("SELECT 1 FROM machine_changes OFFSET 1 LIMIT 1").fetchone() is not None
            )

        scope.callback(stop_process)
        _wait_for(has_updates)
        row = db.execute("""
            SELECT machine_id, name, provider, pool, labels, ephemeral, hourly_rate, state,
                   active_runs, last_heartbeat_at > registered_at, hardware FROM machines
            """).fetchone()
        assert row is not None
        assert row[:-1] == (
            "mini at home",
            "mini at home",
            "fixture",
            "home",
            ["one", "two"],
            True,
            Decimal("0.1234"),
            "online",
            [{"run_uid": "abc", "attempt_id": "attempt"}],
            True,
        )
        inventory = MachineHardware.model_validate(row[-1])
        assert inventory.cpus and inventory.memory_gb
        assert inventory.platform == platform.system() and inventory.arch == platform.machine()

        server.close()
        _wait_for(lambda: bool(errors.read_text()))
        db.execute("DELETE FROM machines")
        port = urlsplit(url).port
        assert port is not None
        with _live_server(postgres, None, _SECRET, port=port) as restarted:
            assert restarted == url

            def recovered() -> bool:
                return db.execute("SELECT state FROM machines").fetchone() == ("online",)

            _wait_for(recovered)
            process.send_signal(signal.SIGTERM)
            output, _ = process.communicate(timeout=5)
        assert process.returncode == 0
        assert output.splitlines() == [f"server: {url}/machines"]
        diagnostics = errors.read_text().splitlines()
        assert len(diagnostics) == 1 and diagnostics[0].startswith("Etude Server: ")
        assert db.execute("""
            SELECT state, ended_at=last_heartbeat_at, active_runs FROM machines
            """).fetchall() == [("offline", True, [])]
        assert db.execute("""
            SELECT state FROM machine_changes WHERE state <> 'online' ORDER BY id
            """).fetchall() == [("draining",), ("offline",)]


def test_worker_join_requires_server_configuration(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_SECRET", raising=False)
    assert main(["worker", "join"]) == 1
    assert "set ETUDE_SERVER_URL and ETUDE_SERVER_SECRET" in capsys.readouterr().err


def test_shared_hardware_probe_reports_cuda_inventory(monkeypatch: pytest.MonkeyPatch) -> None:
    def gpu_output(args: list[str], *, text: bool, stderr: int, timeout: float | None) -> str:
        return "Example GPU, 24576\nExample GPU, 24576\nOther GPU, [N/A]\n"

    monkeypatch.setattr(hardware, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(shutil, "which", lambda command: "/fixture/nvidia-smi")
    monkeypatch.setattr(subprocess, "check_output", gpu_output)
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    assert hardware.detect_accelerator() == hardware.Accelerator(
        "cuda",
        (
            hardware.GPU("Example GPU", 24576),
            hardware.GPU("Example GPU", 24576),
            hardware.GPU("Other GPU"),
        ),
    )
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "-1")
    assert hardware.detect_accelerator() == "CUDA_VISIBLE_DEVICES hides GPUs"
