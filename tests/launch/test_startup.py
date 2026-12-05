"""Startup policy persists once and does not turn slowness into duplicate work."""

from datetime import UTC, datetime, timedelta, tzinfo
from decimal import Decimal
from pathlib import Path
from typing import Self

import pytest
from pydantic import ValidationError

from etude.launch import client
from etude.launch.environment import install, startup_timeout
from etude.launch.errors import LaunchError
from etude.launch.logging import Console
from etude.launch.provisioner.providers import startup
from etude.launch.provisioner.providers.package import program_archive
from etude.launch.provisioner.providers.runpod import machines
from etude.launch.records import Pool
from etude.launch.schemas import Observation
from etude.spec import Job
from tests.launch.fake import bench, open_store
from tests.launch.test_runpod_machines import cloud
from tests.served import operating


@pytest.mark.parametrize("seconds", [600, 30, None])
def test_startup_policy_survives_restart_and_ondemand_changes(
    monkeypatch: pytest.MonkeyPatch, seconds: float | None
) -> None:
    b = bench()
    monkeypatch.setattr(b.service, "started", lambda session: False)
    monkeypatch.setattr(b.service, "observe", lambda session: Observation(alive=True, progress=()))
    with operating(b.url, monkeypatch):
        server = client.server()
        server.set_startup("l4", seconds)
        (run,) = client.launch(
            Job(
                experiment="startup",
                command="train",
                max_hours=1,
                max_usd=Decimal(1),
                max_attempts=1,
            ),
            rent="l4",
        )
        b.scheduler.tick()
        (attempt,) = b.scheduler.attempts(run)
        session = b.store.session(attempt.session)
        server.set_startup("l4", 1)
    expected = None if seconds is None else b.clock() + timedelta(seconds=seconds)
    assert session.startup_deadline == expected
    reopened = open_store(b.url)
    assert reopened.session(session.id).startup_deadline == expected
    assert reopened.ondemand("l4").startup_seconds == 1
    b.run((seconds or 600) - 1)
    assert b.store.machine(session.machine).deleted_at is None
    b.run(2)
    assert (b.store.machine(session.machine).deleted_at is None) == (seconds is None)
    assert b.service.creates == 1


def test_startup_uses_rental_limit_even_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETUDE_STARTUP_DEADLINE", "")
    monkeypatch.delenv("ETUDE_DEADLINE", raising=False)
    assert startup_timeout() is None
    monkeypatch.setenv("ETUDE_DEADLINE", (datetime.now(UTC) - timedelta(seconds=1)).isoformat())
    with pytest.raises(TimeoutError, match="rental deadline"):
        startup_timeout()


@pytest.mark.parametrize("seconds", [0, -1, float("inf"), float("nan")])
def test_invalid_startup_allowance_is_rejected(seconds: float) -> None:
    with pytest.raises(ValidationError):
        Pool(name="invalid", startup_seconds=seconds)


def test_install_output_arrives_before_exit_with_no_default_cutoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "bootstrap.log"
    gate = tmp_path / "continue"
    uv = tmp_path / "uv"
    uv.write_text(f'#!/bin/sh\necho preparing\nwhile [ ! -e "{gate}" ]; do sleep 0.01; done\n')
    uv.chmod(0o700)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.setenv("ETUDE_LOG_PATH", str(log))
    monkeypatch.delenv("ETUDE_STARTUP_DEADLINE", raising=False)
    monkeypatch.delenv("ETUDE_DEADLINE", raising=False)
    monkeypatch.setattr("shutil.which", lambda name: str(uv))
    elapsed = 0.0
    collect = Console.write

    def output(self: Console, body: bytes, *, final: bool = False) -> None:
        nonlocal elapsed
        collect(self, body, final=final)
        if b"preparing" in body:
            assert "preparing" in log.read_text()
            elapsed = 200
            gate.touch()

    monkeypatch.setattr("etude.launch.environment.time.monotonic", lambda: elapsed)
    monkeypatch.setattr(Console, "write", output)
    root = install(program_archive())
    assert (root / "ready").exists()
    assert "unlimited" in log.read_text() and "completed" in log.read_text()


@pytest.mark.parametrize("elapsed_seconds", [400, 700])
def test_delayed_preparation_cannot_create_after_authority_or_startup_expires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, elapsed_seconds: int
) -> None:
    b = cloud(tmp_path)
    origin = datetime.now(UTC)
    elapsed = 0

    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> Self:
            return cls.fromtimestamp(origin.timestamp() + elapsed, tz=UTC)

    def prepare() -> bytes:
        nonlocal elapsed
        elapsed = elapsed_seconds
        return b"fixture client archive"

    monkeypatch.setattr(startup, "program_archive", prepare)
    monkeypatch.setattr(machines, "datetime", Clock)
    monkeypatch.setattr(b.scheduler, "_clock", Clock.now)
    with pytest.raises(LaunchError):
        b.scheduler.launch(Job(command="true", max_hours=1, max_usd=Decimal(1)), rent="l4")
    assert elapsed == elapsed_seconds
    assert b.provider.creates == 0
