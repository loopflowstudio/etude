"""Exercise the local bootstrap through Etude's foreground command."""

import os
import signal
import stat
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from select import select
from socket import socket
from tempfile import TemporaryFile
from time import monotonic
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import urlopen

import psycopg
import pytest

from etude.cli import main
from etude.join import Membership
from etude.launch.client import ServerClient
from etude.launch.records import Capacity, Pool, Target
from etude.push import IssuerKey, ServerSigner
from etude.server.control import PostgresLauncherStore
from etude.server.keys import create_key, generate_encryption_key, list_join_tokens, list_keys
from etude.spec import Job
from tests.postgres import fresh_database


@pytest.fixture
def local_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for setting in (
        "ETUDE_SERVER_DATABASE_URL",
        "ETUDE_SERVER_URL",
        "ETUDE_SERVER_KEY",
        "ETUDE_SERVER_ENCRYPTION_KEY",
        "ETUDE_JOIN_TOKEN",
    ):
        monkeypatch.delenv(setting, raising=False)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.setenv("ETUDE_MACHINE", "test-laptop")
    return tmp_path


@dataclass(frozen=True)
class Running:
    parent: subprocess.Popen[bytes]
    signer: ServerSigner


def _shell(*args: str) -> list[str]:
    return [sys.executable, "-P", "-m", "etude", *args]


@contextmanager
def _running(
    *args: str, stop: signal.Signals = signal.SIGINT, expected: int = 0
) -> Iterator[Running]:
    with (
        TemporaryFile() as diagnostics,
        subprocess.Popen(
            _shell("server", "up", "--poll-seconds", "0.2", "--startup-seconds", "45", *args),
            stdout=subprocess.PIPE,
            stderr=diagnostics,
        ) as parent,
    ):
        assert parent.stdout is not None
        out = b""
        try:
            deadline = monotonic() + 90
            while b"export ETUDE_SERVER_KEY=" not in out or not out.endswith(b"\n"):
                if not select([parent.stdout], [], [], max(0, deadline - monotonic()))[0]:
                    pytest.fail("etude server up did not publish its exports")
                chunk = os.read(parent.stdout.fileno(), 4096)
                if not chunk:
                    break
                out += chunk
            exports = [line for line in out.decode().splitlines() if line.startswith("export ")]
            assert len(exports) == 2, "missing client exports"
            # Paste the exports into a shell elsewhere, as a client would.
            script = "\n".join([*exports, 'echo "$ETUDE_SERVER_URL $ETUDE_SERVER_KEY"'])
            origin, key = subprocess.check_output(["sh", "-c", script], cwd="/", text=True).split()
            secret = key.rsplit(":", 1)[1].encode()
            leaked = secret in out
            assert not leaked, "the admin key was printed"
            yield Running(parent, ServerSigner(origin, IssuerKey.parse(key)))
        finally:
            if parent.poll() is None:
                parent.send_signal(stop)
            try:
                result = parent.wait(timeout=25)
            except subprocess.TimeoutExpired:
                parent.kill()
                parent.wait()
                raise
            diagnostics.seek(0)
            log = diagnostics.read().decode(errors="replace")
            assert result == expected, log
            assert "external Postgres" not in log
            assert "etudeenc_" not in log and "etudejoin_" not in log


def _children(parent_pid: int) -> dict[str, int]:
    listed = subprocess.check_output(["ps", "-axo", "pid=,ppid=,command="], text=True)
    return {
        command.split("-m etude server ")[1].split()[0]: int(pid)
        for line in listed.splitlines()
        if line.strip()
        for pid, parent, command in [line.split(maxsplit=2)]
        if int(parent) == parent_pid and "-m etude server " in command
    }


def _health(origin: str) -> str:
    with urlopen(origin + "/healthz", timeout=5) as response:
        return bytes(response.read()).decode()


def test_up_reuses_local_postgres_and_keys_and_releases_its_locks(local_home: Path) -> None:
    directory = local_home / "server"
    postmaster = local_home / "postgres" / "postmaster.pid"
    with _running("--port", "0") as first:
        assert _health(first.signer.origin) == "ok"
        assert postmaster.is_file()
        assert stat.S_IMODE(directory.stat().st_mode) == 0o700
        keys = {path: path.read_bytes() for path in directory.glob("*.key")}
        assert {path.name for path in keys} == {"admin.key", "encryption.key"}
        assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in keys)
        assert not (local_home / "machine.json").exists()
        assert ServerClient(first.signer).overview().pools == ()

        duplicate = subprocess.run(
            _shell("server", "up", "--port", "0"), capture_output=True, timeout=10, check=False
        )
        assert duplicate.returncode == 1
        assert b"etude server up is already running" in duplicate.stderr
        subprocess.run(_shell("server", "upgrade"), capture_output=True, timeout=15, check=True)
        listed = list_keys(None)
    assert not postmaster.exists()

    with _running("--port", "0", stop=signal.SIGTERM) as second:
        assert _health(second.signer.origin) == "ok"
        assert first.signer.key == second.signer.key
        assert listed == list_keys(None)
        assert all(path.read_bytes() == text for path, text in keys.items())
    assert not postmaster.exists()


def test_up_join_runs_a_queued_job_and_reuses_membership(
    local_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A stale token in the invoking shell must not replace a live membership.
    monkeypatch.setenv("ETUDE_JOIN_TOKEN", "stale-token")
    with _running("--port", "0", "--join") as running:
        signer = running.signer
        client = ServerClient(signer)
        overview = client.overview()
        assert overview.default_target == Target(pool="local")
        assert [(pool.name, pool.capacity) for pool in overview.pools] == [("local", None)]
        assert [(machine.machine.name, machine.state) for machine in overview.machines] == [
            ("test-laptop", "available")
        ]
        (run,) = client.launch(
            Job(command="echo from-local-pool", experiment="bootstrap", max_hours=0.01)
        )
        (finished,) = client.wait(run, every=0.2, timeout=35)
        assert finished.outcome == "succeeded"
        assert client.overview().provisioner_last_pass_at is not None
        (standing,) = client.standing(runs=(run,))
        assert standing.record.uid is not None
        with urlopen(f"{signer.origin}/runs/{standing.record.uid}", timeout=5) as response:
            assert response.status == 200
        tokens = list_join_tokens(None)
        assert len(tokens) == 1 and tokens[0].used_at is not None
        keys = list_keys(None)
        assert [key.role for key in keys if key.kid == signer.key.kid] == ["admin"]
        membership = local_home / "machine.json"
        saved = membership.read_bytes()
    port = urlsplit(signer.origin).port
    assert port is not None
    with _running("--port", str(port), "--join") as again:
        assert _health(again.signer.origin) == "ok"
        assert membership.read_bytes() == saved
        assert list_keys(None) == keys
        assert list_join_tokens(None) == tokens


def test_up_refuses_to_replace_a_membership_for_another_server(
    local_home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    membership = local_home / "machine.json"
    original = Membership(
        origin="https://team.example", name="owned", key=IssuerKey.generate().text()
    ).model_dump_json()
    membership.write_text(original)
    assert main(["server", "up", "--join"]) == 1
    failure = capsys.readouterr()
    assert "joined to team.example as owned" in failure.err
    assert "would replace that membership" in failure.err
    assert not failure.out
    assert membership.read_text() == original
    assert not (local_home / "postgres").exists()


def test_up_join_cannot_send_a_token_to_another_server(
    local_home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_SERVER_URL", "https://team.example")
    assert main(["server", "up", "--join"]) == 1
    assert "unset ETUDE_SERVER_URL" in capsys.readouterr().err
    assert not (local_home / "postgres").exists()


def test_up_never_creates_a_new_wrapping_key_for_existing_issuers(
    local_home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    url = fresh_database()
    with monkeypatch.context() as setup:
        setup.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
        create_key(url, IssuerKey.generate(), owner="another admin", role="admin")
    assert main(["server", "up", "--database-url", url]) == 1
    assert "ETUDE_SERVER_ENCRYPTION_KEY" in capsys.readouterr().err
    assert not list((local_home / "server").glob("*.key"))
    assert len(list_keys(url)) == 1


@pytest.mark.parametrize("mode", [0o600, 0o644])
def test_up_refuses_mismatched_or_nonprivate_admin_key(
    local_home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], mode: int
) -> None:
    url = fresh_database()
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    create_key(url, IssuerKey.generate(), owner="existing admin", role="admin")
    directory = local_home / "server"
    directory.mkdir(mode=0o700)
    admin = directory / "admin.key"
    admin.write_text(IssuerKey.generate().text())
    admin.chmod(mode)
    assert main(["server", "up", "--database-url", url]) == 1
    rejected = capsys.readouterr()
    assert ("not an active admin key" if mode == 0o600 else "chmod 600") in rejected.err
    assert not rejected.out
    assert len(list_keys(url)) == 1


def test_up_uses_configured_key_and_preserves_existing_pool_and_default(
    local_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = fresh_database()
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    directory = local_home / "server"
    directory.mkdir(mode=0o700)
    # A configured keyring completely owns encryption, even if the file is unreadable.
    encryption = directory / "encryption.key"
    encryption.symlink_to("nonexistent")
    custom = Capacity(vcpus=3)
    with psycopg.connect(url) as db:
        store = PostgresLauncherStore(db)
        store.add_pool(Pool(name="local", capacity=custom))
        store.add_pool(Pool(name="chosen"))
        store.set_default_target(Target(pool="chosen"))
    with _running("--port", "0", "--database-url", url, "--join") as running:
        overview = ServerClient(running.signer).overview()
        assert overview.default_target == Target(pool="chosen")
        assert {pool.name: pool.capacity for pool in overview.pools} == {
            "local": custom,
            "chosen": None,
        }
        assert encryption.is_symlink()


def test_up_children_ignore_modules_in_the_calling_directory(
    local_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = local_home / "project"
    project.mkdir()
    (project / "etude.py").write_text("raise SystemExit('imported from the calling directory')")
    monkeypatch.chdir(project)
    monkeypatch.delenv("PYTHONPATH", raising=False)
    with _running("--port", "0") as running:
        assert _health(running.signer.origin) == "ok"


def test_up_exits_when_a_child_dies(local_home: Path) -> None:
    with _running("--port", "0", expected=1) as running:
        provisioner = _children(running.parent.pid)["provisioner"]
        os.kill(provisioner, signal.SIGKILL)
        assert running.parent.wait(timeout=20) == 1
    assert not (local_home / "postgres" / "postmaster.pid").exists()


def test_up_stops_its_children_when_the_terminal_hangs_up(local_home: Path) -> None:
    with _running("--port", "0", stop=signal.SIGHUP) as running:
        origin = running.signer.origin
    with pytest.raises(URLError):
        _health(origin)
    assert not (local_home / "postgres" / "postmaster.pid").exists()


def test_up_releases_postgres_after_an_earlier_run_was_killed(local_home: Path) -> None:
    postmaster = local_home / "postgres" / "postmaster.pid"
    with _running("--port", "0", expected=-signal.SIGKILL) as killed:
        children = _children(killed.parent.pid)
        killed.parent.kill()
        killed.parent.wait(timeout=10)
        for pid in children.values():
            os.kill(pid, signal.SIGKILL)
    assert postmaster.is_file()
    with _running("--port", "0"):
        pass
    assert not postmaster.exists()


def test_up_reports_an_unreachable_database_without_a_traceback(
    local_home: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["server", "up", "--database-url", "postgresql://nobody@127.0.0.1:1/none"]) == 1
    failure = capsys.readouterr().err
    assert "could not connect to Etude Server Postgres" in failure
    assert "Traceback" not in failure


def test_up_refuses_a_web_bind_failure_without_leaving_postgres(local_home: Path) -> None:
    with socket() as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        result = subprocess.run(
            _shell("server", "up", "--port", str(occupied.getsockname()[1])),
            capture_output=True,
            timeout=35,
            check=False,
        )
    assert result.returncode == 1
    assert b"[web] " in result.stderr
    assert b"web exited unexpectedly" in result.stderr
    assert b"export ETUDE_SERVER_KEY" not in result.stdout
    assert not (local_home / "postgres" / "postmaster.pid").exists()
