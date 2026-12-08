"""Count work along the CLI, Web and provisioner paths, never elapsed time."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from base64 import b64encode
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from etude.aws import Keys
from etude.cli import launch, main, server_app
from etude.launch import cli
from etude.launch import client as client_module
from etude.launch.client import server
from etude.launch.commands import Kind
from etude.launch.provisioner.providers.runpod.http import PodHTTP
from etude.launch.schemas import Packet
from etude.launch.usage import Transfer
from etude.push import control_request
from etude.s3 import Bucket, put
from etude.server import sources as server_sources
from etude.spec import Job
from etude.transport import HTTPReply
from tests.launch.counting import Counting, Counts, query_plan
from tests.launch.fake import Bench, bench, set_ceiling, submit
from tests.launch.test_source import repository  # noqa: F401
from tests.served import operating

_APPS = (
    cli.app,
    cli.pool_app,
    cli.ondemand_app,
    cli.limit_app,
    cli.machine_app,
    cli.provider_app,
    cli.storage_app,
)
_EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "prototype.py"
_OFFLINE_READS = {
    "check_experiment": ["check", str(_EXAMPLE)],
    "guide": ["guide"],
}


def _active_rentals(count: int) -> tuple[Bench, tuple[str, ...]]:
    b = bench(max_machines=count)
    ids = submit(
        b.scheduler,
        Job(command="true", experiment="study", name="base", max_hours=1, max_usd=Decimal(1)).runs(
            *range(count)
        ),
        rent="l4",
    )
    b.scheduler.tick()
    b.run(1)
    return b, ids


@pytest.mark.parametrize("count", [1, 10])
def test_live_session_costs(count: int, monkeypatch: pytest.MonkeyPatch) -> None:
    b, ids = _active_rentals(count)
    counting = Counting(b.store, b.service)
    results: dict[str, Counts] = {}
    with operating(b.url, monkeypatch):
        for argv in (
            ["status", *ids],
            ["runs"],
            ["logs", "--experiment", "study", "--job", "base"],
        ):
            with counting.record():
                assert main(argv) == 0
                results[argv[0]] = counting.snapshot()
    with counting.record():
        b.scheduler.tick()
        results["tick"] = counting.snapshot()
    assert results == {
        "status": Counts(http=1, database=14 * count + 4),
        "runs": Counts(http=1, database=13 * count + 5),
        "logs": Counts(http=1, database=9),
        "tick": Counts(provider=count, bucket=count, database=17 * count + 12),
    }


def test_command_kinds() -> None:
    assert getattr(launch, "command_kind", None) is Kind.ask
    for commands in (*_APPS, server_app):
        for command in commands.registered_commands:
            assert command.callback is not None
            assert isinstance(getattr(command.callback, "command_kind", None), Kind)


def test_ask_and_wait_have_no_provisioner_effects(monkeypatch: pytest.MonkeyPatch) -> None:
    b = bench()
    set_ceiling(b.scheduler, "demo", Decimal(1))
    counting = Counting(b.store, b.service)
    with operating(b.url, monkeypatch):
        client = server()
        with counting.record():
            (run,) = client.launch(
                Job(command="true", experiment="demo", max_hours=1, max_usd=Decimal(1)), rent="l4"
            )
            ask = counting.snapshot()
        assert b.scheduler.read(run).phase == "queued"
        with counting.record():
            with pytest.raises(TimeoutError, match=run):
                client.wait(run, timeout=0)
            wait = counting.snapshot()
    assert (ask, wait) == (Counts(http=1, database=13), Counts(http=1, database=7))


@pytest.mark.parametrize("history", [1, 128])
def test_refusal_status_and_pause_query_counts(history: int) -> None:
    b = bench()
    b.service.refuse = 1
    (run,) = submit(b.scheduler, Job(command="true", max_hours=1, max_usd=Decimal(1)), rent="l4")
    b.scheduler.tick()
    b.join("history")
    old = b.clock() - timedelta(days=1)
    with b.store._db.cursor() as cursor:
        cursor.executemany(
            """INSERT INTO sessions(id, machine, planned_at, refused_at, refusal, autorun)
               VALUES (%s, 'history', %s, %s, 'no capacity', true)""",
            [(f"history-{index}", old, old) for index in range(history - 1)],
        )
        cursor.execute("UPDATE launcher_attempts SET number=%s WHERE run=%s", (history, run))
        cursor.executemany(
            """INSERT INTO launcher_attempts(id, run, session, machine, number, position,
                   limit_seconds, limit_kind, outcome, cause, added)
               VALUES (%s, %s, %s, 'history', %s, 0, 3600, 'out_of_time', 'lost',
                   'capacity_refused', false)""",
            [(f"old-{i}", run, f"history-{i}", i + 1) for i in range(history - 1)],
        )
    counting = Counting(b.store, b.service)
    since = b.clock() - timedelta(seconds=60)
    results: dict[str, Counts] = {}
    with counting.record():
        assert "provider refused: no capacity" in str(b.scheduler.read(run))
        results["status"] = counting.snapshot()
    with counting.record():
        (refused,) = b.store.recent_refusals("l4", since, limit=1)
        assert refused.refusal == "no capacity"
        results["pause"] = counting.snapshot()
    with counting.record():
        assert [record.id for record in b.store.waiting("l4")] == [run]
        results["waiting"] = counting.snapshot()
    with counting.record():
        b.scheduler.tick()
        results["before"] = counting.snapshot()
    assert b.service.creates == 1
    b.clock.advance(60)
    with counting.record():
        b.scheduler.tick()
        results["after"] = counting.snapshot()
    assert b.scheduler.attempts(run)[-1].number == history + 1
    assert b.scheduler.read(run).attempts == 1
    assert results == {
        "status": Counts(database=6),
        "pause": Counts(database=1),
        "waiting": Counts(database=1),
        "before": Counts(database=27),
        "after": Counts(provider=3, bucket=1, database=68),
    }
    refusal = query_plan(b.store, lambda: b.store.recent_refusals("l4", since, limit=1))
    assert any("session_refusals" in step for step in refusal), refusal
    waiting = query_plan(b.store, lambda: b.store.waiting("l4"))
    assert not any("Seq Scan on launcher_attempts" in step for step in waiting), waiting


def test_several_run_git_and_database_counts(
    repository: tuple[Path, Path],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, _ = repository
    b = bench()
    set_ceiling(b.scheduler, "demo", Decimal(3))
    counting = Counting(b.store, b.service)
    objects: dict[str, bytes] = {}

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        address = urlsplit(url)
        key = f"{address.netloc}{address.path}"
        if method == "PUT":
            assert body is not None
            if key in objects:
                return HTTPReply(412, b"")
            objects[key] = body
            return HTTPReply(200, b"")
        found = objects.get(key)
        if found is None:
            return HTTPReply(404, b"")
        return HTTPReply(
            200,
            b"",
            {
                "content-length": str(len(found)),
                "x-amz-checksum-sha256": b64encode(sha256(found).digest()).decode(),
            },
        )

    transport = counting.transport("bucket", send)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "fixture")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fixture")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.setattr(server_sources, "Bucket", partial(Bucket, send=transport))
    monkeypatch.setattr(client_module, "put", partial(put, send=transport))
    with operating(b.url, monkeypatch):
        client = server()
        with counting.record():
            runs = client.launch(
                Job(
                    command="true",
                    experiment="demo",
                    repo=str(repo),
                    max_hours=1,
                    max_usd=Decimal(1),
                ).runs(1, 2, 3),
                rent="l4",
            )
            result = counting.snapshot()
    assert len(runs) == 3 and tuple(run.id for run in b.store.runs()) == runs
    assert result == Counts(
        bucket=3, http=2, git=58, database=36
    )  # 19 git calls per run, one archive, plan HEAD + direct PUT + admit HEAD


_REMOTE_FORBIDDEN = (
    "numpy",
    "duckdb",
    "websockets",
    "psycopg",
    "sqlite3",
    "cryptography",
    "etude.server",
    "etude.launch.scheduler",
    "etude.launch.provisioner",
    "etude.launch.worker",
)


@pytest.mark.parametrize(
    ("command", "count", "forbidden"),
    [
        (["--help"], 8, ("numpy", "pydantic", "etude.launch.scheduler", "etude.launch.worker")),
        (["worker", "--help"], 8, ("numpy", "pydantic", "etude.launch.worker")),
        (["server", "--help"], 8, ("pydantic", "etude.server")),
        (["machine", "join", "--help"], 8, ("numpy", "pydantic", "etude.launch.worker")),
        (["guide"], 8, ("numpy", "pydantic", "psycopg", "etude.server")),
        (["pools"], 36, _REMOTE_FORBIDDEN),
        (
            ["worker", "{directory}"],
            36,
            tuple(
                prefix
                for prefix in _REMOTE_FORBIDDEN
                if prefix not in {"etude.launch.worker", "etude.launch.provisioner"}
            )
            + ("etude.launch.client",),
        ),
    ],
)
def test_command_import_counts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: list[str],
    count: int,
    forbidden: tuple[str, ...],
) -> None:
    home = tmp_path / "home"
    source = Path(__file__).resolve().parents[2] / "src"
    if command[0] == "worker" and "--help" not in command:
        packet = Packet(
            session="empty",
            deadline=datetime.now(UTC) + timedelta(seconds=10),
            work=(),
            kept=False,
            autorun=False,
            cap_usd=Decimal(0),
        )
        (tmp_path / "packet.json").write_text(packet.model_dump_json())
    args = [value.format(directory=tmp_path) for value in command]
    with operating(bench().url, monkeypatch) if command == ["pools"] else nullcontext():
        done = subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys,json; from etude.cli import main; "
                f"result=main({args!r}); print(json.dumps(sorted(sys.modules))); "
                "sys.exit(result)",
            ],
            env={**os.environ, "PYTHONPATH": str(source), "ETUDE_HOME": str(home)},
            capture_output=True,
            text=True,
            timeout=20,
        )
    assert done.returncode == 0, done.stderr
    modules = json.loads(done.stdout.splitlines()[-1])
    loaded = [name for name in modules if name.startswith("etude")]
    assert not [
        name
        for name in modules
        if any(name == prefix or name.startswith(prefix + ".") for prefix in forbidden)
    ]
    assert len(loaded) == count, loaded
    assert {name for name in loaded if name.startswith("etude.train")} <= {
        "etude.train",
        "etude.train.cli",
    }
    assert not home.exists()


def test_reads_need_only_one_request_and_no_provider_keys(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, (run,) = _active_rentals(1)
    b.scheduler.logs(run=run, refresh=True)
    demand = b.store.ondemand("l4")
    assert b.store.record_ondemand_offer(demand, b.service.offer(), datetime.now(UTC))
    monkeypatch.delenv("RUNPOD_API_KEY", raising=False)
    machine = b.store.sessions()[0].machine
    reads = {
        "status": (["status", run], 18),
        "history": (["runs"], 18),
        "pools": (["pools"], 19),
        "ondemands": (["ondemands"], 19),
        "machines": (["machines", "--all"], 8),
        "providers": (["providers"], 19),
        "storages": (["storages"], 19),
        "availability": (["availability", "l4"], 19),
        "usage": (["usage", "--machine", machine], 4),
        "limits": (["limits"], 4),
        "logs": (["logs", "--run", run], 9),
        "list_reports": (["reports"], 6),
    }
    declared = {
        command.callback.__name__
        for commands in _APPS
        for command in commands.registered_commands
        if command.callback is not None
        and getattr(command.callback, "command_kind", None) == Kind.read
    }
    assert set(reads) | _OFFLINE_READS.keys() == declared
    counting = Counting(b.store, b.service)
    results: dict[str, Counts] = {}
    with operating(b.url, monkeypatch):
        for name, (argv, _) in reads.items():
            with counting.record():
                assert main(argv) == 0, argv
                results[name] = counting.snapshot()
            out = capsys.readouterr().out
            match name:
                case "logs":
                    assert "[job machine=" in out and "; observed=" in out
                case "availability":
                    assert "asked " in out
                case "usage":
                    assert "no retained transfer observations" in out
                case _:
                    assert out.splitlines()[-1].startswith("read at "), argv
    assert results == {name: Counts(http=1, database=sql) for name, (_, sql) in reads.items()}


def test_usage_probes_scoped_transfers_and_keeps_shared_events_separate(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, (own, other) = _active_rentals(2)
    a, c = (b.scheduler.attempts(run)[0] for run in (own, other))
    at = b.clock()
    for identity, run, session, machine in (
        ("direct", own, None, a.machine),
        ("shared", None, a.session, None),
        ("other-run", other, a.session, None),
        ("other-session", None, c.session, None),
        ("explicit-owner", own, a.session, c.machine),
        ("unattributed", None, None, None),
    ):
        b.store.retain_transfer(
            Transfer(
                id=identity,
                observed_at=at,
                backend="fixture",
                key=identity,
                operation="GET",
                purpose="input",
                session=session,
                machine=machine,
                run=run,
                completed=True,
            )
        )
    counting = Counting(b.store, b.service)
    with operating(b.url, monkeypatch):
        with counting.record():
            report = server().usage(run=own, machine=a.machine)
            assert counting.snapshot() == Counts(http=1, database=4)
        assert (tuple(e.id for e in report.events), tuple(e.id for e in report.shared_events)) == (
            ("direct",),
            ("shared",),
        )
        assert report.shared_events[0].machine == a.machine
        assert report.observed_at == at
        assert main(["usage", "--run", "absent"]) == 0
        assert capsys.readouterr().out.endswith("no retained transfer observations\n")
        assert main(["usage", "--run", own]) == 0
        assert f"last transfer observed at {at:%Y-%m-%d %H:%M:%S} UTC" in capsys.readouterr().out

    for filters, indexes in (
        ({"run": own}, ("transfers_by_run", "shared_transfers_by_session")),
        ({"machine": a.machine}, ("transfers_by_machine", "unattributed_transfers_by_session")),
    ):
        plan = "\n".join(query_plan(b.store, lambda: b.store.usage(**filters)))
        assert all(index in plan for index in indexes), plan


def test_offline_reads_do_not_contact_the_configured_server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "offline-home"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    b = bench()
    counting = Counting(b.store, b.service)
    with operating(b.url, monkeypatch):
        for argv in _OFFLINE_READS.values():
            with counting.record():
                assert main(argv) == 0, argv
                assert counting.snapshot() == Counts(), argv
    capsys.readouterr()
    assert not home.exists()


def test_counting_covers_physical_provider_and_storage_transports() -> None:
    b = bench()
    counting = Counting(b.store, b.service)

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        return HTTPReply(status=200, body=b"")

    bucket = Bucket(
        "fixture",
        "us-west-2",
        Keys(access_key="fixture", secret_key="fixture"),
        counting.transport("bucket", send),
    )
    provider = PodHTTP("fixture", counting.transport("provider", send))
    with counting.record():
        provider.delete_self("fixture")
        bucket.put("key", b"bytes")
        assert bucket.get("key") == b""
        assert counting.snapshot() == Counts(provider=1, bucket=2)


@pytest.mark.parametrize("history", [1, 128])
def test_idle_tick_query_count_ignores_finished_run_history(history: int) -> None:
    b = bench()
    b.join("history")
    runs = submit(
        b.scheduler, Job(command="true", max_hours=1).runs(*range(history)), pool="history"
    )
    old = b.clock() - timedelta(days=1)
    with b.store._db.cursor() as cursor:
        cursor.executemany(
            """INSERT INTO sessions(id, machine, planned_at, ended_at, autorun)
               VALUES (%s, 'history', %s, %s, true)""",
            [(f"sess-{index}", old, old) for index in range(history)],
        )
        cursor.executemany(
            """INSERT INTO launcher_attempts(id, run, session, machine, number, position,
                   limit_seconds, limit_kind, started_at, finished_at, outcome, added)
               VALUES (%s, %s, %s, 'history', 1, 0, 3600, 'out_of_time', %s, %s, 'succeeded', true)""",
            [(f"att-{i}", run, f"sess-{i}", old, old) for i, run in enumerate(runs)],
        )
    counting = Counting(b.store, b.service)
    with counting.record():
        assert b.store.runs(unfinished=True) == ()
        assert counting.snapshot() == Counts(database=1)
    with counting.record():
        b.scheduler.tick()
        assert counting.snapshot() == Counts(database=19)
    plan = query_plan(b.store, lambda: b.store.runs(unfinished=True))
    assert not any("Seq Scan on launcher_attempts" in step for step in plan), plan


def test_wait_rides_out_an_unreachable_server(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b = bench()
    set_ceiling(b.scheduler, "demo", Decimal(1))
    with operating(b.url, monkeypatch):
        client = server()
        (run,) = client.launch(
            Job(command="true", experiment="demo", max_hours=1, max_usd=Decimal(1)), rent="l4"
        )
        client.cancel(run)
        b.run(1)
        outage = iter([ConnectionRefusedError(61, "Connection refused")] * 2)

        def unreachable(*args: object, **kwargs: object) -> dict[str, object]:
            for error in outage:
                raise error
            return control_request(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(client_module, "control_request", unreachable)
        monkeypatch.setattr(client_module, "time", SimpleNamespace(sleep=lambda seconds: None))
        (status,) = client.wait(run)
    assert status.done
    assert capsys.readouterr().err.count("still waiting") == 1
