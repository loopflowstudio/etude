"""Tests for read-only `--public` Etude Server mode and public JSON endpoints."""

from __future__ import annotations

import threading
import time
from datetime import UTC, datetime
from hashlib import sha256
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from etude.launch.schemas import MachineHeartbeat, MachineReply
from etude.page import Page
from etude.push import (
    AttemptContext,
    AttemptGrant,
    AttemptObservation,
    ConsoleObservation,
    IssuerKey,
    MachineGrant,
    MachineHardware,
    MachineJoinRequest,
    ServerGrantTarget,
    ServerSigner,
    Telemetry,
    post_file,
)
from etude.records import RunCounters, RunOutcome, RunRecord
from etude.report import BradleyTerry, Leaderboard, Report
from etude.server.http import EtudeServer
from etude.server.keys import create_join_token, create_key, generate_encryption_key
from etude.server.public_api import PublicExperimentsResponse, PublicLeaderboardResponse
from etude.server.reports import render_report
from etude.server.store import ServerStore
from etude.train.report import Training
from tests.postgres import fresh_database

_KEY = IssuerKey.generate()


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> str:
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    url = fresh_database()
    create_key(url, _KEY, owner="researcher")
    return url


def _attempt_token(origin: str, *, run: str, uid: str) -> str:
    now = int(time.time())
    return AttemptGrant(
        v=1,
        kid=_KEY.kid,
        origin=origin,
        iat=now,
        exp=now + 120,
        run=run,
        run_uid=uid,
        attempt="att-1",
        attempt_number=1,
    ).sign(_KEY)


def _fetch(
    url: str, *, method: str = "GET", headers: dict[str, str] | None = None
) -> tuple[int, dict[str, str], str]:
    req = Request(url, method=method, headers=headers or {})
    try:
        with urlopen(req, timeout=5) as response:
            return (
                response.status,
                {k.lower(): v for k, v in response.headers.items()},
                response.read().decode("utf-8"),
            )
    except HTTPError as error:
        return (
            error.code,
            {k.lower(): v for k, v in error.headers.items()},
            error.read().decode("utf-8"),
        )


def _seed_run_and_machine(store: ServerStore, origin: str, postgres_url: str) -> tuple[str, str]:
    experiment = "manabot-season1"
    run_uid = "runuid1234567890abcdef"
    run_name = f"{experiment}/train@0"
    token = _attempt_token(origin, run=run_name, uid=run_uid)
    grant = AttemptGrant.verify(token, store.issuer_key, origin)

    record = RunRecord(
        uid=run_uid,
        id=run_name,
        experiment=experiment,
        job="train",
        seed=0,
        kind="training",
    )
    body = record.model_dump_json().encode()
    store.accept_file(grant, "run.json", sha256(body).hexdigest(), datetime.now(UTC), body)

    now = datetime.now(UTC)
    obs = AttemptObservation(
        producer_seq=1,
        phase="running",
        started_at=now,
        finished_at=None,
        outcome=None,
        cause=None,
        exit_code=None,
        clocks={},
        tally=None,
        context=AttemptContext(
            machine="secret-gpu-box-01",
            hardware="1x H100",
            max_attempts=1,
            until=None,
            source=None,
            config='{"lr": 0.001}',
        ),
        console=ConsoleObservation(
            position=20,
            body="SECRET_CONSOLE_LINE=super-private-token\n",
            complete=False,
            gaps=False,
        ),
    )
    store.accept_observation(grant, obs)

    # Also register a joined machine so /machines would have content if exposed.
    join_token = create_join_token(
        postgres_url, owner="ops", machine_name="secret-gpu-box-01", pool=None, hours=1.0
    )
    membership = store.exchange_join_token(
        join_token,
        MachineJoinRequest(name="secret-gpu-box-01"),
    )
    heartbeat = MachineHeartbeat(
        labels=("h100",),
        hardware=MachineHardware(cpus=32, memory_gb=256.0),
        telemetry=Telemetry(
            cpu_load_1m=2.5,
            memory_used_mb=65536.0,
            memory_total_mb=262144.0,
            gpu_util_percent=84.0,
            gpu_memory_used_mb=18432.0,
            gpu_memory_total_mb=81920.0,
        ),
    )
    machine_key = IssuerKey.parse(membership.key)
    machine_grant = MachineGrant(
        v=1,
        kid=machine_key.kid,
        origin=origin,
        iat=int(time.time()),
        exp=int(time.time()) + 120,
        name=membership.name,
    )
    assert store.record_heartbeat(machine_grant, heartbeat) == MachineReply()
    return experiment, run_uid


def test_public_mode_hides_ops_console_and_refuses_report_rebuilds(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ServerStore.open(postgres) as store:
        server = EtudeServer(
            ("127.0.0.1", 0),
            store,
            None,
            request_timeout=5.0,
            request_limit=8,
            public=True,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            origin = server.listen_origin
            experiment, run_uid = _seed_run_and_machine(store, origin, postgres)

            # Count any calls to store.report — public GETs must NEVER trigger DuckDB builds.
            report_calls = 0
            original_report = store.report

            def _counting_report(exp: str, *, refresh: bool) -> str:
                nonlocal report_calls
                report_calls += 1
                return original_report(exp, refresh=refresh)

            monkeypatch.setattr(store, "report", _counting_report)

            # 1. /machines and /machines/status are hidden (404), and rail omits Machines.
            status, _, _ = _fetch(f"{origin}/machines")
            assert status == 404
            status, _, _ = _fetch(f"{origin}/machines/status")
            assert status == 404
            path = "/api/logs"
            signed = ServerSigner(origin, _KEY).control_grant("GET", path)
            status, headers, _ = _fetch(
                origin + path, headers={"Authorization": f"Bearer {signed}"}
            )
            assert status == 404
            assert headers["cache-control"] == "no-store"

            status, headers, home_html = _fetch(f"{origin}/")
            assert status == 200
            assert "public, max-age=30" in headers["cache-control"]
            assert "/machines" not in home_html
            assert "secret-gpu-box-01" not in home_html

            # 2. Raw console, config, and files tabs return 404; overview/experiment pages omit them & hostnames.
            for hidden_tab in ("console", "config", "files"):
                status, _, _ = _fetch(f"{origin}/runs/{run_uid}?tab={hidden_tab}")
                assert status == 404
                status, _, _ = _fetch(f"{origin}/experiments/{experiment}?tab={hidden_tab}")
                assert status == 404

            status, headers, run_html = _fetch(f"{origin}/runs/{run_uid}")
            assert status == 200
            assert "public, max-age=30" in headers["cache-control"]
            assert "SECRET_CONSOLE_LINE" not in run_html
            assert "secret-gpu-box-01" not in run_html
            assert '{"lr": 0.001}' not in run_html
            assert "?tab=console" not in run_html
            assert "?tab=config" not in run_html
            assert "?tab=files" not in run_html
            assert f'action="/runs/{run_uid}/cancel"' not in run_html

            status, _, body = _fetch(
                f"{origin}/runs/{run_uid}/cancel",
                method="POST",
                headers={"Origin": origin, "Sec-Fetch-Site": "same-origin"},
            )
            assert status == 403
            assert body == "server_public_read_only"

            status, _, exp_html = _fetch(f"{origin}/experiments/{experiment}")
            assert status == 200
            assert "SECRET_CONSOLE_LINE" not in exp_html
            assert "secret-gpu-box-01" not in exp_html
            assert "detail-console" not in exp_html
            assert "detail-config" not in exp_html

            # 3. POST /experiments/<name>/report is refused with 403 even with same-origin header.
            status, _, body = _fetch(
                f"{origin}/experiments/{experiment}/report",
                method="POST",
                headers={"Origin": origin},
            )
            assert status == 403
            assert body == "server_public_read_only"
            assert report_calls == 0

            # 4. GET /experiments/<name>/report before report exists never runs DuckDB and doesn't cache empty notice.
            status, headers, waiting_html = _fetch(f"{origin}/experiments/{experiment}/report")
            assert status == 200
            assert headers["cache-control"] == "no-store"
            assert "Report has not been built yet." in waiting_html
            assert report_calls == 0

            # 5. /api/public/v1/experiments returns typed summary; leaderboard is 404 until cached.
            status, headers, exp_json = _fetch(f"{origin}/api/public/v1/experiments")
            assert status == 200
            assert "public, max-age=30" in headers["cache-control"]
            assert headers["access-control-allow-origin"] == "*"
            assert "secret-gpu-box-01" not in exp_json
            parsed_exps = PublicExperimentsResponse.model_validate_json(exp_json)
            assert len(parsed_exps.experiments) == 1
            assert parsed_exps.experiments[0].experiment == experiment
            assert parsed_exps.experiments[0].runs == 1
            assert (
                parsed_exps.experiments[0].leaderboard_url
                == f"/api/public/v1/experiments/{experiment}/leaderboard"
            )

            status, headers, _ = _fetch(
                f"{origin}/api/public/v1/experiments/{experiment}/leaderboard"
            )
            assert status == 404
            assert headers["access-control-allow-origin"] == "*"

            # 6. Insert a pre-built report containing a Leaderboard panel into Postgres cache.
            page = Page(
                experiment=experiment,
                source="server",
                origin=None,
                notes=(),
                report=Report(
                    evals=(
                        Leaderboard(
                            tournament="season-1",
                            rating=BradleyTerry(anchor="baseline"),
                            title="Season 1 Ladder",
                        ),
                    )
                ),
                training=Training(
                    runs=(),
                    jobs=(),
                    clocks=(),
                    metrics=(),
                    checkpoints=(),
                    series={},
                    bands={},
                    timers=(),
                ),
                players=(),
                environments=(),
                selections=(),
                drawn=(),
                panel_selections=(),
                commits=(),
                scores=(),
                cells=(),
                points=(),
                leaderboards={
                    "Season 1 Ladder": {
                        "score": "win",
                        "total_matches": 48,
                        "rows": [
                            {
                                "rank": 1,
                                "player": "manabot-v4",
                                "author": "Manabot Team",
                                "elo": 1620.5,
                                "elo_low": 1590.0,
                                "elo_high": 1651.0,
                                "win_rate": 0.72,
                                "matches": 48,
                                "median_decision_ms": 14.2,
                            }
                        ],
                    }
                },
                coverage=(),
                failures=(),
                latest_result_ms=None,
                absent=(),
            )
            served = render_report(page, built=datetime.now(UTC))
            assert 'id="refresh-report"' in served.html
            with store.pool.connection() as db:
                db.execute(
                    """INSERT INTO reports(experiment,html,built_at,declaration_sha256,headline,card_chart,runs_label,dependencies,evidence)
                       VALUES (%s,%s,%s,NULL,%s,NULL,%s,%s,'{}'::jsonb)""",
                    (
                        experiment,
                        served.html,
                        served.built,
                        "Season 1 Ladder",
                        "1",
                        [experiment],
                    ),
                )

            # Cached report GET serves stripped HTML with CDN Cache-Control and ZERO DuckDB calls.
            status, headers, report_html = _fetch(f"{origin}/experiments/{experiment}/report")
            assert status == 200
            assert "public, max-age=30" in headers["cache-control"]
            assert 'id="refresh-report"' not in report_html
            assert 'id="refresh-status"' not in report_html
            assert "manabot-v4" in report_html
            assert report_calls == 0

            # Public leaderboard JSON extracts standings cleanly from cached report.
            status, headers, lb_json = _fetch(
                f"{origin}/api/public/v1/experiments/{experiment}/leaderboard"
            )
            assert status == 200
            assert "public, max-age=30" in headers["cache-control"]
            assert headers["access-control-allow-origin"] == "*"
            lb = PublicLeaderboardResponse.model_validate_json(lb_json)
            assert lb.experiment == experiment
            assert "Season 1 Ladder" in lb.leaderboards
            rows = lb.leaderboards["Season 1 Ladder"]["rows"]
            assert isinstance(rows, list)
            first = rows[0]
            assert isinstance(first, dict)
            assert first["player"] == "manabot-v4"
            assert report_calls == 0

            # 7. Public server is a strict read-only frontend: rejects all write/join/source/control routes.
            for method, route in (
                ("POST", "/api/files"),
                ("POST", "/api/attempts"),
                ("POST", "/api/attempts/exit"),
                ("POST", "/api/experiments"),
                ("POST", "/api/machines/join"),
                ("PUT", "/api/machines/secret-gpu-box-01"),
                ("GET", f"/api/machines/secret-gpu-box-01/sources/{'a' * 64}"),
                ("GET", "/api/status"),
                ("POST", "/api/launch"),
                ("DELETE", "/api/limits/demo"),
            ):
                status, _, _ = _fetch(f"{origin}{route}", method=method)
                assert status == 404, (method, route, status)
            status, _, body = _fetch(
                f"{origin}/machines/secret-gpu-box-01/terminate",
                method="POST",
                headers={"Origin": origin, "Sec-Fetch-Site": "same-origin"},
            )
            assert status == 403
            assert body == "server_public_read_only"

            # Health check remains uncached even in public mode.
            status, headers, health = _fetch(f"{origin}/healthz")
            assert status == 200
            assert health == "ok"
            assert headers["cache-control"] == "no-store"
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


def test_private_mode_retains_machines_console_and_hides_public_api(postgres: str) -> None:
    with ServerStore.open(postgres) as store:
        server = EtudeServer(
            ("127.0.0.1", 0),
            store,
            None,
            request_timeout=5.0,
            request_limit=8,
            public=False,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            origin = server.listen_origin
            experiment, run_uid = _seed_run_and_machine(store, origin, postgres)

            status, headers, machines_html = _fetch(f"{origin}/machines")
            assert status == 200
            assert headers["cache-control"] == "no-store"
            assert "secret-gpu-box-01" in machines_html
            assert "GPU 84%" in machines_html
            assert "VRAM 18.0/80.0 GB" in machines_html

            status, _, console_html = _fetch(f"{origin}/runs/{run_uid}?tab=console")
            assert status == 200
            assert "SECRET_CONSOLE_LINE" in console_html

            # Private server must NEVER expose /api/public/v1/* or Access-Control-Allow-Origin: *.
            for public_route in (
                "/api/public/v1/experiments",
                f"/api/public/v1/experiments/{experiment}/leaderboard",
            ):
                status, headers, _ = _fetch(f"{origin}{public_route}")
                assert status == 404
                assert "access-control-allow-origin" not in headers

            # Grant-authenticated ingest works on the private control-plane server.
            token = _attempt_token(origin, run=f"{experiment}/train@0", uid=run_uid)
            outcome_bytes = (
                RunOutcome(state="finished", counters=RunCounters()).model_dump_json().encode()
            )
            post_file(
                ServerGrantTarget(
                    origin=origin,
                    token=token,
                    context=AttemptContext(
                        machine="secret-gpu-box-01",
                        hardware=None,
                        max_attempts=1,
                        until=None,
                        source=None,
                        config=None,
                    ),
                ),
                "outcome.json",
                outcome_bytes,
                datetime.now(UTC),
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


def test_public_read_only_store_starts_without_encryption_key(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Seed data with the private store first, then drop ETUDE_SERVER_ENCRYPTION_KEY completely.
    with ServerStore.open(postgres) as writer:
        experiment, _ = _seed_run_and_machine(writer, "http://127.0.0.1:8765", postgres)

    monkeypatch.delenv("ETUDE_SERVER_ENCRYPTION_KEY", raising=False)
    with ServerStore.open(postgres, read_only=True) as store:
        assert store.read_only
        assert store._projector is None
        assert store._reporter is None
        server = EtudeServer(
            ("127.0.0.1", 0),
            store,
            None,
            request_timeout=5.0,
            request_limit=8,
            public=True,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            origin = server.listen_origin
            status, headers, exp_json = _fetch(f"{origin}/api/public/v1/experiments")
            assert status == 200
            assert "public, max-age=30" in headers["cache-control"]
            parsed = PublicExperimentsResponse.model_validate_json(exp_json)
            assert [item.experiment for item in parsed.experiments] == [experiment]

            with urlopen(f"{origin}/static/fonts/libre-baskerville-400.woff2", timeout=5) as resp:
                assert resp.status == 200
                assert resp.headers["Content-Type"] == "font/woff2"
                assert "immutable" in resp.headers["Cache-Control"]
                assert resp.read()[:4] == b"wOF2"

            missing_status, _, _ = _fetch(f"{origin}/static/fonts/nonexistent.woff2")
            assert missing_status == 404

            home_status, _, home_html = _fetch(f"{origin}/")
            assert home_status == 200
            assert 'class="rail-trim"' in home_html
            assert 'id="theme-toggle"' in home_html
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
