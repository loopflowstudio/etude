"""Verify outbound registration and live inventory against the served Postgres registry."""

import json
import os
import platform
import re
import shutil
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tarfile
import time
from base64 import b64encode
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256, sha384
from html import escape
from http.client import HTTPConnection, HTTPResponse
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock
from urllib.parse import quote, urlsplit

import psycopg
import pytest
from alembic import command
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from etude import hardware, join, push
from etude.aws import Keys
from etude.cli import main
from etude.errors import EtudeError, LauncherError
from etude.eval.match import environment
from etude.eval.records import Code, Match, RoundRobin
from etude.eval.result import Tables
from etude.experiment_declaration import ExperimentDeclaration
from etude.home import home
from etude.jobs import EvalJob, ExperimentState, evaluation_group
from etude.launch import client
from etude.launch.errors import DispatchRefused, Refused
from etude.launch.executor import Executor, ProviderService
from etude.launch.logs import LogCursor
from etude.launch.provisioner.machines import OwnedMachine, Safeguards
from etude.launch.records import (
    GPU,
    Capacity,
    LogStream,
    Offer,
    OnDemand,
    Pool,
    Provider,
    Storage,
    Target,
)
from etude.launch.rental import AutomaticRental
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import (
    OUTBOX_PATH,
    ConsoleTail,
    ControlQuote,
    LaunchAdmission,
    LaunchOrder,
    MachineHeartbeat,
    MachineReply,
    Observation,
    Outbox,
    Packet,
    QuoteRequest,
    SessionReport,
    StorageDelivery,
    Work,
    read_progress,
)
from etude.launch.storage.bucket import BucketStorage
from etude.launch.usage import Transfer
from etude.launch.worker import courier
from etude.push import (
    MACHINE_JOIN_ROUTE,
    MAX_MACHINE_REPLY_BYTES,
    MAX_MACHINE_REQUEST_BYTES,
    AttemptContext,
    AttemptObservation,
    ConsoleObservation,
    ControlMethod,
    IssuerKey,
    MachineCredential,
    MachineGPU,
    MachineGrant,
    MachineHardware,
    MachineJoinRequest,
    ServerGrantTarget,
    ServerSigner,
    control_request,
    decode_base64url,
    post_file,
    post_machine_join,
    post_observation,
    put_heartbeat,
)
from etude.records import Clock as RecordClock
from etude.records import RunRecord
from etude.s3 import Bucket
from etude.server import provisioner
from etude.server.control import PostgresLauncherStore
from etude.server.journal import PostgresJournal
from etude.server.keys import (
    configured_encryption_keyring,
    create_join_token,
    create_key,
    create_rental_join_token,
    generate_encryption_key,
    outbox_context,
    run_issuer,
)
from etude.server.provisioner import rent_requested, run_provisioner
from etude.server.schema import _migrations, head
from etude.server.store import Snapshot
from etude.spec import Job, RunRequest, Runtime, Until, expand_runs
from tests.launch.counting import query_plan
from tests.launch.fake import L4, Clock, FakeService, set_ceiling, submit
from tests.launch.test_runpod_machines import Storage as BucketFixture
from tests.served import HARDWARE, KEY, JoinedHost, join_host, live_server
from tests.test_control_plane import _browser_ask
from tests.test_server import (
    _DECLARATION,
    _claims,
    _dump_postgres,
    _experiment_token,
    _get,
    _post,
    _wait_for,
    _wait_projection,
)
from tests.test_server import postgres as postgres
from tests.test_server import postgres_database as postgres_database
from tests.train.tracking import open_run

_ORIGIN = "https://etude.example"
_IDLE = MachineReply().model_dump_json()  # the reply to a machine holding no session


def _grant(name: str, *, key: IssuerKey = KEY) -> MachineGrant:
    now = int(time.time())
    return MachineGrant(v=1, kid=key.kid, origin=_ORIGIN, name=name, iat=now, exp=now + 60)


def _put(
    origin: str,
    name: str,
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
        client.putrequest("PUT", "/api/machines/" + quote(name, safe=""))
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


def _send_heartbeat(url: str, name: str, heartbeat: MachineHeartbeat) -> None:
    put_heartbeat(ServerSigner(url, KEY), name, heartbeat.model_dump_json().encode(), seconds=5)


def _machine_row(html: str, name: str) -> str:
    return html.split(f'<tr><th scope="row">{escape(name)}</th>', 1)[1].split("</tr>", 1)[0]


def _stop_process(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.kill()
        process.wait(timeout=5)


def test_machines_page_joins_inventory_and_active_runs(postgres: str, tmp_path: Path) -> None:
    sql_log = tmp_path / "sql.log"
    name = "mini <home>"
    heartbeat = MachineHeartbeat(labels=("apple-silicon", "<test>"), hardware=HARDWARE)
    with live_server(postgres) as url:
        page = url + "/machines"
        assert "No machines yet." in _get(page)
        assert '<a href="/machines">Machines</a>' in _get(url + "/")

        def push(uid: str, host: str, *, done: bool = False) -> None:
            grant = _claims(url, run_uid=uid)
            now = datetime.now(UTC)
            update = AttemptObservation(
                producer_seq=1,
                phase="done" if done else "running",
                started_at=now,
                finished_at=now if done else None,
                outcome="succeeded" if done else None,
                cause=None,
                exit_code=None,
                clocks={},
                tally=None,
                context=AttemptContext(
                    machine=host,
                    hardware=None,
                    max_attempts=None,
                    until=None,
                    source=None,
                    config=None,
                ),
                console=None,
            )
            assert _post(url, grant.sign(KEY), None, update.model_dump_json().encode()) == 200

        _send_heartbeat(url, name, heartbeat)
        assert ">online</span>" in _machine_row(_get(page), name)
        for uid, host in (
            ("first", name),
            ("second", name),
            ("push-only", "other-host"),
            ("silent", "silent-host"),
        ):
            push(uid, host)
        push("finished", "finished-host", done=True)
        with psycopg.connect(postgres) as db:
            db.execute(
                "UPDATE runs SET last_push_at=now()-interval '10 minutes' WHERE uid='silent'"
            )
        _send_heartbeat(url, "other-joined", MachineHeartbeat(hardware=MachineHardware()))

        for path in ("", "/status", "?observe=1"):
            mark = sql_log.stat().st_size
            html = _get(page + path)
            statements = sql_log.read_bytes()[mark:].decode()
            assert (
                len(
                    re.findall(
                        r"LOG: +(?:execute [^:\n]+|statement):\s*(?:SELECT|WITH)\b", statements
                    )
                )
                == 4
            )
            assert all(
                not re.search(rf"\b{word}\b", statements)
                for word in (
                    "run_files",
                    "run_charts",
                    "run_objects",
                    "reports",
                    "attempts",
                    "observation",
                )
            )
            assert '<a href="/machines" aria-current="location">Machines</a>' in html
            assert '<div id="experiment-status" data-refresh="5000">' in html
            assert "<th>Heartbeat</th>" in html
            if path:
                assert html.startswith('<div id="experiment-status"')
                assert '</div><nav id="experiment-rail"' in html
            else:
                assert "<h1>Machines</h1>" in html
            mini = _machine_row(html, name)
            assert ">busy</span>" in mini
            assert "1× Apple M4 Max (Metal) · 16 CPUs · 128 GB" in mini
            assert "<td>apple-silicon, &lt;test&gt;</td>" in mini and "s ago</time>" in mini
            for uid in ("first", "second"):
                assert mini.count(f'href="/runs/{uid}"') == 1
            assert '<a href="/experiments/lab">lab</a>' in mini
            assert ">online</span>" in _machine_row(html, "other-joined")
            pushing = _machine_row(html, "other-host")
            assert ">busy</span></td><td>—</td><td>—</td><td>seen through its runs</td>" in pushing
            assert '<a href="/runs/push-only">' in pushing
            assert '<a href="/experiments/lab">lab</a>' in pushing
            assert all(f"/runs/{uid}" not in html for uid in ("silent", "finished"))
            assert all(f">{host}</th>" not in html for host in ("silent-host", "finished-host"))

        with psycopg.connect(postgres) as db:
            db.execute(
                "UPDATE machines SET seen_at=now()-interval '120 seconds' WHERE name=%s", (name,)
            )
        busy = _machine_row(_get(page + "/status"), name)
        assert ">busy</span>" in busy and "2 min ago</time>" in busy
        _send_heartbeat(url, name, heartbeat.model_copy(update={"ended": True}))
        assert ">busy</span>" in _machine_row(_get(page + "?observe=1"), name)

        _send_heartbeat(url, name, heartbeat)
        with psycopg.connect(postgres) as db:
            db.execute(
                "UPDATE machines SET seen_at=now()-interval '120 seconds' WHERE name=%s", (name,)
            )
            db.execute(
                "UPDATE runs SET last_push_at=now()-interval '10 minutes' WHERE machine=%s", (name,)
            )
        stale = _machine_row(_get(page + "/status"), name)
        assert ">stale</span>" in stale and "2 min ago</time>" in stale and "/runs/" not in stale
        _send_heartbeat(url, name, heartbeat.model_copy(update={"ended": True}))
        assert ">offline</span>" in _machine_row(_get(page + "?observe=1"), name)

        push("returning-run", name)
        with psycopg.connect(postgres) as db:
            db.execute(
                "UPDATE machines SET seen_at=now()-interval '15 days' WHERE name=%s", (name,)
            )
        through_runs = _machine_row(_get(page + "/status"), name)
        assert ">busy</span></td><td>—</td><td>—</td><td>seen through its runs</td>" in through_runs
        assert '<a href="/runs/returning-run">' in through_runs

        with psycopg.connect(postgres) as db:
            db.execute(
                "UPDATE runs SET last_push_at=now()-interval '10 minutes' WHERE uid='returning-run'"
            )
        assert f">{escape(name)}</th>" not in _get(page + "/status")

        _send_heartbeat(url, name, heartbeat)
        returned = _machine_row(_get(page + "/status"), name)
        assert ">online</span>" in returned and "Apple M4 Max (Metal)" in returned
        assert "s ago</time>" in returned and "/runs/" not in returned


def test_machines_upgrade_preserves_existing_evidence_and_revokes_old_keys(
    postgres_database: str,
) -> None:
    engine = create_engine(make_url(postgres_database).set(drivername="postgresql+psycopg"))
    try:
        with engine.begin() as connection:
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "machines")
    finally:
        engine.dispose()

    old = os.environ["ETUDE_SERVER_ENCRYPTION_KEY"]
    owner = 'a fixture with "quotes"'
    nonce = os.urandom(12)
    # Produce a key exactly as the preceding release did, independently of current wrapping.
    encryption_key = AESGCM(decode_base64url(old.removeprefix("etudeenc_")))
    wrapped = nonce + encryption_key.encrypt(
        nonce, KEY.secret, json.dumps((KEY.kid, owner)).encode()
    )
    with psycopg.connect(postgres_database) as db:
        db.execute(
            "INSERT INTO runs (uid,address,experiment,owner) VALUES ('one','lab/train@0','lab','fixture')"
        )
        db.execute(
            "INSERT INTO issuer_keys (key_id,owner,wrapped_key) VALUES (%s,%s,%s)",
            (KEY.kid, owner, wrapped),
        )
        db.execute("INSERT INTO machines (name) VALUES ('mini')")
    assert main(["server", "upgrade"]) == 0
    with psycopg.connect(postgres_database) as db:
        assert db.execute("SELECT version_num FROM alembic_version").fetchone() == (head(),)
        assert db.execute("SELECT uid, experiment FROM runs").fetchall() == [("one", "lab")]
        assert db.execute(
            "SELECT key_id,owner,role,machine_name,wrapped_key,revoked_at IS NOT NULL FROM issuer_keys"
        ).fetchall() == [(KEY.kid, owner, "admin", None, wrapped, True)]
        assert db.execute("SELECT name FROM machines").fetchall() == [("mini",)]

    with live_server(postgres_database) as url:
        token = _claims(url).sign(KEY)
        assert _post(url, token, "run.json", _DECLARATION.encode()) == 401


def test_machine_upsert_replaces_the_heartbeat_and_recovers_after_deletion(
    postgres: str, tmp_path: Path
) -> None:
    name = "mini at home"
    heartbeat = MachineHeartbeat(labels=("apple", "owned"), hardware=HARDWARE)
    ended = MachineHeartbeat(hardware=MachineHardware(), ended=True)

    def times(db: psycopg.Connection) -> list[tuple[bool, bool, bool | None]]:
        rows = db.execute(
            "SELECT joined_at=%s, seen_at>%s, ended_at=seen_at FROM machines", (first, first)
        )
        return rows.fetchall()

    first = datetime(2000, 1, 1, tzinfo=UTC)
    with live_server(postgres) as url:
        _send_heartbeat(url, name, heartbeat)
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT name,labels,hardware,ended_at FROM machines").fetchall() == [
                (name, ["apple", "owned"], heartbeat.hardware.model_dump(mode="json"), None)
            ]
            db.execute("UPDATE machines SET joined_at=%s,seen_at=%s", (first, first))
        _send_heartbeat(url, name, heartbeat)
        with psycopg.connect(postgres) as db:
            assert times(db) == [(True, True, None)]
        _send_heartbeat(url, name, ended)
        _send_heartbeat(url, name, ended)
        with psycopg.connect(postgres) as db:
            assert times(db) == [(True, True, True)]
            assert db.execute("SELECT labels,hardware FROM machines").fetchone() == (
                [],
                ended.hardware.model_dump(mode="json"),
            )
        # A heartbeat after a clean end is a new join.
        _send_heartbeat(url, name, heartbeat)
        with psycopg.connect(postgres) as db:
            assert times(db) == [(False, True, None)]
            db.execute("DELETE FROM machines")
        _send_heartbeat(url, name, heartbeat)
        with psycopg.connect(postgres) as db:
            assert db.execute("SELECT name,ended_at FROM machines").fetchall() == [(name, None)]
    assert (tmp_path / "sql.log").read_text().count("INSERT INTO machines") == 6


def test_machine_write_rejects_invalid_grants_and_bodies(postgres: str) -> None:
    grant = _grant("mini")
    attempt = _claims(_ORIGIN)
    body = MachineHeartbeat(hardware=MachineHardware()).model_dump_json().encode()
    size = str(len(body))
    token = grant.sign(KEY)
    unknown = IssuerKey.generate()
    with live_server(postgres, audience=_ORIGIN) as url:
        for signed, machine, expected in (
            (None, "mini", (401, "missing_server_grant")),
            (
                grant.model_copy(update={"kid": unknown.kid}).sign(unknown),
                "mini",
                (401, "invalid_server_grant"),
            ),
            (token.partition(".")[0] + ".é", "mini", (401, "invalid_server_grant")),
            (attempt.sign(KEY), "mini", (401, "invalid_server_grant")),
            (_experiment_token(_ORIGIN, "lab", body), "mini", (401, "invalid_server_grant")),
            (token, "another", (403, "server_grant_refused")),
            (
                grant.model_copy(update={"exp": 0}).sign(KEY),
                "mini",
                (403, "server_grant_refused"),
            ),
            (
                grant.model_copy(update={"origin": "https://wrong.example"}).sign(KEY),
                "mini",
                (403, "server_grant_refused"),
            ),
        ):
            assert _put(url, machine, signed, body, length=size) == expected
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
        assert _post(url, token, None, body) == 401
        # Verify revocation after the server has cached the issuer key.
        assert main(["server", "key", "revoke", KEY.kid]) == 0
        assert _put(url, "mini", token, body, length=size) == (401, "server_key_revoked")
    with psycopg.connect(postgres) as db:
        assert db.execute("SELECT name FROM machines").fetchall() == []


def test_machine_key_only_accepts_heartbeats_for_its_pin(
    postgres: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for flags, message in (
        (["--role", "machine"], "--role machine requires --machine NAME"),
        (["--machine", "mini"], "--machine requires --role machine"),
        (["--role", "machine", "--machine", "parent/mini"], "use a valid machine name"),
    ):
        assert main(["server", "key", "create", "--owner", "alice", *flags]) == 1
        rejected = capsys.readouterr()
        assert not rejected.out and message in rejected.err
    assert (
        main(
            [
                "server",
                "key",
                "create",
                "--owner",
                "alice",
                "--role",
                "machine",
                "--machine",
                "mini",
            ]
        )
        == 0
    )
    key = IssuerKey.parse(capsys.readouterr().out.strip())
    assert main(["server", "key", "list"]) == 0
    listed = capsys.readouterr().out
    assert f"{key.kid}  alice  machine  mini  active" in listed and key.text() not in listed
    member = IssuerKey.generate()
    create_key(postgres, member, owner="bob")

    now = datetime.now(UTC)
    heartbeat = MachineHeartbeat(hardware=HARDWARE).model_dump_json().encode()
    experiment = ExperimentDeclaration(experiment="lab", declared_at=now).model_dump_json().encode()
    observation = AttemptObservation(
        phase="done",
        producer_seq=1,
        started_at=now,
        finished_at=now,
        outcome="succeeded",
        cause=None,
        exit_code=0,
        clocks={},
        tally=None,
        context=AttemptContext(
            machine="mini", hardware=None, max_attempts=None, until=None, source=None, config=None
        ),
        console=None,
    )
    pinned = _grant("mini", key=key).sign(key)
    other = _grant("other", key=key).sign(key)
    with live_server(postgres, audience=_ORIGIN) as url:
        assert _put(
            url, "mini", _grant("mini").sign(KEY), heartbeat, length=str(len(heartbeat))
        ) == (
            200,
            _IDLE,
        )
        assert _put(url, "mini", pinned, heartbeat, length=str(len(heartbeat))) == (200, _IDLE)
        assert _put(
            url,
            "mini",
            _grant("mini", key=member).sign(member),
            heartbeat,
            length=str(len(heartbeat)),
        ) == (403, "server_key_role_refused")
        assert _put(url, "other", other, heartbeat, length=str(len(heartbeat))) == (
            403,
            "server_machine_scope_refused",
        )
        # A missing archive distinguishes passing authorization from role refusal.
        route = "/api/machines/mini/sources/" + "a" * 64
        host = urlsplit(url)
        assert host.hostname is not None
        for issuer, refusal in (
            (KEY, "HTTP 404, source_not_found"),
            (key, "HTTP 404, source_not_found"),
            (member, "HTTP 403, server_key_role_refused"),
        ):
            token = _grant("mini", key=issuer).sign(issuer)
            with closing(HTTPConnection(host.hostname, host.port, timeout=5)) as client:
                client.request("GET", route, headers={"Authorization": "Bearer " + token})
                with client.getresponse() as response:
                    assert f"HTTP {response.status}, {response.read().decode()}" == refusal

        grant = _claims(_ORIGIN, key=key).sign(key)
        assert _post(url, grant, "run.json", _DECLARATION.encode()) == 403
        assert _post(url, grant, None, observation.model_dump_json().encode()) == 403
        assert (
            _post(
                url,
                _experiment_token(_ORIGIN, "lab", experiment, key=key),
                None,
                experiment,
                route="/api/experiments",
            )
            == 403
        )

    old = os.environ["ETUDE_SERVER_ENCRYPTION_KEY"]
    new = generate_encryption_key()
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", f"{new},{old}")
    assert main(["server", "encryption-key", "rewrap"]) == 0
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", new)
    with live_server(postgres, audience=_ORIGIN) as url:
        assert _put(url, "mini", pinned, heartbeat, length=str(len(heartbeat))) == (200, _IDLE)
        assert main(["server", "key", "revoke", key.kid]) == 0
        assert _put(url, "other", other, heartbeat, length=str(len(heartbeat))) == (
            401,
            "server_key_revoked",
        )
    with psycopg.connect(postgres) as db:
        assert db.execute("SELECT name FROM machines").fetchall() == [("mini",)]
        assert db.execute("SELECT uid FROM runs").fetchall() == []
        assert db.execute("SELECT experiment FROM experiments").fetchall() == []


def _join_request(
    url: str, authorization: str | None, request: MachineJoinRequest, *, length: int | None = None
) -> tuple[int, str]:
    address = urlsplit(url)
    assert address.hostname is not None
    client = HTTPConnection(address.hostname, address.port, timeout=5)
    headers = {"Content-Type": "application/json"}
    if authorization is not None:
        headers["Authorization"] = authorization
    if length is not None:
        headers["Content-Length"] = str(length)
    try:
        client.request("POST", MACHINE_JOIN_ROUTE, request.model_dump_json(), headers)
        with client.getresponse() as response:
            assert response.getheader("Cache-Control") == "no-store"
            assert response.getheader("X-Content-Type-Options") == "nosniff"
            return response.status, response.read().decode()
    finally:
        client.close()


def _create_join_token(capsys: pytest.CaptureFixture[str], *flags: str) -> str:
    assert main(["server", "token", "create", "--owner", "alice", *flags]) == 0
    token = capsys.readouterr().out.strip()
    if not re.fullmatch(r"etudejoin_[A-Za-z0-9_-]{64}", token):
        pytest.fail("expected only the join token on stdout")
    return token


def test_join_token_states_and_atomic_exchange(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    lifetime_flags = ["server", "token", "create", "--owner", "alice", "--hours"]
    for hours in ("0", "nan", "inf"):
        assert main([*lifetime_flags, hours]) == 1
        assert "positive, finite token lifetime" in capsys.readouterr().err
    before = datetime.now(UTC)
    expired = _create_join_token(capsys, "--hours", "2")
    after = datetime.now(UTC)
    with psycopg.connect(postgres, autocommit=True) as db:
        PostgresLauncherStore(db, owner="alice").add_pool(Pool(name="owned"))
    token = _create_join_token(capsys, "--machine", "mini", "--pool", "owned")
    digest = "sha384:" + sha384(token.encode()).hexdigest()
    expired_digest = "sha384:" + sha384(expired.encode()).hexdigest()
    with psycopg.connect(postgres) as db:
        row = db.execute(
            "SELECT expires_at FROM join_tokens WHERE token_hash=%s", (expired_digest,)
        ).fetchone()
        lifetime = timedelta(hours=2)
        assert row is not None and before + lifetime <= row[0] <= after + lifetime
        db.execute("UPDATE join_tokens SET expires_at=now() WHERE token_hash=%s", (expired_digest,))
    name = MachineJoinRequest(name="hostname")
    bearer = "Bearer " + token
    # A newly exchanged key must work before an issuer cache refresh is possible.
    monkeypatch.setattr("etude.server.store._KEY_REFRESH_SECONDS", float("inf"))
    with live_server(postgres, audience=_ORIGIN) as url:
        for authorization, code in (
            (None, "missing_join_token"),
            ("Basic data", "missing_join_token"),
            ("Bearer not-a-token", "invalid_join_token"),
            ("Bearer etudejoin_" + "A" * 64, "invalid_join_token"),
            ("Bearer " + expired, "join_token_expired"),
        ):
            assert _join_request(url, authorization, name) == (401, code)
        assert _join_request(url, bearer, name, length=MAX_MACHINE_REQUEST_BYTES + 1) == (
            413,
            "server_file_too_large",
        )
        # An insert conflict happens after the token update. Its rollback must leave the token usable.
        with monkeypatch.context() as failure:
            failure.setattr(IssuerKey, "generate", classmethod(lambda cls: KEY))
            assert _join_request(url, bearer, name)[0] == 503
        sql_log = tmp_path / "sql.log"
        mark = sql_log.stat().st_size
        with ThreadPoolExecutor(max_workers=2) as workers:
            first = workers.submit(_join_request, url, bearer, name)
            second = workers.submit(_join_request, url, bearer, name)
            accepted, replayed = sorted(
                (first.result(), second.result()), key=lambda reply: reply[0]
            )
        assert accepted[0] == 200 and replayed == (401, "join_token_used")
        statements = sql_log.read_bytes()[mark:]
        # A contender that read an unused token before commit can also attempt
        # the conditional update, then read back the committed burn.
        assert 2 <= statements.count(b"FROM join_tokens") <= 3
        assert 1 <= statements.count(b"UPDATE join_tokens") <= 2
        assert statements.count(b"INSERT INTO issuer_keys") == 1
        membership = MachineCredential.model_validate_json(accepted[1])
        assert membership.name == "mini"
        key = IssuerKey.parse(membership.key)
        heartbeat = MachineHeartbeat(hardware=HARDWARE).model_dump_json().encode()
        grant = _grant("mini", key=key).sign(key)
        assert _put(url, "mini", grant, heartbeat, length=str(len(heartbeat))) == (200, _IDLE)
        grant = _grant("other", key=key).sign(key)
        assert _put(url, "other", grant, heartbeat, length=str(len(heartbeat))) == (
            403,
            "server_machine_scope_refused",
        )
        declaration = ExperimentDeclaration(experiment="lab", declared_at=datetime.now(UTC))
        body = declaration.model_dump_json().encode()
        signed = _experiment_token(_ORIGIN, "lab", body, key=key)
        assert _post(url, signed, None, body, route="/api/experiments") == 403

    with psycopg.connect(postgres) as db:
        assert set(db.execute("SELECT token_hash, used_at IS NOT NULL FROM join_tokens")) == {
            (expired_digest, False),
            (digest, True),
        }
        assert db.execute(
            "SELECT key_id,owner,machine_name FROM issuer_keys WHERE role='machine'"
        ).fetchall() == [(key.kid, "alice", "mini")]
        # The token, not the host, put the machine in its pool.
        assert db.execute("SELECT name,kind,pool FROM machines").fetchall() == [
            ("mini", "joined", "owned")
        ]
    dumped = _dump_postgres(postgres).decode()
    assert "sha384:" in dumped
    if token in dumped or expired in dumped or membership.key in dumped:
        pytest.fail("Postgres retained raw credential material")
    assert main(["server", "token", "list"]) == 0
    listing = capsys.readouterr().out.splitlines()
    assert len(listing) == 2
    assert listing[0].endswith(" expired")
    assert listing[1].startswith("alice  mini  owned  ") and listing[1].endswith(" used")
    if any(
        secret in line for line in listing for secret in (token, expired, digest, expired_digest)
    ):
        pytest.fail("token list exposed credential material")


def _rent_gpu(db: psycopg.Connection, deadline: datetime) -> None:
    db.execute(
        """INSERT INTO rentals(machine,usd_per_hour,cap_usd,deadline,kept,billed_usd,unit,usd_per_unit)
           VALUES ('gpu',1,1,%s,false,0,'usd',1)""",
        (deadline,),
    )


def test_rental_hardware_on_machines_changes_after_its_first_heartbeat(postgres: str) -> None:
    now = datetime.now(UTC)
    offer = GPU(id="Offered L4", min_vcpus=6, min_memory_gb=48)
    with psycopg.connect(postgres, autocommit=True) as db, live_server(postgres) as url:
        db.execute("INSERT INTO machines(name,kind) VALUES ('gpu','rented')")
        db.execute(
            """INSERT INTO sessions(id,machine,planned_at,autorun,hardware)
               VALUES ('rental','gpu',%s,false,%s::jsonb)""",
            (now, offer.model_dump_json()),
        )
        deadline = now + timedelta(hours=1)
        _rent_gpu(db, deadline)
        page = url + "/machines"
        before = _machine_row(_get(page), "gpu")
        assert "<td>Offered L4 with at least 6 vCPUs, 48 GB</td>" in before

        token = create_rental_join_token(db, "rental", deadline)
        assert token is not None
        member = post_machine_join(
            url, token, MachineJoinRequest(name="hostname", ephemeral=True), seconds=5
        )
        heartbeat = MachineHeartbeat(
            hardware=MachineHardware(
                cpus=8,
                memory_gb=64,
                accelerator="cuda",
                gpus=(MachineGPU(name="Observed <L4>", memory_gb=24),),
            )
        )
        worker = ServerSigner(url, IssuerKey.parse(member.key))
        put_heartbeat(worker, member.name, heartbeat.model_dump_json().encode(), seconds=5)
        after = _machine_row(_get(page + "/status"), "gpu")
        assert "<td>1× Observed &lt;L4&gt; (CUDA, 24 GB) · 8 CPUs · 64 GB</td>" in after
        assert "Offered L4" not in after
        assert 'action="/machines/gpu/terminate"' in after


@pytest.mark.parametrize("end", ["refused", "finished", "expired"])
def test_rental_join_is_scoped_to_its_open_session(
    postgres: str, end: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    request = MachineJoinRequest(name="hostname", ephemeral=True)
    heartbeat = MachineHeartbeat(labels=("rental",), hardware=HARDWARE)
    body = heartbeat.model_dump_json().encode()
    size = str(len(body))
    monkeypatch.setattr("etude.server.store._KEY_REFRESH_SECONDS", float("inf"))
    with (
        psycopg.connect(postgres, autocommit=True) as db,
        live_server(postgres) as url,
    ):

        def signed(name: str, key: IssuerKey = KEY) -> str:
            return _grant(name, key=key).model_copy(update={"origin": url}).sign(key)

        store = PostgresLauncherStore(db, owner="fixture")
        region = "us-west-2"
        storage = Storage(name="bucket", provider="s3", bucket="bucket", prefix="p", region=region)
        store.add_storage(storage)
        store.set_provider(Provider(name="fake", kind="runpod", registry="", storage="bucket"))
        store.set_ondemand(OnDemand(name="l4", template=L4, max_machines=1))
        db.execute("INSERT INTO machines(name,kind,ondemand) VALUES ('gpu','rented','l4')")
        db.execute(
            """INSERT INTO sessions(id,machine,planned_at,autorun)
               VALUES ('rental','gpu',%s,false)""",
            (now,),
        )
        deadline = now + timedelta(hours=1)
        _rent_gpu(db, deadline)
        work = Work(
            run="lab/train@0",
            attempt="resume",
            command="true",
            limit_seconds=60,
            limit_kind="out_of_time",
            seed=0,
            until=None,
            config=None,
            repo=None,
            commit=None,
            resumes=True,
        )
        packet = Packet(session="rental", deadline=deadline, work=(work,), kept=True)
        objects = BucketFixture()
        restored = {f"{work.run}/out/state/step-{step}.bin" for step in range(12)}
        objects.objects.update({f"p/{name}": b"state" for name in restored})
        bucket = Bucket(
            storage.bucket,
            region,
            Keys(access_key="fixture", secret_key="fixture"),
            objects,
        )
        keyring = configured_encryption_keyring(postgres)
        journal = PostgresJournal(db, lambda: keyring, BucketStorage(storage, bucket), owned=False)
        journal.prepare(packet)
        assert not journal.observe("rental").start_unknown
        token = create_rental_join_token(db, "rental", deadline)
        retry = create_rental_join_token(db, "rental", deadline)
        assert token is not None and retry is not None
        bearer = "Bearer " + token
        owned_token = "Bearer " + create_join_token(
            postgres, owner="alice", machine_name="gpu", pool=None, hours=1
        )
        assert _join_request(url, bearer, MachineJoinRequest(name="gpu")) == (
            403,
            "join_token_scope_refused",
        )
        assert _join_request(url, owned_token, request) == (403, "join_token_scope_refused")
        assert _join_request(url, owned_token, MachineJoinRequest(name="gpu")) == (
            409,
            "machine_name_in_use",
        )
        assert _put(url, "gpu", signed("gpu"), body, length=size) == (
            409,
            "machine_name_in_use",
        )

        # The host received the first boot, but its acknowledgement was lost.
        # Neither the retry nor an accidental owned join strands its first token.
        status, reply = _join_request(url, bearer, request)
        assert status == 200
        membership = MachineCredential.model_validate_json(reply)
        assert membership.name == "gpu"
        key = IssuerKey.parse(membership.key)
        grant = signed("gpu", key)
        assert create_rental_join_token(db, "rental", deadline) is None
        assert db.execute("SELECT count(*) FROM join_tokens WHERE session='rental'").fetchone() == (
            2,
        )
        assert _join_request(url, bearer, request) == (401, "join_token_used")
        assert _join_request(url, "Bearer " + retry, request) == (401, "join_token_used")
        status, reply = _put(url, "gpu", grant, body, length=size)
        assert status == 200
        initial = MachineReply.model_validate_json(reply)
        (outbox,) = initial.sessions
        assert outbox.packet == packet and outbox.storage is not None
        assert set(outbox.storage.restore) == restored
        assert initial.digest is not None
        assert journal.observe("rental").start_unknown
        report = SessionReport(
            observation=Observation(alive=True, progress=()), started=True, outbox=initial.digest
        )
        report_body = heartbeat.model_copy(update={"sessions": {"rental": report}})
        sent = report_body.model_dump_json().encode()
        log = tmp_path / "sql.log"
        mark = log.stat().st_size
        status, echoed = _put(url, "gpu", grant, sent, length=str(len(sent)))
        statements = log.read_bytes()[mark:]
        assert status == 200 and MachineReply.model_validate_json(echoed) == MachineReply(
            unchanged=("rental",)
        )
        assert len(echoed) * 50 < len(reply)
        assert statements.count(b"FROM sessions WHERE machine=") == 1
        assert journal.started("rental")
        db.execute("UPDATE sessions SET reported_at=now() - interval '3 minutes' WHERE id='rental'")
        assert journal.observe(
            "rental"
        ).alive  # the provider, not machine heartbeat age, owns liveness
        assert _put(url, "other", signed("other", key), body, length=size) == (
            403,
            "server_machine_scope_refused",
        )
        assert db.execute(
            "SELECT kind,ondemand,pool,labels FROM machines WHERE name='gpu'"
        ).fetchone() == ("rented", "l4", None, ["rental"])

        session = store.session("rental")
        if end == "expired":

            def source() -> tuple[int, bytes]:
                parts = urlsplit(url)
                assert parts.hostname is not None
                with closing(HTTPConnection(parts.hostname, parts.port, timeout=5)) as client:
                    client.request(
                        "GET",
                        "/api/machines/gpu/sources/" + "0" * 64,
                        headers={"Authorization": "Bearer " + signed("gpu", key)},
                    )
                    with client.getresponse() as response:
                        return response.status, response.read()

            assert source() == (404, b"source_not_found")
            before_expiry = db.execute(
                "SELECT report,reported_at FROM sessions WHERE id='rental'"
            ).fetchone()
            db.execute(
                "UPDATE rentals SET deadline=now() - interval '1 second' WHERE machine='gpu'"
            )
            assert _put(url, "gpu", signed("gpu", key), sent, length=str(len(sent))) == (
                401,
                "server_rental_expired",
            )
            assert source() == (401, b"server_rental_expired")
            assert (
                db.execute("SELECT report,reported_at FROM sessions WHERE id='rental'").fetchone()
                == before_expiry
            )
            assert db.execute(
                "SELECT revoked_at FROM issuer_keys WHERE key_id=%s", (key.kid,)
            ).fetchone() == (None,)
            assert store.session("rental").ended_at is None
            store.confirm_ended(session, datetime.now(UTC))
        elif end == "refused":
            store.record_refusal(session, datetime.now(UTC), "rental refused")
        else:
            # A local end frees the host to publish bootstrap diagnostics and
            # delete itself. It does not certify the provider's deletion.
            root = tmp_path / "sessions" / packet.session
            root.mkdir(parents=True)
            (root / "start-claim").touch()  # The fixture supplies the courier's final journal.
            (root / "pid").touch()
            host = join._Host(ServerSigner(url, key), "gpu", tmp_path, ephemeral=True)
            host.apply(initial)
            finished = datetime.now(UTC)
            (root / "ended").write_text(finished.isoformat())
            transfer = Transfer(
                id="final-upload",
                observed_at=finished,
                key="user-output",
                backend="bucket.example",
                completed=True,
                operation="PUT",
                purpose="result",
                status=200,
                supplied_bytes=256,
            )
            (root / "usage.jsonl").write_text(transfer.model_dump_json() + "\n")

            def lose_reply(
                signer: ServerSigner, name: str, body: bytes, *, seconds: float
            ) -> bytes:
                put_heartbeat(signer, name, body, seconds=seconds)
                raise OSError("final reply lost")

            with monkeypatch.context() as outage:
                outage.setattr(join, "put_heartbeat", lose_reply)
                with pytest.raises(OSError, match="final reply lost"):
                    host.heartbeat(heartbeat)
            assert host.heartbeat(heartbeat) == MachineReply()  # lost final reply
            assert store.usage(machine="gpu").supplied_bytes == 256
            assert journal.ended("rental") == finished
            assert not journal.claimed("rental")
            with pytest.raises(Refused, match="session 'rental' is closed"):
                journal.prepare(packet)
            assert store.session("rental").ended_at is None
            assert db.execute(
                "SELECT ended_at IS NOT NULL FROM machines WHERE name='gpu'"
            ).fetchone() == (True,)
            assert create_rental_join_token(db, "rental", deadline) is None
            store.confirm_ended(session, datetime.now(UTC))
        assert _put(url, "gpu", grant, body, length=size) == (401, "server_key_revoked")
        assert _join_request(url, "Bearer " + retry, request) == (401, "join_token_used")
    dump = _dump_postgres(postgres)
    if any(value.encode() in dump for value in (retry, token, membership.key)):
        pytest.fail("Postgres retained raw rental credentials")


def test_heartbeat_repeats_a_dispatch_only_until_applied(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.server.store._KEY_REFRESH_SECONDS", float("inf"))
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        db = pool.db
        now = datetime.now(UTC)
        root = tmp_path / "machine/sessions/change"
        root.mkdir(parents=True)
        packet = Packet(session="change", deadline=None, work=(), kept=True)
        # Lay out the initial empty packet as a host with a worker already running would.
        packet.place(root, {})
        db.execute(
            """INSERT INTO sessions(id,machine,planned_at,autorun)
               VALUES ('change',%s,%s,false)""",
            (pool.joined.name, now),
        )
        journal = PostgresJournal(db, lambda: configured_encryption_keyring(postgres))

        def poll(body: MachineHeartbeat) -> bytes:
            return put_heartbeat(
                pool.joined.signer, pool.joined.name, body.model_dump_json().encode(), seconds=5
            )

        beat = MachineHeartbeat(hardware=HARDWARE)
        work = Work(
            attempt="next",
            command="true # " + "fixture" * 512,
            limit_seconds=60,
            limit_kind="out_of_time",
            seed=None,
            until=None,
            config=None,
            repo=None,
            commit=None,
            run="exp/run",
        )
        with monkeypatch.context() as small:
            small.setattr("etude.server.journal.MAX_MACHINE_REPLY_BYTES", 2048)
            refusal = r"exp/run: session outbox is \d+\.\d KiB \(limit 2 KiB\)"
            with pytest.raises(Refused, match=refusal):
                large = packet.model_copy(update={"work": (work,)})
                journal.prepare(large)
            assert MachineReply.model_validate_json(poll(beat)) == MachineReply()
            journal.prepare(packet)
            first = poll(beat)
            with pytest.raises(DispatchRefused, match=refusal):
                journal.add("change", work)
            assert poll(beat) == first
        assert poll(beat) == first  # lost reply, or an older host
        decoded = MachineReply.model_validate_json(first)
        pool.joined.host.apply(decoded)
        report = pool.joined.host.reports()["change"]
        assert report.outbox == decoded.digest
        assert report.outbox is not None
        log = tmp_path / "sql.log"
        mark = log.stat().st_size
        journal.add("change", work)
        assert log.read_bytes()[mark:].count(b"SELECT machine, outbox,") == 1
        sent = beat.model_copy(update={"sessions": {"change": report}})
        updated = poll(sent)
        again = poll(sent)
        assert updated == again
        assert MachineReply.model_validate_json(updated).sessions[0].work == (work,)
        blocked = root / "work"
        blocked.touch()
        pool.joined.host.apply(MachineReply.model_validate_json(updated))
        assert pool.joined.host.reports()["change"].outbox == report.outbox
        blocked.unlink()
        pool.joined.host.apply(MachineReply.model_validate_json(updated))
        assert Work.model_validate_json((root / "work/next.json").read_bytes()) == work
        (root / "ended").write_text(now.isoformat())
        ack = beat.model_copy(update={"sessions": pool.joined.host.reports()})
        mark = log.stat().st_size
        unchanged = poll(ack)
        statements = log.read_bytes()[mark:]
        assert len(unchanged) * 50 < len(updated)
        assert MachineReply.model_validate_json(unchanged) == MachineReply(unchanged=("change",))
        assert statements.count(b"FROM sessions WHERE machine=") == 1
        assert statements.count(b"UPDATE sessions SET report=") == 1
        assert b"UPDATE sessions SET outbox_sent_at=" not in statements
        pool.joined.host.apply(MachineReply.model_validate_json(unchanged))
        assert pool.joined.host.reports()["change"].ended_at == now
        journal.add("change", work)  # retrying the same handoff does not produce a new version
        assert poll(ack) == unchanged

        # A provisioner from the preceding release updates only the sealed bytes.
        keyring = configured_encryption_keyring(postgres)
        prior = MachineReply.model_validate_json(updated).sessions[0]
        stopped = prior.model_copy(update={"stop": (work.attempt,)})
        db.execute(
            "UPDATE sessions SET outbox=%s WHERE id='change'",
            (
                keyring.seal(
                    stopped.model_dump_json().encode(), outbox_context("change", pool.joined.name)
                ),
            ),
        )
        changed = MachineReply.model_validate_json(poll(ack))
        assert changed.sessions == (stopped,)
        assert changed.digest != ack.sessions["change"].outbox


def test_machine_heartbeats_deliver_usage_in_bounded_replayable_batches(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        now = datetime.now(UTC)
        db, host = pool.db, pool.joined
        (run,) = submit(
            pool.scheduler, Job(command="true", max_hours=1, experiment="usage"), "mini"
        )
        pool.scheduler.tick()
        (attempt,) = pool.scheduler.attempts(run)
        (outbox,) = host.host.heartbeat(MachineHeartbeat(hardware=HARDWARE)).sessions
        root = tmp_path / "machine/sessions" / attempt.session
        root.mkdir(parents=True)
        outbox.packet.place(root, {})  # the host already has a local session journal
        host.heartbeat()
        events = tuple(
            Transfer(
                id=f"file-{index:03}",
                observed_at=now,
                key=f"file/{index}/" + "é" * 400,
                backend="example.invalid",
                completed=True,
                operation="PUT",
                purpose="checkpoint",
                machine="wrong-machine",
                session="wrong-session",
                run=run if index == 63 else None,
                attempt=attempt.id if index == 63 else None,
                status=200,
                supplied_bytes=100,
            )
            for index in range(64)
        )
        foreign = events[0].model_copy(
            update={"id": "foreign", "run": run, "attempt": "other-attempt"}
        )
        journal = root / "usage.jsonl"
        # The last line has not finished appending yet.
        journal.write_text(
            "\n".join(event.model_dump_json() for event in (*events[:-1], foreign, events[-1]))
        )
        assert journal.stat().st_size > MAX_MACHINE_REQUEST_BYTES

        def lose_reply(signer: ServerSigner, name: str, body: bytes, *, seconds: float) -> bytes:
            put_heartbeat(signer, name, body, seconds=seconds)
            raise OSError("reply lost after commit")

        store = PostgresLauncherStore(db)
        with monkeypatch.context() as outage:
            outage.setattr(join, "put_heartbeat", lose_reply)
            with pytest.raises(OSError, match="reply lost"):
                host.heartbeat()
        first = store.usage(machine=host.name)
        assert 0 < len(first.events) < len(events) - 1
        log = tmp_path / "sql.log"
        mark = log.stat().st_size
        host.heartbeat()  # the lost reply leaves the first batch pending
        assert store.usage(machine=host.name) == first
        host.heartbeat()
        assert [event.id for event in store.usage(machine=host.name).events] == [
            event.id for event in events[:-1]
        ]
        assert log.read_bytes()[mark:].count(b"INSERT INTO transfers(id,observed_at,body)") == 2

        with journal.open("ab") as output:
            output.write(b"\n")
        host.heartbeat()
        usage = store.usage()
        assert usage.supplied_bytes == 6400
        assert [(event.id, event.machine, event.session) for event in usage.events] == [
            (event.id, host.name, attempt.session) for event in events
        ]
        assert store.last_delivery(attempt.id) == now
        assert db.execute(
            "SELECT report #> '{observation,transfers}' FROM sessions WHERE id=%s",
            (attempt.session,),
        ).fetchone() == ([],)
        mark = log.stat().st_size
        host.heartbeat()
        assert b"INSERT INTO transfers" not in log.read_bytes()[mark:]
        plan = query_plan(
            store,
            lambda: store.retain_transfers((foreign,), session=attempt.session, machine=host.name),
        )
        assert any("Index Scan using launcher_attempts" in step for step in plan), plan


def test_ephemeral_join_waits_for_an_unchanged_open_session(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host_class = join._Host
    monkeypatch.setattr(
        join,
        "_Host",
        lambda signer, name, root, *, ephemeral: host_class(
            signer, name, tmp_path, ephemeral=ephemeral
        ),
    )
    monkeypatch.setattr(join, "_probe_hardware", lambda: HARDWARE)
    monkeypatch.setattr(
        join, "_join_credentials", lambda *args, **kw: (ServerSigner(_ORIGIN, KEY), "gpu", True)
    )
    replies = iter((MachineReply(unchanged=("rental",)), MachineReply()))
    monkeypatch.setattr(
        join, "put_heartbeat", lambda *args, **kw: next(replies).model_dump_json().encode()
    )
    monkeypatch.setattr(join, "select", lambda *args: None)
    join.join_machine(token="ephemeral", ephemeral=True)
    assert next(replies, None) is None


def test_ephemeral_join_retries_an_unreachable_server_and_503_but_not_a_used_token(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with (
        closing(socket.socket()) as unserved,
        psycopg.connect(postgres, autocommit=True) as db,
        live_server(postgres) as url,
    ):
        # A bound port without a listener refuses the first connection.
        unserved.bind(("127.0.0.1", 0))
        refused_port = unserved.getsockname()[1]
        connections: list[int | None] = []

        def connect(host: str, port: int | None, *, timeout: float | None) -> HTTPConnection:
            connections.append(port)
            return HTTPConnection(host, refused_port if len(connections) == 1 else port, timeout)

        # Web returns 503 on the first redemption (key insert conflicts). The
        # transaction rolls back so the same token can be redeemed after recovery.
        issuers = iter((KEY, IssuerKey.generate()))
        monkeypatch.setattr(IssuerKey, "generate", classmethod(lambda cls: next(issuers)))
        monkeypatch.setattr(push, "HTTPConnection", connect)
        monkeypatch.setattr(join, "_probe_hardware", lambda: HARDWARE)
        monkeypatch.setenv("ETUDE_SERVER_URL", url)
        monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
        deadline = datetime.now(UTC) + timedelta(seconds=30)
        monkeypatch.setenv("ETUDE_STARTUP_DEADLINE", deadline.isoformat())
        db.execute("INSERT INTO machines(name,kind) VALUES ('gpu','rented')")
        _rent_gpu(db, deadline)
        db.execute(
            """INSERT INTO sessions(id,machine,planned_at,autorun)
               VALUES ('rental','gpu',now(),false)"""
        )
        token = create_rental_join_token(db, "rental", deadline)
        assert token is not None
        command = ["machine", "join", "--ephemeral", "--token", token]
        assert main(command) == 0
        joined = capsys.readouterr()
        assert "joined as gpu" in joined.out
        assert f"Etude Server at {url}" in joined.err and "retrying join" in joined.err
        assert len(connections) == 4  # refused, 503, admitted, then one heartbeat
        burned = db.execute("SELECT used_at FROM join_tokens WHERE session='rental'").fetchall()
        assert len(burned) == 1 and burned[0][0] is not None
        assert db.execute("SELECT count(*) FROM issuer_keys WHERE role='machine'").fetchone() == (
            1,
        )

        assert main(command) == 1
        replay = capsys.readouterr()
        assert "join_token_used" in replay.err
        assert len(connections) == 5  # The terminal reply never starts a retry.
        assert (
            db.execute("SELECT used_at FROM join_tokens WHERE session='rental'").fetchall()
            == burned
        )
        if any(token in stream for stream in (joined.out, joined.err, replay.err)):
            pytest.fail("machine join printed the rental token")


def test_ephemeral_machine_join_never_uses_owned_membership(
    postgres: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    home_path = tmp_path / "home"
    home_path.mkdir()
    membership = home_path / "machine.json"
    membership.write_text("an unrelated membership")
    monkeypatch.setenv("ETUDE_HOME", str(home_path))
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    monkeypatch.delenv("ETUDE_JOIN_TOKEN", raising=False)
    assert main(["machine", "join", "--ephemeral"]) == 1
    assert "--ephemeral requires --token or ETUDE_JOIN_TOKEN" in capsys.readouterr().err

    with psycopg.connect(postgres, autocommit=True) as db, live_server(postgres) as url:
        db.execute("INSERT INTO machines(name,kind) VALUES ('gpu','rented')")
        deadline = datetime.now(UTC) + timedelta(hours=1)
        _rent_gpu(db, deadline)
        db.execute(
            """INSERT INTO sessions(id,machine,planned_at,autorun)
               VALUES ('rental','gpu',now(),false)"""
        )
        token = create_rental_join_token(db, "rental", deadline)
        assert token is not None
        result = subprocess.run(
            [sys.executable, "-m", "etude", "machine", "join", "--ephemeral", "--label", "fixture"],
            env={**os.environ, "ETUDE_JOIN_TOKEN": token, "ETUDE_SERVER_URL": url},
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        assert "joined as gpu" in result.stdout
        if token in result.stdout or token in result.stderr:
            pytest.fail("machine join printed the rental token")
        assert db.execute("SELECT labels FROM machines WHERE name='gpu'").fetchone() == (
            ["fixture"],
        )
    assert membership.read_text() == "an unrelated membership"
    assert list(home_path.iterdir()) == [membership]


def test_machine_join_saves_restarts_and_replaces_membership(
    postgres: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    token = _create_join_token(capsys, "--machine", "mini")
    replacement = _create_join_token(capsys)
    monkeypatch.setenv("ETUDE_SERVER_URL", _ORIGIN)
    monkeypatch.setenv("ETUDE_MACHINE", "different-hostname")
    monkeypatch.setattr(join, "_probe_hardware", lambda: HARDWARE)
    path = home() / "machine.json"

    def stop_after_heartbeat(*args: object) -> None:
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr(join, "select", stop_after_heartbeat)
    with live_server(postgres, audience=_ORIGIN) as url:
        address = urlsplit(url)
        assert address.hostname is not None
        loopback = address.hostname

        def proxy(
            host: str, port: int | None, *, timeout: float | None, context: ssl.SSLContext | None
        ) -> HTTPConnection:
            # A local backend stands in for the HTTPS reverse proxy.
            assert host == "etude.example"
            if context is not None:
                assert context.minimum_version == ssl.TLSVersion.TLSv1_3
                assert context.check_hostname
            return HTTPConnection(loopback, address.port, timeout=timeout)

        monkeypatch.setattr("etude.push.HTTPSConnection", proxy)
        assert main(["machine", "join", "other", "--token", token]) == 0
        assert capsys.readouterr().out.splitlines() == [
            "joined as mini",
            f"server: {_ORIGIN}/machines",
        ]
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        saved = join.Membership.model_validate_json(path.read_bytes())
        assert (saved.origin, saved.name) == (_ORIGIN, "mini")
        with psycopg.connect(postgres, autocommit=True) as db:
            assert db.execute("SELECT name FROM machines").fetchall() == [("mini",)]
            db.execute("DELETE FROM machines")
            for variable in ("ETUDE_SERVER_URL", "ETUDE_SERVER_KEY", "ETUDE_MACHINE"):
                monkeypatch.delenv(variable, raising=False)
            assert main(["machine", "join"]) == 0
            assert capsys.readouterr().out.strip() == f"server: {_ORIGIN}/machines"
            assert db.execute("SELECT name FROM machines").fetchall() == [("mini",)]

            assert main(["machine", "join", "other"]) == 1
            assert "already joined as mini" in capsys.readouterr().err
            monkeypatch.setenv("ETUDE_SERVER_URL", _ORIGIN)
            assert main(["machine", "join", "--token", token]) == 1
            replay = capsys.readouterr().err
            assert "join_token_used" in replay and "already joined as mini" in replay
            assert "run etude machine join without --token" in replay
            assert join.Membership.read(path) == saved

            # Even with an active admin key in the environment the revoked membership wins.
            assert main(["server", "key", "revoke", IssuerKey.parse(saved.key).kid]) == 0
            capsys.readouterr()
            db.execute("DELETE FROM machines")
            monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
            assert main(["machine", "join"]) == 0
            rejected = capsys.readouterr()
            assert not rejected.out and "HTTP 401" in rejected.err
            assert "machine key for mini" in rejected.err and "fresh --token" in rejected.err
            assert "ETUDE_SERVER_KEY" not in rejected.err
            assert db.execute("SELECT name FROM machines").fetchall() == []

            monkeypatch.setenv("ETUDE_MACHINE", "renamed")
            assert main(["machine", "join", "--token", replacement]) == 0
            assert capsys.readouterr().out.splitlines() == [
                "joined as renamed",
                f"server: {_ORIGIN}/machines",
            ]
            replaced = join.Membership.model_validate_json(path.read_bytes())
            assert (replaced.origin, replaced.name) == (_ORIGIN, "renamed")
            assert replaced != saved and stat.S_IMODE(path.stat().st_mode) == 0o600
            assert db.execute("SELECT name FROM machines").fetchall() == [("renamed",)]
            assert not list(path.parent.glob(".machine-*"))


def test_machine_join_override_heartbeats_through_restart_and_ends_on_term(
    postgres: str, tmp_path: Path
) -> None:
    errors = tmp_path / "stderr"
    name = "mini at home"
    with ExitStack() as scope, psycopg.connect(postgres, autocommit=True) as db:
        # Record committed writes so the test can count clean stops.
        db.execute("""
            CREATE TABLE machine_changes (ended boolean);
            CREATE FUNCTION record_machine_change() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO machine_changes (ended) VALUES (NEW.ended_at IS NOT NULL);
                RETURN NEW;
            END $$;
            CREATE TRIGGER machine_change AFTER INSERT OR UPDATE ON machines
                FOR EACH ROW EXECUTE FUNCTION record_machine_change();
            """)
        server = scope.enter_context(ExitStack())
        url = server.enter_context(live_server(postgres))
        process = scope.enter_context(
            subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    "from etude import join; from etude.cli import main; "
                    "join._HEARTBEAT_SECONDS = 0.25; raise SystemExit(main())",
                    "machine",
                    "join",
                    name,
                    "--label",
                    "one",
                    "--label",
                    "two",
                ],
                env={
                    **os.environ,
                    "ETUDE_MACHINE": "configured-name",
                    "ETUDE_SERVER_URL": url,
                    "ETUDE_SERVER_KEY": KEY.text(),
                },
                stdout=subprocess.PIPE,
                stderr=scope.enter_context(errors.open("w")),
                text=True,
            )
        )

        def has_updates() -> bool:
            return (
                db.execute("SELECT 1 FROM machine_changes OFFSET 1 LIMIT 1").fetchone() is not None
            )

        scope.callback(_stop_process, process)
        _wait_for(has_updates)
        row = db.execute(
            "SELECT name, labels, ended_at, seen_at > joined_at, hardware FROM machines"
        ).fetchone()
        assert row is not None
        assert row[:-1] == (name, ["one", "two"], None, True)
        inventory = MachineHardware.model_validate(row[-1])
        assert inventory.cpus and inventory.memory_gb
        assert inventory.platform == platform.system() and inventory.arch == platform.machine()
        assert ">online</span>" in _machine_row(_get(url + "/machines"), name)

        server.close()
        _wait_for(lambda: bool(errors.read_text()))
        db.execute("DELETE FROM machines WHERE name = %s", (name,))
        port = urlsplit(url).port
        assert port is not None
        with live_server(postgres, port=port) as restarted:
            assert restarted == url

            def recovered() -> bool:
                return db.execute("SELECT ended_at FROM machines").fetchone() == (None,)

            _wait_for(recovered)
            process.send_signal(signal.SIGTERM)
            output, _ = process.communicate(timeout=5)
            assert ">offline</span>" in _machine_row(_get(url + "/machines/status"), name)
        assert process.returncode == 0
        assert output.splitlines() == [f"server: {url}/machines"]
        diagnostics = errors.read_text().splitlines()
        assert len(diagnostics) == 1 and diagnostics[0].startswith("Etude Server: ")
        assert db.execute("SELECT ended_at=seen_at FROM machines").fetchall() == [(True,)]
        assert db.execute("SELECT count(*) FROM machine_changes WHERE ended").fetchone() == (1,)


@pytest.mark.parametrize("configured_name", ["mini", None])
def test_machine_join_and_local_run_share_one_machine(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    configured_name: str | None,
) -> None:
    name = configured_name or socket.gethostname()
    etude = Path(sys.executable).with_name("etude")
    recipe = tmp_path / "machine_inventory_run.py"
    source = tmp_path / "track"
    source.mkdir()
    with live_server(postgres) as url, ExitStack() as scope:
        monkeypatch.setenv("ETUDE_SERVER_URL", url)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        if configured_name is not None:
            monkeypatch.setenv("ETUDE_MACHINE", configured_name)
        else:
            monkeypatch.delenv("ETUDE_MACHINE", raising=False)
        join_process = scope.enter_context(subprocess.Popen([etude, "machine", "join"], text=True))
        scope.callback(_stop_process, join_process)
        page = url + "/machines"
        _wait_for(lambda: ">online</span>" in _get(page))
        recipe.write_text(
            f"""
from pydantic import BaseModel

from etude import track
from tests.test_machines import _assert_busy_machine

class Config(BaseModel):
    pass

def train(config: Config) -> None:
    with track(config=config):
        _assert_busy_machine({page!r}, {name!r})
"""
        )
        assert main(["run", str(recipe), "--source", str(source)]) == 0
        join_process.send_signal(signal.SIGTERM)
        assert join_process.wait(timeout=10) == 0


def _assert_busy_machine(page: str, name: str) -> None:
    _wait_for(lambda: ">busy</span>" in _get(page))
    html = _get(page)
    row = _machine_row(html, name)
    assert html.count('<tr><th scope="row">') == 1
    assert ">busy</span>" in row and " CPU" in row
    assert "/runs/" in row and "machine_inventory_run" in row


def test_machine_join_rejects_an_oversized_live_heartbeat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.setenv("ETUDE_SERVER_URL", _ORIGIN)
    monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
    monkeypatch.setattr(join, "_probe_hardware", lambda: HARDWARE)
    monkeypatch.setattr(join, "_sample_telemetry", lambda **_: None)
    monkeypatch.setattr("etude.push._exchange", lambda *args: pytest.fail("unexpected push"))
    # JSON false takes one more byte than true. Only the clean stop fits.
    sample = MachineHeartbeat(labels=("x",), hardware=HARDWARE, ended=True)
    label = "x" * (MAX_MACHINE_REQUEST_BYTES - len(sample.model_dump_json().encode()) + 1)
    assert main(["machine", "join", "mini", "--label", label]) == 1
    assert "machine heartbeat is 64.1 KiB (limit 64 KiB)" in capsys.readouterr().err


def test_machine_reply_limit_checks_for_one_more_byte(monkeypatch: pytest.MonkeyPatch) -> None:
    assert MAX_MACHINE_REPLY_BYTES == 32 * 1024 * 1024
    limit = 64 * 1024
    monkeypatch.setattr(push, "MAX_MACHINE_REPLY_BYTES", limit)
    signer = ServerSigner(_ORIGIN, KEY)
    body = MachineHeartbeat(hardware=HARDWARE).model_dump_json().encode()
    reply = _IDLE.encode().ljust(limit)
    for payload in (reply, reply + b" "):
        response = SimpleNamespace(status=200, read=BytesIO(payload).read)
        monkeypatch.setattr(push, "_response", lambda *_: nullcontext(response))
        if len(payload) == limit:
            assert put_heartbeat(signer, "mini", body, seconds=None) == reply
        else:
            with pytest.raises(OSError, match=r"64\.1 KiB \(limit 64 KiB\)"):
                put_heartbeat(signer, "mini", body, seconds=None)


def test_machine_join_without_a_server_says_how_to_configure_one(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_KEY", raising=False)
    assert main(["machine", "join", "mini"]) == 1
    assert "set ETUDE_SERVER_URL and ETUDE_SERVER_KEY" in capsys.readouterr().err


@pytest.mark.skipif(sys.platform != "darwin", reason="uses the macOS hardware probe")
def test_join_reports_memory_with_a_minimal_service_path(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    memory_gb = join._probe_hardware().memory_gb
    assert memory_gb is not None and memory_gb > 0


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


@dataclass(frozen=True)
class _JoinedPool:
    """One pool's scheduler, its host, a rental service it may also use, and the database."""

    scheduler: Scheduler
    joined: JoinedHost
    rentals: FakeService
    db: psycopg.Connection
    url: str

    def step(self) -> None:
        """One scheduler pass, as `etude server provisioner` runs it, and one heartbeat."""
        self.scheduler.tick()
        self.joined.heartbeat()


@contextmanager
def _joined_pool(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[_JoinedPool]:
    """A one-machine pool whose host joined with a token, seen once before anything is queued."""
    with live_server(postgres) as url, psycopg.connect(postgres, autocommit=True) as db:
        # The joined host strips this before running work.
        monkeypatch.setenv("ETUDE_SERVER_URL", url)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        keyring = configured_encryption_keyring(postgres)
        journal = PostgresJournal(db, lambda: keyring)
        rentals = FakeService(Clock())
        scheduler = Scheduler(
            PostgresLauncherStore(db, owner="fixture"),
            {
                "joined": ProviderService(
                    lambda machine: Executor(OwnedMachine(), journal),
                    startup_seconds=0,
                ),
                "runpod": ProviderService(lambda demand: rentals, Safeguards(), startup_seconds=0),
            },
            sign_run=lambda run: ServerSigner(url, run_issuer(db, keyring, str(run.uid))),
        )
        scheduler.add_pool(Pool(name="mini"))
        joined = join_host(postgres, url, "mini", tmp_path / "machine")
        try:
            yield _JoinedPool(scheduler, joined, rentals, db, url)
        finally:
            joined.close()


def _play_large_eval(match: Match) -> Tables:
    return {"scores": [{"seat": 0, "score": 1}]}


def test_large_eval_job_quotes_dispatches_and_shows_launched_config(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # One ordinary authored config, repeated in each of 640 match records.
    experiment = "match_scale"
    job = EvalJob(
        tournament=RoundRobin(
            name="comparison",
            environment=environment("local"),
            config={"rules": "fixture <rules> https://example.test/private " + "x" * 3100},
            games=640,
        ),
        enter=(Code(name="left"), Code(name="right")),
        play=_play_large_eval,
        repo=None,
        max_hours=1,
    )
    runs = tuple(expand_runs(job.lower(ExperimentState(experiment=experiment))))
    (run,) = runs
    (evaluation,) = evaluation_group(run.job).evaluations
    assert len(evaluation.matches) == 640
    order = QuoteRequest(experiment=experiment, runs=runs, pool="mini")
    quote_size = len(order.model_dump_json().encode())
    assert 2 * 1024 * 1024 < quote_size < 3 * 1024 * 1024

    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        server = client.ServerClient(ServerSigner(pool.url, KEY))
        assert len(server.quote(runs, pool="mini").machines) == 1
        (address,) = server.launch(runs, pool="mini")
        pool.scheduler.tick()
        (attempt,) = pool.scheduler.attempts(address)
        host = pool.joined.host
        reply = host.heartbeat(MachineHeartbeat(hardware=HARDWARE))
        assert len(reply.model_dump_json().encode()) < 1.25 * quote_size
        # Exercise host file placement without starting the evaluator.
        worker = Mock(pid=123)
        worker.poll.return_value = None
        monkeypatch.setattr(join, "Popen", lambda *args, **kwargs: worker)
        host.apply(reply)
        assert host.reports()[attempt.session].outbox == reply.digest

        root = tmp_path / "machine/sessions" / attempt.session
        packet = Packet.model_validate_json((root / "packet.json").read_bytes())
        (work,) = packet.work
        assert work.config == run.job.config
        target = ServerGrantTarget.model_validate_json(
            (root / ".server" / f"{attempt.id}.json").read_bytes()
        )
        assert target.context.config is None
        started = datetime.now(UTC)
        observation = AttemptObservation(
            producer_seq=1,
            phase="running",
            started_at=started,
            finished_at=None,
            outcome=None,
            cause=None,
            exit_code=None,
            clocks={},
            tally=None,
            context=target.context,
            console=None,
        )
        assert push.MAX_OBSERVATION_BYTES == 8 * 1024 * 1024
        assert len(observation.model_dump_json().encode()) < 64 * 1024
        assert (
            _post(pool.url, target.token, None, b"", length=push.MAX_OBSERVATION_BYTES + 1) == 413
        )
        post_observation(target, observation)
        uid = work.run_uid
        assert uid is not None
        record = RunRecord(uid=uid, id=address, experiment=experiment, kind="evaluation")
        post_file(target, "run.json", record.model_dump_json().encode(), started)
        _wait_projection(postgres, uid)
        url = pool.url + push.run_path(uid)
        assert 'href="?tab=config">Config</a>' in _get(url)
        log = tmp_path / "sql.log"
        mark = log.stat().st_size
        _get(url + "?tab=config&observe=1")
        assert b"r.spec ->> 'config'" not in log.read_bytes()[mark:]
        mark = log.stat().st_size
        page = _get(url + "?tab=config")
        assert "fixture &lt;rules&gt; [redacted URL]" in page
        assert "example.test/private" not in page
        assert log.read_bytes()[mark:].count(b": SELECT") == 3
        snapshot = Snapshot(pool.db)
        plan = query_plan(
            snapshot.control,
            lambda: snapshot.detail(uid, tab="config", observe=False, public=False),
        )
        assert any("launcher_runs_run_uid_key" in step for step in plan), plan

        # A worker with a retained grant may still send its own sanitized snapshot.
        legacy_context = target.context.model_copy(update={"config": '{"rules":"prior snapshot"}'})
        legacy = observation.model_copy(update={"producer_seq": 2, "context": legacy_context})
        post_observation(target, legacy)
        page = _get(url + "?tab=config")
        assert "prior snapshot" in page
        assert "fixture &lt;rules&gt;" not in page


def _until(step: Callable[[], None], done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 60
    while not done():
        assert time.monotonic() < deadline
        step()
        time.sleep(0.1)


def test_joined_machine_runs_pool_work_without_server_credentials(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler, step, db = pool.scheduler, pool.step, pool.db
        command = 'test -z "$ETUDE_SERVER_URL" && echo clean'
        (run,) = submit(scheduler, Job(command=command, max_hours=1, experiment="demo"), "mini")
        _until(step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "succeeded"
        (attempt,) = scheduler.attempts(run)
        assert attempt.machine == "mini-host"
        session = tmp_path / "machine/sessions" / attempt.session
        grant = session / ".server" / f"{attempt.id}.json"
        assert stat.S_IMODE(grant.stat().st_mode) == 0o600
        token = ServerGrantTarget.model_validate_json(grant.read_bytes()).token
        grant_is_private = token not in (session / "packet.json").read_text()
        assert grant_is_private
        log = session / "attempts" / attempt.id / "log"
        assert "clean" in log.read_text()
        # The provisioner wrote the outbox sealed; Web is the only reader that opens it.
        (sealed,) = db.execute("SELECT outbox FROM sessions").fetchone() or ()
        assert b"mini-host" not in bytes(sealed) and command.encode() not in bytes(sealed)


def test_joined_console_follows_retained_positions_and_only_closes_on_final_output(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        (run,) = submit(pool.scheduler, Job(command="true", max_hours=1, experiment="demo"), "mini")
        pool.scheduler.tick()
        beat = MachineHeartbeat(hardware=HARDWARE).model_dump_json().encode()
        reply = put_heartbeat(pool.joined.signer, "mini-host", beat, seconds=5)
        (outbox,) = MachineReply.model_validate_json(reply).sessions
        (target,) = outbox.grants.values()
        (attempt,) = pool.scheduler.attempts(run)
        cursor = LogCursor()
        started_at = datetime.now(UTC)

        def publish(sequence: int, console: ConsoleObservation, *, done: bool = False) -> None:
            observation = AttemptObservation(
                producer_seq=sequence,
                phase="done" if done else "running",
                started_at=started_at,
                finished_at=datetime.now(UTC) if done else None,
                outcome="succeeded" if done else None,
                cause=None,
                exit_code=0 if done else None,
                clocks={},
                tally=None,
                context=target.context,
                console=console,
            )
            post_observation(target, observation, seconds=5)

        def read_job() -> LogStream:
            (stream,) = (s for s in client.logs(run=run).streams if s.producer == "job")
            return stream

        assert not read_job().received
        tail = ConsoleTail(max_bytes=46)
        publish(1, tail.observation(complete=False))
        silent = read_job()
        assert silent.received and silent.text == "" and not silent.complete
        assert silent.observed_at is not None

        tail.write("café\ntoken=fixture-value-to-omit\n".encode())
        publish(2, tail.observation(complete=False))
        assert "".join(cursor.changes(read_job())) == "café\ntoken=[redacted]\n"
        tail.write("new: 雪\nlast complete line\n".encode())
        publish(3, tail.observation(complete=False), done=True)
        exited = read_job()
        assert exited.truncated and not exited.complete
        assert "".join(cursor.changes(exited)) == "new: 雪\nlast complete line\n"
        publish(4, tail.observation(complete=True), done=True)
        closed = read_job()
        assert closed.complete and "".join(cursor.changes(closed)) == ""
        assert closed.id == f"{attempt.session}/{attempt.id}"

        # Read just the selected allocation and its one evidence row out of attempt history.
        store = PostgresLauncherStore(pool.db)
        plan = query_plan(store, lambda: store.pushed_logs([attempt]))
        assert any("Index Scan using launcher_attempts_pkey" in row for row in plan), "\n".join(
            plan
        )
        assert any(
            "Index Cond:" in row
            and "run_uid = r.run_uid" in row
            and ("attempt_id = t.id" in row or "number = t.number" in row)
            for row in plan
        ), "\n".join(plan)


def test_cancelling_a_joined_run_stops_its_worker(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler, step = pool.scheduler, pool.step
        (run,) = submit(scheduler, Job(command="sleep 60", max_hours=1, experiment="demo"), "mini")
        _until(step, lambda: scheduler.read(run).phase == "running")
        scheduler.cancel(run)
        _until(step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "cancelled"


def test_joined_host_retries_a_stop_note_on_the_next_heartbeat(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler = pool.scheduler
        (run,) = submit(scheduler, Job(command="sleep 30", max_hours=1, experiment="demo"), "mini")
        _until(pool.step, lambda: scheduler.read(run).phase == "running")
        (attempt,) = scheduler.attempts(run)
        stop = tmp_path / "machine" / "sessions" / attempt.session / "stop" / attempt.id
        scheduler.cancel(run)
        scheduler.tick()
        touch = Path.touch

        def refused(path: Path, mode: int = 0o666, exist_ok: bool = True) -> None:
            if path == stop:
                raise PermissionError("stop file temporarily unavailable")
            touch(path, mode, exist_ok)

        with monkeypatch.context() as disk:
            disk.setattr(Path, "touch", refused)
            pool.joined.heartbeat()
            assert not stop.exists()
            assert "stop file temporarily unavailable" in capsys.readouterr().err

        # No new command or scheduler pass is needed to receive the same stop.
        pool.joined.heartbeat()
        assert stop.exists()
        _until(pool.step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "cancelled"
        assert len(scheduler.attempts(run)) == 1


def test_joined_host_reports_worker_exit_after_acknowledging_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = join._Host(ServerSigner("http://127.0.0.1:8765", KEY), "mini", tmp_path)
    outbox = Outbox(packet=Packet(session="held", deadline=None, work=()))
    # A child can die after the end request without writing an ended marker.
    with subprocess.Popen(["cat"], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as worker:
        assert worker.stdin is not None
        with worker.stdin:
            monkeypatch.setattr(join, "Popen", lambda *args, **kwargs: worker)
            host.apply(MachineReply(sessions=(outbox,), digest="initial"))
            assert host.reports()["held"].observation.alive
            ending = outbox.model_copy(update={"end": True})
            host.apply(MachineReply(sessions=(ending,), digest="ending"))
        worker.wait(timeout=5)

    host.apply(MachineReply(unchanged=("held",)))
    report = host.reports()["held"]
    assert report.outbox == "ending"
    assert not report.observation.alive and report.ended_at is not None


def test_joined_host_does_not_end_a_session_while_its_courier_delivers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = join._Host(ServerSigner("http://127.0.0.1:8765", KEY), "mini", tmp_path)
    session = tmp_path / "sessions" / "held"
    outbox = Outbox(
        packet=Packet(session="held", deadline=None, work=()),
        storage=StorageDelivery(),
    )
    # Hold the courier at its final delivery boundary without reaching a bucket.
    with subprocess.Popen(["cat"], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as courier:
        assert courier.stdin is not None
        with courier.stdin:
            monkeypatch.setattr(join, "Popen", lambda *args, **kwargs: courier)
            host.apply(MachineReply(sessions=(outbox,)))
            (session / "ended").write_text(datetime.now(UTC).isoformat())
            end = MachineReply(sessions=(outbox.model_copy(update={"end": True}),))
            host.apply(end)
            report = host.reports()["held"]
            assert report.observation.alive and report.ended_at is None
        assert courier.wait(timeout=5) == 0
        host.apply(end)
        report = host.reports()["held"]
        assert not report.observation.alive and report.ended_at is not None


def test_a_machine_turned_off_or_gone_quiet_takes_no_work(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler, step, db = pool.scheduler, pool.step, pool.db
        db.execute("UPDATE machines SET off=true")
        (run,) = submit(scheduler, Job(command="true", max_hours=1, experiment="demo"), "mini")
        step()
        assert scheduler.read(run).phase == "queued"
        db.execute("UPDATE machines SET off=false, seen_at=now() - interval '3 minutes'")
        scheduler.tick()
        assert scheduler.read(run).phase == "queued"
        _until(step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "succeeded"


def test_a_run_that_may_rent_takes_a_free_joined_machine_first(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler = pool.scheduler
        scheduler.add_storage(
            Storage(name="bucket", provider="s3", bucket="b", prefix="p", region="us-west-2")
        )
        scheduler.set_provider(Provider(name="fake", kind="runpod", registry="", storage="bucket"))
        scheduler.add_ondemand(OnDemand(name="l4", template=L4, max_machines=1))
        job = Job(command="true", max_hours=1, max_usd=Decimal(5), experiment="demo")
        (run,) = submit(scheduler, job, "mini", rent="l4")
        _until(pool.step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "succeeded"
        assert [a.machine for a in scheduler.attempts(run)] == ["mini-host"]
        assert pool.rentals.creates == 0 and pool.rentals.offers == 0


def test_a_cuda_job_waits_for_a_joined_machine_that_reported_cuda(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler = pool.scheduler
        cuda = Job(
            command="true",
            max_hours=1,
            experiment="demo",
            runtime=Runtime(python="python3", cuda="12.4"),
        )
        (run,) = submit(scheduler, cuda, "mini")
        scheduler.tick()
        assert scheduler.read(run).reason == "waiting for mini: no free machine with CUDA"
        pool.db.execute("""UPDATE machines SET hardware = hardware || '{"accelerator": "cuda"}'""")
        scheduler.tick()
        assert [a.machine for a in scheduler.attempts(run)] == ["mini-host"]


def test_a_cancelled_run_whose_host_goes_silent_settles_cancelled(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler = pool.scheduler
        # Short enough that the orphaned worker ends with the test.
        job = Job(command="sleep 3", max_hours=1, experiment="demo")
        (run,) = submit(scheduler, job, "mini")
        _until(pool.step, lambda: scheduler.read(run).phase == "running")
        scheduler.cancel(run)
        pool.db.execute("UPDATE sessions SET reported_at=now() - interval '3 minutes'")
        _until(scheduler.tick, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "cancelled"


def test_a_job_that_ends_while_the_server_is_unreachable_reports_its_exit(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler = pool.scheduler
        (run,) = submit(scheduler, Job(command="sleep 1", max_hours=1, experiment="demo"), "mini")
        _until(pool.step, lambda: scheduler.read(run).phase == "running")

        def exited() -> bool:
            reports = pool.joined.host.reports().values()
            return any(p.outcome for r in reports for p in r.observation.progress)

        # No heartbeat reaches the server; the provisioner keeps passing.
        _until(scheduler.tick, exited)
        assert not scheduler.read(run).done
        _until(pool.step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "succeeded"
        assert len(scheduler.attempts(run)) == 1


def test_machine_off_keeps_new_work_away_until_it_is_on(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler = pool.scheduler
        assert main(["machine", "off", "mini-host"]) == 0
        (run,) = submit(scheduler, Job(command="true", max_hours=1, experiment="demo"), "mini")
        pool.step()
        assert scheduler.read(run).phase == "queued"
        page = _get(pool.url + "/machines")
        assert ">off</span>" in page and 'action="/machines/mini-host/on"' in page

        assert _browser_ask(pool.url, "/machines/mini-host/on") == (303, "/machines", "")
        _until(pool.step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "succeeded"
        assert 'action="/machines/mini-host/off"' in _get(pool.url + "/machines")

        signer = ServerSigner.configured()
        assert signer is not None
        with pytest.raises(EtudeError) as missing:
            control_request(signer, "POST", "/api/machines/nowhere/off")
        assert (missing.value.status, missing.value.code) == (404, "machine_not_found")


def test_admins_create_and_change_pools_over_http(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        signer = ServerSigner.configured()
        assert signer is not None
        assert control_request(
            signer, "PUT", "/api/pools/mini", body={"capacity": {"vcpus": 2}}
        ) == {**Pool(name="mini", capacity=Capacity(vcpus=2)).model_dump(mode="json")}
        control_request(signer, "PUT", "/api/pools/spare", body={"off": True})
        assert {p.name: (p.capacity, p.off) for p in pool.scheduler.pools()} == {
            "mini": (Capacity(vcpus=2), False),
            "spare": (None, True),
        }
        with pytest.raises(EtudeError) as unknown:
            control_request(signer, "PUT", "/api/pools/mini", body={"storage": "nowhere"})
        assert (unknown.value.status, unknown.value.code) == (404, "storage_not_found")


def test_a_pool_with_storage_runs_its_work_through_a_courier(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage = Storage(name="bucket", provider="s3", bucket="b", prefix="p", region="us-east-1")
    objects = BucketFixture()
    bucket = Bucket(storage.bucket, "us-east-1", Keys(access_key="a", secret_key="s"), objects)
    monkeypatch.setattr(provisioner, "open_bucket", lambda *args, **kwargs: bucket)
    boot_credentials = (
        "RUNPOD_API_KEY",
        "CONTAINER_API_KEY",
        "ETUDE_PACKAGE_URL",
        "ETUDE_BOOTSTRAP_LOG_URL",
        "ETUDE_JOIN_TOKEN",
    )
    for name in boot_credentials:
        monkeypatch.setenv(name, "fixture-boot-capability")
    archive = BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        member = tarfile.TarInfo("train.txt")
        tar.addfile(member, BytesIO(b""))
    digest = sha256(archive.getvalue()).hexdigest()
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        signer = ServerSigner.configured()
        assert signer is not None
        control_request(signer, "PUT", "/api/storages/bucket", body=storage.model_dump())
        set_pool = {"storage": "bucket"}
        assert control_request(signer, "PUT", "/api/pools/mini", body=set_pool) == {
            **Pool(name="mini", storage="bucket").model_dump(mode="json")
        }
        job = Job(
            command=" && ".join(f'test -z "${{{name}+present}}"' for name in boot_credentials)
            + ' && test -f "$ETUDE_SOURCE_DIR/train.txt" '
            '&& echo kept > "$ETUDE_OUTPUT_DIR/r.txt" && echo bucket-console',
            max_hours=1,
            max_attempts=1,
            experiment="demo",
            repo="opaque repository",
            revision="ab123",
        )
        order = LaunchOrder(
            experiment="demo",
            pool="mini",
            runs=(RunRequest(job=job),),
            source_archive=b64encode(archive.getvalue()).decode(),
        )
        (admitted,) = LaunchAdmission.model_validate(
            control_request(signer, "POST", "/api/launch", body=order)
        ).runs
        run_provisioner(postgres, once=True)
        assert [k for k in objects.objects if "/sources/" in k] == [storage.source_key(digest)]

        def reply() -> MachineReply:
            beat = MachineHeartbeat(hardware=HARDWARE).model_dump_json().encode()
            return MachineReply.model_validate_json(
                put_heartbeat(pool.joined.signer, "mini-host", beat, seconds=5)
            )

        # The host gets work and its data-plane links in the same reply.
        (outbox,) = reply().sessions
        assert outbox.storage is not None and outbox.grants and not outbox.work
        assert digest in outbox.storage.fetch.sources
        assert not any(key.endswith(("bootstrap.json", "inbox.json")) for key in objects.objects)
        with pytest.raises(EtudeError) as busy:
            control_request(signer, "PUT", "/api/pools/mini", body={})
        assert (busy.value.status, busy.value.code) == (409, "pool_in_use")

        # Use the actual local outbox and subprocess, with the fixture bucket transport.
        def start_courier(host: join._Host, session: Path, packet: Packet) -> None:
            if not (session / "start-claim").exists():
                (session / "start-claim").touch()
                assert Outbox.model_validate_json((session / OUTBOX_PATH).read_bytes()) == outbox
                courier.run(session, objects, every=0.01)

        monkeypatch.setattr(join._Host, "_start_courier", start_courier)
        pool.joined.heartbeat()
        run, scheduler = admitted.address, pool.scheduler

        def step() -> None:
            run_provisioner(postgres, once=True)
            pool.joined.heartbeat()

        _until(step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "succeeded"
        assert [a.machine for a in scheduler.attempts(run)] == ["mini-host"]
        (attempt,) = scheduler.attempts(run)
        session = tmp_path / "machine" / "sessions" / attempt.session
        # Retrying the final dispatch, including after a join restart, cannot
        # recreate the plaintext courier outbox or erase the delivery receipt.
        assert not (session / OUTBOX_PATH).exists()
        restarted = join._Host(pool.joined.signer, "mini-host", tmp_path / "machine")
        restarted.apply(MachineReply(sessions=(outbox,)))
        assert not (session / OUTBOX_PATH).exists()
        assert read_progress(session / "attempts" / attempt.id, require_delivered=True).delivered
        (stream,) = (s for s in client.logs(run=run).streams if s.producer == "job")
        assert "bucket-console\n" in stream.text

        # Etude Server names where the files are; this computer's own keys read them.
        monkeypatch.setattr(client, "open_bucket", lambda *args, **kwargs: bucket)
        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        assert client.fetch(run, "r.txt", tmp_path / "fetched").read_text() == "kept\n"
        assert requests == [f"GET /api/outputs?run={quote(run, safe='')}"]


def test_control_api_quotes_launches_and_resumes_pool_runs(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        scheduler = pool.scheduler
        signer = ServerSigner.configured()
        assert signer is not None
        failing = Job(command="exit 3", max_hours=1, max_attempts=1, experiment="demo")
        order = QuoteRequest(experiment="demo", pool="mini", runs=(RunRequest(job=failing),))
        quote = ControlQuote.model_validate(
            control_request(signer, "POST", "/api/quote", body=order)
        )
        assert [m.machine for m in quote.machines] == ["mini-host"]
        assert quote.ask_usd == 0 and quote.offer_observed_at is None
        unbounded = RunRequest(job=Job(command="true", experiment="demo"))
        with pytest.raises(EtudeError, match="needs max_hours"):
            control_request(
                signer, "POST", "/api/quote", body=order.model_copy(update={"runs": (unbounded,)})
            )

        declared = ExperimentDeclaration(experiment="demo", declared_at=datetime.now(UTC))
        launch = LaunchOrder(**dict(order), declaration=declared.capture())
        (admitted,) = LaunchAdmission.model_validate(
            control_request(signer, "POST", "/api/launch", body=launch)
        ).runs
        assert (admitted.pool, admitted.rent, admitted.state) == ("mini", None, "queued")
        run = admitted.address
        _until(pool.step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "failed"
        stored = pool.db.execute("SELECT experiment,owner FROM experiments")
        assert stored.fetchall() == [("demo", "fixture")]

        fixed = Job(command="true", max_hours=1, max_attempts=2, experiment="demo")
        resume = RunRequest(job=fixed, id=run, resume=True)
        (again,) = LaunchAdmission.model_validate(
            control_request(
                signer, "POST", "/api/launch", body=order.model_copy(update={"runs": (resume,)})
            )
        ).runs
        assert again.uid == admitted.uid
        _until(pool.step, lambda: scheduler.read(run).done)
        assert scheduler.read(run).outcome == "succeeded"
        assert len(scheduler.attempts(run)) == 2


def test_join_token_binds_only_an_existing_pool(postgres: str) -> None:
    with pytest.raises(LauncherError, match="no pool named 'missing'"):
        create_join_token(postgres, owner="fixture", machine_name=None, pool="missing", hours=1)


def test_only_a_pinned_join_can_replace_a_machine_with_open_work(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        submit(pool.scheduler, Job(command="true", max_hours=1, experiment="demo"), "mini")
        pool.scheduler.tick()
        name = "mini-host"
        heartbeat = MachineHeartbeat(hardware=HARDWARE).model_dump_json().encode()
        prior = push._machine_grant(pool.joined.signer, name)
        status, original = _put(pool.url, name, prior, heartbeat, length=str(len(heartbeat)))
        assert status == 200 and len(MachineReply.model_validate_json(original).sessions) == 1
        original_digest = sha256(original.encode()).digest()

        request = MachineJoinRequest(name=name)
        unpinned = create_join_token(
            postgres, owner="fixture", machine_name=None, pool=None, hours=1
        )
        assert _join_request(pool.url, f"Bearer {unpinned}", request) == (
            409,
            "machine_name_in_use",
        )
        status, retained = _put(pool.url, name, prior, heartbeat, length=str(len(heartbeat)))
        assert status == 200 and sha256(retained.encode()).digest() == original_digest

        # A rejected collision does not consume an otherwise valid enrollment.
        another = MachineJoinRequest(name="unused-name")
        assert _join_request(pool.url, f"Bearer {unpinned}", another)[0] == 200
        pinned = create_join_token(
            postgres, owner="fixture", machine_name=name, pool="mini", hours=1
        )
        credentials = push.post_machine_join(pool.url, pinned, request, seconds=5)
        assert _put(pool.url, name, prior, heartbeat, length=str(len(heartbeat))) == (
            401,
            "server_key_revoked",
        )
        replacement = ServerSigner(pool.url, IssuerKey.parse(credentials.key))
        assert sha256(put_heartbeat(replacement, name, heartbeat, seconds=5)).digest() == (
            original_digest
        )


def test_active_joined_dispatch_survives_encryption_key_rotation(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        (run,) = submit(pool.scheduler, Job(command="true", max_hours=1, experiment="demo"), "mini")
        pool.scheduler.tick()
        (attempt,) = pool.scheduler.attempts(run)
        identity = pool.joined.signer.key
        old = os.environ["ETUDE_SERVER_ENCRYPTION_KEY"]
        new = generate_encryption_key()
        monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", f"{new},{old}")
        assert main(["server", "encryption-key", "rewrap"]) == 0

    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", new)
    with live_server(postgres) as origin:
        heartbeat = MachineHeartbeat(hardware=HARDWARE).model_dump_json().encode()
        reply = put_heartbeat(ServerSigner(origin, identity), "mini-host", heartbeat, seconds=5)
        (outbox,) = MachineReply.model_validate_json(reply).sessions
        assert outbox.packet.session == attempt.session
        assert tuple(outbox.grants) == (attempt.id,)


def test_thin_client_reads_each_answer_with_one_request(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        signer = ServerSigner.configured()
        assert signer is not None
        job = Job(command="echo hello", max_hours=1, experiment="demo", name="greet")
        order = LaunchOrder(experiment="demo", pool="mini", runs=(RunRequest(job=job),))
        (admitted,) = LaunchAdmission.model_validate(
            control_request(signer, "POST", "/api/launch", body=order)
        ).runs
        run = admitted.address
        # The run finishes before its session ends and the logs settle.
        _until(pool.step, lambda: client.logs(run=run).settled)

        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        assert [s.record.id for s in client.standing("demo", job="greet")] == [run]
        assert client.status(run).outcome == "succeeded"
        assert client.logs(run=run).settled
        assert all(event.run == run for event in client.usage(run=run).events)
        assert client.standing("other") == ()
        observed = client.observe_runs("demo", {run: {}})
        assert [s.record.id for s in observed.runs] == [run] and observed.consoles[run].settled
        overview = client.server().overview()
        assert [p.name for p in overview.pools] == ["mini"]
        assert [m.machine.name for m in overview.machines] == ["mini-host"]
        assert overview.default_target == Target()
        (held,) = client.server().machines(ended=True).machines
        assert held.machine.pool == "mini" and held.state == "available"
        assert requests == [
            "GET /api/runs?experiment=demo&job=greet&done=1",
            f"GET /api/runs?run={quote(run, safe='')}",
            f"GET /api/logs?run={quote(run, safe='')}",
            f"GET /api/usage?run={quote(run, safe='')}",
            "GET /api/runs?experiment=other&done=1",
            "POST /api/observation",
            "GET /api/status",
            "GET /api/machines?all=1",
        ]

        with pytest.raises(EtudeError) as absent:
            client.status("demo/missing@0")
        assert (absent.value.status, absent.value.code) == (404, "run_not_found")
        # A signed query is exact: another filter under the same grant is refused.
        token = signer.control_grant("GET", "/api/runs?experiment=demo")
        origin = urlsplit(pool.url)
        assert origin.hostname is not None
        with closing(HTTPConnection(origin.hostname, origin.port)) as http:
            http.request(
                "GET", "/api/runs?experiment=other", headers={"Authorization": f"Bearer {token}"}
            )
            assert http.getresponse().status == 403

        server = client.server()
        server.set_default(Target(pool="mini"))
        assert pool.scheduler.target(None, None) == Target(pool="mini")
        control_request(signer, "PUT", "/api/limits/demo", body={"max_usd": "2"})
        server.unset_limit("demo")
        with pytest.raises(EtudeError) as missing:
            server.unset_limit("demo")
        assert (missing.value.status, missing.value.code) == (404, "limit_not_found")


def test_thin_client_launches_cancels_waits_and_reads_limits(
    postgres: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        signer = ServerSigner.configured()
        assert signer is not None
        control_request(signer, "PUT", "/api/limits/demo", body={"max_usd": "2"})
        greet = Job(command="echo hello", max_hours=1, experiment="demo", name="greet")
        idle = Job(command="sleep 60", max_hours=1, experiment="demo", name="idle")

        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route.partition('?')[0]}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        priced = client.server().quote([RunRequest(job=greet)], "mini")
        assert priced.experiment == "demo" and priced.offer_observed_at is None
        (placed,) = client.quote([RunRequest(job=greet)], "mini").machines
        assert placed.machine == "mini-host"
        (run,) = client.launch(greet, "mini")
        (waiting,) = client.launch(idle, "mini")
        assert client.cancel(waiting).outcome == "cancelled"
        (limit,) = client.limits()
        assert limit.experiment == "demo" and limit.max_usd == 2
        assert client.limit("other") is None
        cancelled = quote(waiting, safe="")
        assert requests == [
            "POST /api/quote",
            "POST /api/quote",
            "POST /api/launch",
            "POST /api/launch",
            f"POST /api/runs/{cancelled}/cancel",
            "GET /api/limits",
            "GET /api/limits",
        ]

        _until(
            pool.step,
            lambda: (
                pool.scheduler.read(run).done and not pool.scheduler._store.unsettled_sessions()
            ),
        )
        requests.clear()
        assert [status.outcome for status in client.wait(run, waiting, timeout=0)] == [
            "succeeded",
            "cancelled",
        ]
        assert client.wait(timeout=0) == [] and requests == ["GET /api/runs", "GET /api/runs"]
        with pytest.raises(TimeoutError, match="runs still running"):
            (later,) = client.launch(greet.model_copy(update={"name": "again"}), "mini")
            client.wait(later, timeout=0)
        with pytest.raises(LauncherError, match="one experiment"):
            client.launch([greet, greet.model_copy(update={"experiment": "other"})], "mini")


def test_thin_cli_configures_and_lists_through_etude_server(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        storage = ["--bucket", "b", "--prefix", "p", "--provider", "r2"]
        assert main(["storage", "add", "records", *storage]) == 0
        assert main(["provider", "set", "rp", "--kind", "runpod", "--storage", "records"]) == 0
        usable = ["--usable-vram-gb", "40", "--usable-ram-gb", "60", "--usable-vcpus", "12"]
        assert (
            main(
                [
                    "ondemand",
                    "add",
                    "l40s",
                    "--provider",
                    "rp",
                    "--gpu",
                    "NVIDIA L40S",
                    *usable,
                    "--max",
                    "2",
                    "--max-usd-per-hour",
                    "1.20",
                ]
            )
            == 0
        )
        assert main(["ondemand", "max", "l40s", "3"]) == 0
        assert main(["pool", "add", "mini", *usable]) == 0
        assert main(["pool", "startup", "mini", "--seconds", "30"]) == 0
        assert main(["pool", "off", "mini"]) == 0
        assert main(["default", "--pool", "mini"]) == 0
        assert main(["limit", "set", "demo", "--max-usd", "2"]) == 0
        assert main(["limits"]) == 0
        assert main(["machines"]) == 0
        out = capsys.readouterr().out
        assert "records  r2://b/p  -" in out
        dimensions = "usable 40 GiB VRAM, 60 GiB RAM, 12 vCPUs"
        assert (
            f"l40s  NVIDIA L40S on rp; up to 3 at once under $1.20/hour; "
            f"{dimensions}; records in records\n"
        ) in out
        assert f"mini  mini-host; {dimensions}; files stay on each machine (off)\n" in out
        assert "default: pool mini, rent none\n" in out
        assert "demo  limited to $2.00" in out
        assert "demo  $0.00 of $2.00 committed\nread at " in out
        assert (
            "mini-host  mini  unavailable, owned, $0.00 committed, never expires\nread at " in out
        )

        (stored,) = pool.scheduler.pools()
        capacity = Capacity(vram_gb=40, ram_gb=60, vcpus=12)
        assert (stored.off, stored.startup_seconds, stored.capacity) == (True, 30, capacity)
        (demand,) = pool.scheduler.ondemands()
        assert (demand.max_machines, demand.capacity) == (3, capacity)
        status = "GET /api/status"
        assert requests == [
            "PUT /api/storages/records",
            status,
            "PUT /api/providers/rp",
            status,
            "PUT /api/ondemands/l40s",
            status,
            status,
            "PUT /api/ondemands/l40s",
            status,
            "PUT /api/pools/mini",
            status,
            status,
            "PUT /api/pools/mini",
            status,
            status,
            "PUT /api/pools/mini",
            status,
            "PUT /api/default",
            status,
            "PUT /api/limits/demo",
            "GET /api/limits?experiment=demo",
            "GET /api/limits",
            "GET /api/machines",
        ]


def test_thin_cli_reads_and_asks_about_runs_through_etude_server(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        greet = Job(command="echo hello", max_hours=1, experiment="demo", name="greet")
        (run,) = client.launch(greet, "mini")
        _until(pool.step, lambda: client.logs(run=run).settled)
        (waiting,) = client.launch(greet.model_copy(update={"name": "idle"}), "mini")
        pool.scheduler.add_storage(
            Storage(name="bucket", provider="s3", bucket="b", prefix="p", region="us-west-2")
        )
        pool.scheduler.set_provider(
            Provider(name="fake", kind="runpod", registry="", storage="bucket")
        )
        pool.scheduler.add_ondemand(OnDemand(name="l4", template=L4, max_machines=2))
        (demand,) = pool.scheduler.ondemands()
        offer = Offer(available=True, hardware=None, usd_per_hour=Decimal("0.5"))
        store = PostgresLauncherStore(pool.db, owner="fixture")
        assert store.record_ondemand_offer(demand, offer, datetime.now(UTC))
        store.set_pool(Pool(name="mini", storage="bucket"))
        capsys.readouterr()

        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        assert main(["status"]) == 0
        assert main(["status", run]) == 0
        assert main(["runs", "--experiment", "demo"]) == 0
        assert main(["logs", "--run", run, "--job-only"]) == 0
        assert main(["availability", "l4"]) == 0
        assert main(["cancel", waiting]) == 0
        assert main(["wait", "--experiment", "demo"]) == 0
        assert main(["fetch", run, "anything"]) == 1
        out, err = capsys.readouterr()
        assert "without bucket storage; its files stay on that machine" in err
        lines = out.splitlines()
        assert lines[0].startswith(f"{waiting}  idle@0  queued")
        assert f"{run}  greet@0  done: succeeded" in lines[2]
        assert (
            "l4  a machine at $0.5/hour (no ceiling)  available  0 of 2 in use  rentable now" in out
        )
        assert f"{waiting}  idle@0  done: cancelled" in out
        assert sum(line.startswith("read at ") for line in lines) == 5

        named = quote(run, safe="")
        assert requests == [
            "GET /api/runs",
            f"GET /api/runs?run={named}",
            "GET /api/runs?experiment=demo&done=1",
            f"GET /api/logs?run={named}",
            "GET /api/status",
            f"POST /api/runs/{quote(waiting, safe='')}/cancel",
            f"GET /api/runs?run={quote(waiting, safe='')}",
            "GET /api/runs?experiment=demo&done=1",
            f"GET /api/runs?run={named}&run={quote(waiting, safe='')}&finishing=1",
            f"GET /api/runs?run={named}&run={quote(waiting, safe='')}",
            f"GET /api/outputs?run={named}",
        ]


def test_filtered_logs_read_finished_joined_runs_and_share_launch_evidence(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        job = Job(command="echo selected", max_hours=1, experiment="study", name="base")
        selected = client.launch(job.runs(0, 1), "mini")
        other = Job(command="echo unrelated", max_hours=1, experiment="study", name="other")
        (unselected,) = client.launch(other, "mini")
        _until(
            pool.step, lambda: all(client.logs(run=run).settled for run in (*selected, unselected))
        )
        capsys.readouterr()

        assert main(["logs", "--experiment", "study", "--job", "base"]) == 0
        out = capsys.readouterr().out
        assert out.count("\nselected\n") == 2 and "\nunrelated\n" not in out
        assert out.count("\n[snapshot ") == 1 and "; observed=" in out
        assert sum(line.startswith("launch ") for line in out.splitlines()) == 1
        follow = ["logs", "--experiment", "study", "--job", "base", "--job-only", "--follow"]
        assert main([*follow, "--timeout", "5"]) == 0
        out = capsys.readouterr().out
        assert out.count("\nselected\n") == 2 and "\nunrelated\n" not in out
        assert out.splitlines()[-1].startswith("read at ")
        assert "log time limit reached" not in out


def test_thin_rent_is_an_ask_the_provisioner_settles_once(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        pool.scheduler.add_storage(
            Storage(name="bucket", provider="s3", bucket="b", prefix="p", region="us-west-2")
        )
        pool.scheduler.set_provider(
            Provider(name="fake", kind="runpod", registry="", storage="bucket")
        )
        pool.scheduler.add_ondemand(OnDemand(name="l4", template=L4, max_machines=1))
        store = PostgresLauncherStore(pool.db, owner="fixture")

        def provisioner_pass() -> None:
            rent_requested(store, pool.scheduler, lambda: datetime.now(UTC))

        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        capsys.readouterr()
        # Web holds no provider key: the ask returns before anything is rented.
        assert main(["rent", "l4", "--hours", "2"]) == 0
        assert main(["ondemands"]) == 0
        out = capsys.readouterr().out
        assert out.startswith("asked to rent from l4 for 2 hours: ")
        assert "rent 2 hours asked" in out
        assert pool.rentals.creates == 0

        provisioner_pass()
        assert pool.rentals.creates == 1
        (machine,) = [
            m.machine.name for m in pool.scheduler.machine_statuses() if m.machine.ondemand == "l4"
        ]
        assert main(["rent", "l4", "--hours", "1"]) == 0
        provisioner_pass()
        assert main(["ondemands"]) == 0
        out = capsys.readouterr().out
        assert f"rented: {machine}; rent 1 hours refused: " in out
        assert "at its machine limit" in out and "rent 2 hours" not in out
        assert pool.rentals.creates == 1

        # A provisioner that stopped mid-rental may have rented: its request is never retried.
        assert main(["rent", "l4", "--hours", "3"]) == 0
        assert store.take_rental_request(datetime.now(UTC)) is not None
        store.abandon_rental_requests(datetime.now(UTC))
        provisioner_pass()
        assert pool.rentals.creates == 1
        assert main(["rent", "missing", "--hours", "1"]) == 1
        assert "ondemand_not_found" in capsys.readouterr().err

        rent = "POST /api/ondemands/l4/rent"
        assert requests == [
            rent,
            "GET /api/status",
            rent,
            "GET /api/status",
            rent,
            "POST /api/ondemands/missing/rent",
        ]


def test_thin_continue_reads_its_parent_and_queues_its_child_through_etude_server(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        steps = Until.parse("steps=3")
        job = Job(command="true", max_hours=1, experiment="demo", name="grow", until=steps)
        (parent,) = client.launch(job, "mini")
        _until(pool.step, lambda: pool.scheduler.read(parent).done)
        # What the parent recorded, as tracking keeps it in a runs directory.
        weights = tmp_path / "weights.pt"
        weights.write_bytes(b"weights")
        tracked = open_run(
            experiment="demo",
            clocks=[RecordClock(name="steps", kind="step", meaning="steps")],
            run=parent.rsplit("/", 1)[-1],
            uid=pool.scheduler._store.run(parent).uid,
            directory=tmp_path / "records",
        )
        tracked.checkpoint(weights, steps=3)
        tracked.finish()
        capsys.readouterr()

        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        source = str(tmp_path / "records")
        argv = ["continue", "--run", parent, "--until", "steps=7", "--source", source]
        assert main(argv) == 0
        child = capsys.readouterr().out.split()[0]
        record = pool.scheduler._store.run(child)
        assert str(record.launch.spec.until) == "steps=7" and record.launch.pool == "mini"
        named = quote(parent, safe="")
        assert requests == [
            f"GET /api/runs?run={named}",
            "POST /api/launch",
            f"GET /api/runs?run={quote(child, safe='')}",
        ]


def test_thin_gpu_launches_through_a_stored_ondemand_from_one_status_read(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _joined_pool(postgres, tmp_path, monkeypatch) as pool:
        pool.scheduler.add_storage(
            Storage(name="bucket", provider="s3", bucket="b", prefix="p", region="us-west-2")
        )
        pool.scheduler.set_provider(
            Provider(name="fake", kind="runpod", registry="", storage="bucket")
        )
        pool.scheduler.add_ondemand(OnDemand(name="l4", template=L4, max_machines=1))
        (demand,) = pool.scheduler.ondemands()
        offer = Offer(available=True, hardware=None, usd_per_hour=Decimal("0.5"))
        store = PostgresLauncherStore(pool.db, owner="fixture")
        assert store.record_ondemand_offer(demand, offer, datetime.now(UTC))
        set_ceiling(pool.scheduler, "demo", Decimal("5"))
        job = Job(command="true", max_hours=1, max_usd=Decimal(1), experiment="demo", name="g")
        runs = [RunRequest(job=job, seed=0)]

        requests: list[str] = []
        exchange = push._response

        def counted(
            method: ControlMethod, origin: str, token: str, route: str, *rest: Any
        ) -> AbstractContextManager[HTTPResponse]:
            requests.append(f"{method} {route}")
            return exchange(method, origin, token, route, *rest)

        monkeypatch.setattr(push, "_response", counted)
        capsys.readouterr()
        rental = AutomaticRental("l4", provider=None, spot=False, source=None)
        assert rental.preview(runs).max_usd is not None
        (run,) = rental.submit(runs)
        assert "runpod  NVIDIA L4  $0.5/hour  rentable now" in capsys.readouterr().out
        # The launch names the stored on-demand; the provisioner rents, never this computer.
        assert pool.scheduler._store.run(run).launch.rent == "l4"
        assert pool.rentals.creates == 0

        # Nothing stored rents an H100: the one read is all it asks, and it says what to add.
        with pytest.raises(LauncherError) as refused:
            AutomaticRental("H100", provider=None, spot=True, source=None).preview(runs)
        assert refused.value.fix == (
            "etude ondemand add runpod-h100-spot --provider fake "
            "--gpu 'NVIDIA H100 80GB HBM3' --spot --storage bucket"
        )
        assert requests == [
            "GET /api/status",
            "POST /api/quote",
            "POST /api/launch",
            "GET /api/status",
        ]
