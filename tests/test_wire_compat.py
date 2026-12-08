"""Exercise old reads and writes over HTTP against a newer Etude Server."""

import json
import time
from base64 import b64encode
from collections.abc import Mapping
from contextlib import closing
from datetime import UTC, datetime, timedelta
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import urlsplit

import psycopg
import pytest
from pydantic import BaseModel

from etude import push
from etude.cli import main
from etude.errors import EtudeError, LauncherError
from etude.experiment_declaration import ExperimentDeclaration
from etude.join import _Host
from etude.launch.client import ServerClient
from etude.launch.records import LogSnapshot, Pool, RunFiles, RunObservation, RunStandings
from etude.launch.schemas import (
    ControlQuote,
    ControlStatus,
    LaunchAdmission,
    Limits,
    MachineHeartbeat,
    MachineReply,
    MachineStatuses,
    RentalRequest,
    ReportCatalog,
    TerminationRequest,
)
from etude.launch.source import source_archive
from etude.launch.usage import Usage
from etude.publisher import AttemptPublisher, AttemptState
from etude.push import (
    CLIENT_VERSION_HEADER,
    MACHINE_JOIN_ROUTE,
    AttemptContext,
    AttemptObservation,
    ControlMethod,
    EvidenceRefused,
    IssuerKey,
    MachineCredential,
    MachineJoinRequest,
    ServerSigner,
    control_request,
    get_machine_source,
    post_experiment,
    post_file,
    post_machine_join,
    post_observation,
    sdk_version,
)
from etude.records import RunProgress, RunRecord
from etude.report import Report
from etude.server import http as server_http
from etude.server.keys import create_join_token, revoke_key
from etude.spec import Job, RunRequest
from tests.launch.test_source import git
from tests.launch.test_source import repository as repository
from tests.served import HARDWARE, KEY, live_server, pool_scheduler
from tests.test_server import postgres as postgres
from tests.test_server import postgres_database as postgres_database


def _add_fields(value: object, wire: object) -> None:
    # Extend records, including those inside mappings, without inventing mapping keys.
    if isinstance(value, BaseModel) and isinstance(wire, dict):
        for field in type(value).model_fields.keys() & wire.keys():
            _add_fields(getattr(value, field), wire[field])
        wire["field_from_newer_server"] = True
    elif isinstance(value, Mapping) and isinstance(wire, dict):
        for key in value.keys() & wire.keys():
            _add_fields(value[key], wire[key])
    elif isinstance(value, (list, tuple)) and isinstance(wire, list):
        for item, data in zip(value, wire, strict=True):
            _add_fields(item, data)


def _http(
    origin: str,
    method: ControlMethod,
    route: str,
    *,
    token: str | None = None,
    body: bytes = b"",
    version: str | None = None,
    pending_body: bool = False,
) -> tuple[int, str]:
    url = urlsplit(origin)
    assert url.hostname is not None
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if version is not None:
        headers[CLIENT_VERSION_HEADER] = version
    if pending_body:
        # A refused caller never has to finish uploading the promised body.
        headers["Content-Length"] = str(len(body) + 1)
    with closing(HTTPConnection(url.hostname, url.port, timeout=3)) as connection:
        connection.request(method, route, body, headers)
        with connection.getresponse() as response:
            return response.status, response.read().decode()


def _join_token(postgres: str, *, pool: str | None = None) -> str:
    return create_join_token(postgres, owner="fixture", machine_name=None, pool=pool, hours=1)


def test_client_version_floor_accepts_the_bundled_sdk() -> None:
    minimum = server_http.MIN_CLIENT_VERSION
    if minimum is not None:
        floor = server_http._release(minimum)
        bundled = server_http._release(sdk_version())
        assert floor is not None and bundled is not None
        assert floor <= bundled, "rentals install the server's bundled etude-sdk"


@pytest.mark.parametrize(
    ("status", "refusal"), [(404, b""), (405, b""), (404, b'{"code":"storage_not_found"}')]
)
def test_launch_falls_back_only_when_the_upload_route_is_unsupported(
    repository: tuple[Path, Path], status: int, refusal: bytes
) -> None:
    repo, _ = repository
    commit = git(repo, "rev-parse", "HEAD")
    archive = source_archive(str(repo), commit)

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            data = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/api/source-uploads":
                self.send_response(status)
                body = refusal
            elif self.path == "/api/launch":
                order = json.loads(data)
                # The released server rejects even null fields it doesn't recognize.
                if (
                    order.keys()
                    != {
                        "experiment",
                        "pool",
                        "rent",
                        "runs",
                        "source_archive",
                        "declaration",
                        "require_ceiling",
                    }
                    or order["source_archive"] != b64encode(archive).decode()
                ):
                    return self.send_error(422, "invalid_request")
                self.send_response(200)
                body = (
                    b'{"id":"request","runs":[{"uid":"run","address":"demo/base@0",'
                    b'"experiment":"demo","rent":null,"state":"queued"}]}'
                )
            else:
                return self.send_error(404)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            origin = f"http://127.0.0.1:{server.server_port}"
            client = ServerClient(ServerSigner(origin, IssuerKey.generate()))
            job = Job(command="true", experiment="demo", repo=str(repo), revision=commit)
            if refusal:
                with pytest.raises(EtudeError, match="storage_not_found"):
                    client.launch(job, pool="local")
            else:
                assert client.launch(job, pool="local") == ("demo/base@0",)
        finally:
            server.shutdown()
            thread.join()


def test_newer_replies_keep_every_client_read_working(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Every successful signed call also proves it sent the version header.
    monkeypatch.setattr(server_http, "MIN_CLIENT_VERSION", sdk_version())

    def newer_reply(reply: BaseModel) -> str:
        wire = reply.model_dump(mode="json")
        _add_fields(reply, wire)
        return json.dumps(wire)

    for reply_type in (
        MachineCredential,
        MachineReply,
        ControlQuote,
        LaunchAdmission,
        RunStandings,
        RunObservation,
        ControlStatus,
        MachineStatuses,
        LogSnapshot,
        Usage,
        RunFiles,
        Limits,
        RentalRequest,
        ReportCatalog,
        TerminationRequest,
    ):
        monkeypatch.setattr(reply_type, "model_dump_json", newer_reply)

    with live_server(postgres) as origin, psycopg.connect(postgres, autocommit=True) as db:
        signer = ServerSigner(origin, KEY)
        client = ServerClient(signer)
        scheduler = pool_scheduler(db, origin)
        scheduler.add_pool(Pool(name="mini"))
        member = post_machine_join(
            origin, _join_token(postgres, pool="mini"), MachineJoinRequest(name="mini"), seconds=5
        )
        host = _Host(ServerSigner(origin, IssuerKey.parse(member.key)), member.name, tmp_path)
        beat = MachineHeartbeat(hardware=HARDWARE)
        assert host.heartbeat(beat).sessions == ()

        job = Job(command="true", experiment="demo", name="train", max_hours=1)
        assert client.quote([RunRequest(job=job)], "mini").machines[0].machine == "mini"
        (run,) = client.launch(job, "mini")
        scheduler.tick()  # Admit work, but do not apply the outbox or start a child.
        (outbox,) = host.heartbeat(beat).sessions
        (work,) = outbox.packet.work
        assert work.run == run and set(outbox.grants) == {work.attempt}

        (standing,) = client.runs(runs=(run,)).runs
        assert standing.record.id == run and standing.record.launch.spec.command == "true"
        observed = client.observe_runs("demo", {run: {}})
        assert tuple(observed.consoles) == (run,) and observed.runs[0].record.id == run
        assert client.overview().pools == (Pool(name="mini"),)
        assert client.machines().machines[0].machine.name == "mini"
        assert not client.logs(run=run).settled
        assert client.usage(run=run).events == ()
        with pytest.raises(LauncherError, match="without bucket storage"):
            client.fetch(run, "run.json", tmp_path / "run.json")

        declaration = ExperimentDeclaration(
            experiment="demo", declared_at=datetime.now(UTC), report=Report(title="Demo report")
        )
        post_experiment(signer, declaration.capture(), seconds=5)
        (report,) = client.reports(experiment="demo").reports
        assert report.title == "Demo report"
        control_request(signer, "PUT", "/api/limits/demo", body={"max_usd": "2"})
        control_request(
            signer,
            "PUT",
            "/api/storages/bucket",
            body={"provider": "s3", "bucket": "b", "prefix": "runs", "region": "us-east-1"},
        )
        control_request(
            signer, "PUT", "/api/providers/cloud", body={"kind": "runpod", "storage": "bucket"}
        )
        control_request(
            signer,
            "PUT",
            "/api/ondemands/gpu",
            body={"template": {"provider": "cloud", "gpu": "L4"}},
        )
        assert client.limits("demo").limits[0].max_usd == 2
        assert client.rent("gpu", 1).ondemand == "gpu"
        db.execute("INSERT INTO machines(name,kind) VALUES ('rental','rented')")
        db.execute(
            """INSERT INTO rentals(machine,usd_per_hour,cap_usd,deadline,kept,billed_usd,unit,usd_per_unit)
               VALUES ('rental',1,1,%s,false,0,'usd',1)""",
            (datetime.now(UTC) + timedelta(hours=1),),
        )
        assert client.terminate("rental").cancel_requested_runs == ()
        assert client.cancel(run).run == run

    with live_server(postgres, public=True) as origin:
        assert main(["reports", "--server", origin, "--experiment", "demo"]) == 0
        assert "Demo report" in capsys.readouterr().out


def test_control_writes_refuse_unknown_fields_and_guide_an_old_client(
    postgres: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = {"command": "true", "experiment": "demo", "max_hours": 1, "unknown": True}
    order: dict[str, object] = {"experiment": "demo", "runs": [{"job": job}]}
    with live_server(postgres) as origin:
        signer = ServerSigner(origin, KEY)
        requests: list[tuple[ControlMethod, str, dict[str, object]]] = [
            ("POST", "/api/observation", {"experiment": "demo", "unknown": True}),
            ("PUT", "/api/default", {"unknown": True}),
            ("POST", "/api/ondemands/gpu/rent", {"hours": 1, "unknown": True}),
            ("POST", "/api/quote", order),
            ("POST", "/api/launch", order),
            (
                "PUT",
                "/api/storages/bucket",
                {
                    "provider": "s3",
                    "bucket": "b",
                    "prefix": "runs",
                    "region": "us-east-1",
                    "unknown": True,
                },
            ),
            (
                "PUT",
                "/api/providers/cloud",
                {"kind": "runpod", "storage": "bucket", "unknown": True},
            ),
            (
                "PUT",
                "/api/ondemands/gpu",
                {"template": {"provider": "cloud", "gpu": "L4", "unknown": True}},
            ),
            ("PUT", "/api/pools/mini", {"unknown": True}),
            ("PUT", "/api/limits/demo", {"max_usd": 2, "unknown": True}),
        ]
        for method, route, body in requests:
            with pytest.raises(
                EtudeError, match=r"invalid_request: .*unknown: Extra inputs"
            ) as refused:
                control_request(signer, method, route, body=body)
            assert refused.value.status == 422
            assert "upgrade etude-sdk" not in str(refused.value)

        path = "/api/pools/mini"
        data = b'{"slots":2}'
        token = signer.control_grant("PUT", path, data)
        message = "Pool.slots: Extra inputs are not permitted"
        monkeypatch.setattr(server_http, "sdk_version", lambda: "0.6.0")
        status, response = _http(origin, "PUT", path, token=token, body=data)
        assert status == 422
        assert json.loads(response) == {"code": "invalid_request", "message": message}

        monkeypatch.setattr(server_http, "sdk_version", lambda: "0.7.0")
        status, response = _http(origin, "PUT", path, token=token, body=data, version="do-not-echo")
        assert status == 422
        assert json.loads(response) == {"code": "invalid_request", "message": message}
        for sent, label in ((None, "before 0.7"), ("0.6.0", "0.6.0")):
            status, response = _http(origin, "PUT", path, token=token, body=data, version=sent)
            assert status == 422
            assert json.loads(response) == {
                "code": "invalid_request",
                "message": f"{message}; "
                f"this client (etude-sdk {label}) is older than the server (0.7.0); upgrade etude-sdk",
            }
        status, _ = _http(
            origin, "GET", "/api/status", token=signer.control_grant("GET", "/api/status")
        )
        assert status == 200
        assert ServerClient(signer).overview().pools == ()


def test_floor_refuses_old_client_before_body_or_exchange(
    postgres: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(server_http, "MIN_CLIENT_VERSION", "0.10.0")
    monkeypatch.setattr(push, "sdk_version", lambda: "0.9.12")
    with live_server(postgres) as origin:
        signer = ServerSigner(origin, KEY)
        assert _http(origin, "GET", "/healthz") == (200, "ok")
        assert _http(origin, "GET", "/api/status")[0] == 401
        with pytest.raises(
            EtudeError,
            match=r"client_upgrade_required: .*etude-sdk>=0\.10\.0; this client sent 0\.9\.12",
        ) as refused:
            ServerClient(signer).overview()
        assert refused.value.status == 426

        path = "/api/default"
        signed = signer.control_grant("PUT", path)
        status, response = _http(
            origin, "PUT", path, token=signed, version="do-not-echo", pending_body=True
        )
        assert status == 426
        assert json.loads(response)["message"].endswith("this client sent no version")
        status, response = _http(
            origin, "GET", "/api/status", token=signer.control_grant("GET", "/api/status")
        )
        assert status == 426 and json.loads(response)["code"] == "client_upgrade_required"

        request = MachineJoinRequest(name="mini")
        token = _join_token(postgres)
        assert _http(
            origin, "POST", MACHINE_JOIN_ROUTE, token="etudejoin_" + "A" * 64, pending_body=True
        ) == (401, "invalid_join_token")
        assert _http(origin, "POST", MACHINE_JOIN_ROUTE, token=token, pending_body=True) == (
            426,
            "client_upgrade_required",
        )
        with pytest.raises(EtudeError, match="client_upgrade_required") as join_refused:
            post_machine_join(origin, token, request, seconds=5)
        assert join_refused.value.fix == "upgrade etude-sdk on this machine"
        with monkeypatch.context() as current:
            current.setattr(push, "sdk_version", lambda: "0.10.0rc1")
            member = post_machine_join(origin, token, request, seconds=5)
            assert member.name == "mini"
            assert ServerClient(signer).overview().pools == ()

        machine_signer = ServerSigner(origin, IssuerKey.parse(member.key))
        host = _Host(machine_signer, member.name, tmp_path)
        for exchange in (
            lambda: host.heartbeat(MachineHeartbeat(hardware=HARDWARE)),
            lambda: get_machine_source(machine_signer, member.name, "0" * 64, seconds=5),
        ):
            with pytest.raises(EtudeError, match="client_upgrade_required") as machine_refused:
                exchange()
            assert machine_refused.value.status == 426
            assert machine_refused.value.fix == "upgrade etude-sdk on this machine"

        now = datetime.now(UTC)
        context = AttemptContext(
            machine="mini", hardware=None, max_attempts=None, until=None, source=None, config=None
        )
        run = RunRecord(uid="runuid1234567890abcdef", id="demo", experiment="demo", kind="training")
        target = signer.issue(
            run=run.id,
            run_uid=str(run.uid),
            attempt="trial",
            expires=int(time.time()) + 60,
            context=context,
        )
        observation = AttemptObservation(
            producer_seq=1,
            phase="running",
            started_at=now,
            finished_at=None,
            outcome=None,
            cause=None,
            exit_code=None,
            clocks={},
            tally=None,
            context=context,
            console=None,
        )
        with pytest.raises(EvidenceRefused, match="HTTP 426, client_upgrade_required"):
            post_file(target, "run.json", run.model_dump_json().encode(), now)
        with pytest.raises(EvidenceRefused, match="HTTP 426, client_upgrade_required"):
            post_observation(target, observation)
        states = iter([AttemptState(started_at=now, progress=RunProgress())])
        AttemptPublisher(tmp_path, lambda: target, lambda: next(states)).run()
        assert capsys.readouterr().err.count("client_upgrade_required") == 1
        with monkeypatch.context() as current:
            current.setattr(push, "sdk_version", lambda: "0.10.0")
            post_file(target, "run.json", run.model_dump_json().encode(), now)
            post_observation(target, observation)

        revoke_key(postgres, KEY.kid)
        revoked = signer.control_grant("PUT", path)
        status, _ = _http(origin, "PUT", path, token=revoked, pending_body=True)
        assert status == 401

    with live_server(postgres, public=True) as origin:
        assert _http(origin, "GET", "/api/public/v1/experiments")[0] == 200
