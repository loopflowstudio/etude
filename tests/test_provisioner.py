"""Exercise the headless process against the control-plane API and bounded cloud fixtures."""

import os
import signal
import subprocess
import sys
import tarfile
import threading
from base64 import b64encode
from collections.abc import Callable
from contextlib import ExitStack, suppress
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from shlex import join as shell_join
from shlex import quote as shell_quote
from typing import Literal
from urllib.parse import quote as quote_path
from urllib.parse import urlsplit

import psycopg
import pytest

from etude.aws import Keys
from etude.cli import main
from etude.errors import EtudeError, LauncherError
from etude.launch import client
from etude.launch.commands import ProviderKind
from etude.launch.executor import Executor, ProviderService
from etude.launch.logging import CLOSED
from etude.launch.provisioner.machines import Bill, Safeguards
from etude.launch.provisioner.providers.colab.machines import ColabKernels
from etude.launch.provisioner.providers.runpod.api import RunPodAPI
from etude.launch.records import (
    GPU,
    Capacity,
    Diagnostic,
    Machine,
    MachineTemplate,
    Offer,
    OnDemand,
    Provider,
    Session,
    Storage,
)
from etude.launch.schemas import (
    AttemptRecord,
    ControlQuote,
    ControlStatus,
    Finished,
    LaunchAdmission,
    LaunchOrder,
    Packet,
    SessionReport,
)
from etude.launch.storage.bucket import BucketStorage
from etude.launch.store import LauncherStore
from etude.launch.usage import Transfer
from etude.launch.worker.attempts import _lay_out
from etude.push import AttemptGrant, IssuerKey, ServerGrantTarget, ServerSigner, control_request
from etude.s3 import Bucket, Grant, PostForm
from etude.server import provisioner
from etude.server.control import PostgresLauncherStore
from etude.server.keys import (
    EncryptionKeyring,
    configured_encryption_keyring,
    create_key,
    revoke_key,
)
from etude.server.pages import Pages
from etude.server.provisioner import rental_services, run_provisioner
from etude.server.secrets import read_secret
from etude.server.store import Snapshot
from etude.spec import Job, Resources, RunRequest
from etude.transport import HTTPReply
from tests.launch.fake import L4, Clock, FakeService, open_store
from tests.launch.test_runpod_machines import RunPod
from tests.launch.test_runpod_machines import Storage as BucketFixture
from tests.run.storage import MemoryBucket
from tests.served import live_server
from tests.test_control_plane import _browser_ask
from tests.test_server import _dump_postgres, _get, _wait_for
from tests.test_server import postgres_database as postgres_database


def test_provisioner_prune_flag_is_in_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["server", "provisioner", "--help"]) == 0
    help_text = capsys.readouterr().out
    assert "--transfer-retention-hours" in help_text and "720" in help_text


@pytest.mark.parametrize("hours", ["-1", "nan", "inf"])
def test_provisioner_prune_rejects_invalid_retention(
    hours: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["server", "provisioner", "--transfer-retention-hours", hours, "--once"]) == 1
    assert "--transfer-retention-hours" in capsys.readouterr().err


def test_provisioner_prunes_in_batches_then_backs_off_each_table(
    postgres_database: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    clock.now = datetime.now(UTC)
    older = clock() - timedelta(hours=3)
    with (
        psycopg.connect(postgres_database, autocommit=True) as db,
        (tmp_path / "sql.log").open("rb") as log,
    ):
        store = PostgresLauncherStore(db)
        db.execute("""INSERT INTO source_archives(sha256,body)
                      SELECT lpad(i::text,64,'0'),'fixture'::bytea FROM generate_series(1,65) i""")
        event = Transfer(
            id="recent",
            observed_at=clock() - timedelta(hours=1),
            backend="s3",
            key="result",
            operation="PUT",
            purpose="result",
            completed=True,
        )
        expired = [
            event.model_copy(update={"id": str(i), "observed_at": older}) for i in range(2001)
        ]
        store.retain_transfers([event, *expired])
        assert main(["server", "provisioner", "--once", "--transfer-retention-hours", "2"]) == 0
        assert db.execute("SELECT count(*) FROM source_archives").fetchone() == (1,)
        assert db.execute("SELECT count(*) FROM transfers").fetchone() == (1002,)

        log.seek(0, 2)
        counts: list[tuple[int, int]] = []

        def next_pass(seconds: float) -> None:
            sql = log.read()
            counts.append(
                (sql.count(b"FROM source_archives a"), sql.count(b"DELETE FROM transfers WHERE"))
            )
            assert db.execute("SELECT count(*) FROM source_archives").fetchone() == (0,)
            assert db.execute("SELECT count(*) FROM transfers").fetchone() == (
                2 if len(counts) == 1 else 1,
            )
            if len(counts) == 5:
                raise KeyboardInterrupt
            clock.advance((10, 289, 1, 10)[len(counts) - 1])

        monkeypatch.setattr(provisioner, "sleep", next_pass)
        with pytest.raises(KeyboardInterrupt):
            run_provisioner(postgres_database, transfer_retention_hours=2, clock=clock)
        assert counts == [(2, 1), (0, 1), (0, 0), (1, 0), (0, 1)]
        assert store.usage().events == (event,)


def test_queued_run_explains_a_missing_secret_and_quotes_only_read_cached_offers(
    postgres_database: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    clock.now = datetime.now(UTC)
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    secret = tmp_path / "provider-key"
    monkeypatch.setenv("RUNPOD_API_KEY_FILE", str(secret))
    cloud = FakeService(clock)
    signed_url = "https://provider.invalid/quote?token=fixture-token"

    def reach(held: Machine | OnDemand) -> FakeService:
        try:
            read_secret("RUNPOD_API_KEY")
        except LauncherError as error:
            raise LauncherError(f"{error}. Provider request {signed_url}") from None
        return cloud

    monkeypatch.setattr(provisioner, "rental_services", lambda *a, **kw: {"runpod": reach})
    with live_server(postgres_database) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        signer = ServerSigner(origin, key)
        _configure(signer)
        order = _order(source=False)
        first = clock()
        run_provisioner(postgres_database, once=True, clock=clock)
        missing = "RUNPOD_API_KEY_FILE does not point to a secret file"
        status = ControlStatus.model_validate(control_request(signer, "GET", "/api/status"))
        assert status.runs == ()
        wait = status.ondemands[0].wait
        assert wait is not None and missing in wait and "[redacted URL]" in wait
        log = tmp_path / "sql.log"
        mark = log.stat().st_size
        with pytest.raises(EtudeError, match=r"^ondemand_offer_unavailable: .*" + missing) as error:
            control_request(signer, "POST", "/api/quote", body=order)
        assert error.value.status == 409 and error.value.detail == wait
        assert b"FROM diagnostics" not in log.read_bytes()[mark:]

        admitted = LaunchAdmission.model_validate(
            control_request(signer, "POST", "/api/launch", body=order)
        )
        (run,) = admitted.runs
        path = f"/runs/{run.uid}"

        clock.advance(1)
        run_provisioner(postgres_database, once=True, clock=clock)
        for suffix in ("", "?observe=1", "?tab=files"):
            mark = log.stat().st_size
            page = _get(origin + path + suffix)
            assert missing in page and signed_url not in page
            queries = log.read_bytes()[mark:]
            assert queries.count(b": SELECT") == 3

        clock.advance(1)
        secret.touch()
        run_provisioner(postgres_database, once=True, clock=clock)
        assert "secret file for RUNPOD_API_KEY is empty" in _get(origin + path)
        clock.advance(1)
        secret.unlink()
        run_provisioner(postgres_database, once=True, clock=clock)
        assert missing in _get(origin + path)
        status = ControlStatus.model_validate(control_request(signer, "GET", "/api/status"))
        repeated, other = status.diagnostics
        assert repeated.supply == other.supply == "gpu"
        assert repeated.observed_at == first and repeated.last_seen_at == clock()
        assert "[redacted URL]" in repeated.message and signed_url not in status.model_dump_json()
        assert missing in repeated.message and cloud.offers == cloud.creates == 0

        control_request(signer, "POST", f"/api/runs/{quote_path(run.address, safe='')}/cancel")
        assert missing not in _get(origin + path)

        secret.write_text("fixture-key")
        clock.advance(1)
        run_provisioner(postgres_database, once=True, clock=clock)
        assert cloud.offers == 1
        status = ControlStatus.model_validate(control_request(signer, "GET", "/api/status"))
        assert status.ondemands[0].wait is None
        clock.advance(59)
        quote = control_request(signer, "POST", "/api/quote", body=order)
        assert quote["ask_usd"] == "10"
        run_provisioner(postgres_database, once=True, clock=clock)
        assert cloud.offers == 1
        clock.advance(1)
        run_provisioner(postgres_database, once=True, clock=clock)
        assert cloud.offers == 2 and cloud.creates == 0


def test_hosted_machine_limit_wait_clears_when_the_first_run_finishes(
    postgres_database: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    clock.now = datetime.now(UTC)
    cloud = FakeService(clock, seconds=30)
    reach = ProviderService(lambda demand: cloud, Safeguards(), startup_seconds=0)
    monkeypatch.setattr(provisioner, "rental_services", lambda *a, **kw: {"runpod": reach})
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    with (
        live_server(postgres_database) as origin,
        psycopg.connect(postgres_database, autocommit=True) as db,
    ):
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        signer = ServerSigner(origin, key)
        _configure(signer, capacity=Capacity(vcpus=2))
        store = PostgresLauncherStore(db)
        assert store.ondemand("gpu").max_machines == 1
        old = Diagnostic(
            id="old-offer",
            observed_at=clock() - timedelta(minutes=2),
            operation="offer",
            supply="gpu",
            message="gpu: an earlier provider outage",
        )
        store.retain_diagnostic(old)
        job = Job(
            experiment="demo",
            command="train",
            max_hours=1,
            max_usd=Decimal(5),
            resources=Resources(vcpus=2),
        )
        runs = [
            RunRequest(id=f"train@{seed}", seed=seed, job=job).model_dump(mode="json")
            for seed in (0, 1)
        ]
        order = {"experiment": "demo", "rent": "gpu", "runs": runs}
        first, second = LaunchAdmission.model_validate(
            control_request(signer, "POST", "/api/launch", body=order)
        ).runs
        run_provisioner(postgres_database, once=True, clock=clock)
        first_page, second_page = (f"{origin}/runs/{run.uid}" for run in (first, second))
        experiment = f"{origin}/experiments/demo"
        wait = "at its machine limit"
        calls = cloud.calls.copy()
        page = _get(second_page)
        assert ">queued</span>" in page and wait in page and old.message not in page
        status = ControlStatus.model_validate(control_request(signer, "GET", "/api/status"))
        assert status.ondemands[0].wait == wait
        assert old.message in {diagnostic.message for diagnostic in status.diagnostics}
        with pytest.raises(EtudeError, match=f"^quote_unavailable: cannot launch on gpu: {wait}$"):
            control_request(signer, "POST", "/api/quote", body={**order, "runs": runs[1:]})
        queued = _get(f"{experiment}?run={second.uid}")
        assert "of $15.00 committed" in queued
        assert '<p role="status">Waiting · at its machine limit</p>' in queued
        assert "Waiting ·" not in _get(f"{experiment}?run={first.uid}")
        assert cloud.calls == calls and cloud.creates == 1

        clock.advance(10)
        run_provisioner(postgres_database, once=True, clock=clock)
        queued = _get(f"{experiment}/status?run={second.uid}")
        assert "of $15.00 committed" in queued
        assert "Waiting · at its machine limit; gpu has insufficient free capacity (" in queued
        assert "2/2 vCPUs reserved)" in queued
        assert second.uid is not None
        public = Pages(Snapshot(db), public=True).experiment_status(
            "demo", run=second.uid, tab="curves", curves=None
        )
        assert public is not None and ">queued</span>" in public
        assert "insufficient free capacity" not in public
        assert "committed" not in public

        clock.advance(cloud.seconds - 10)
        run_provisioner(postgres_database, once=True, clock=clock)
        assert ">succeeded</span>" in _get(first_page)
        clock.advance(1)
        run_provisioner(postgres_database, once=True, clock=clock)
        page = _get(second_page)
        assert ">queued</span>" not in page and wait not in page
        assert "Waiting ·" not in _get(f"{experiment}/status?run={second.uid}")
        status = ControlStatus.model_validate(control_request(signer, "GET", "/api/status"))
        assert status.ondemands[0].wait is None


def test_provisioner_refreshes_legacy_offer_for_a_packed_quote(
    postgres_database: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    clock.now = datetime.now(UTC)
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    cloud = FakeService(clock)
    provider_offer = cloud.offer

    def offer() -> Offer:
        return provider_offer().model_copy(
            update={"hardware": GPU(id="NVIDIA L4", vram_gb=24, min_vcpus=6)}
        )

    monkeypatch.setattr(cloud, "offer", offer)
    reach = ProviderService(lambda demand: cloud, Safeguards(), startup_seconds=0)
    monkeypatch.setattr(provisioner, "rental_services", lambda *a, **kw: {"runpod": reach})
    with (
        live_server(postgres_database) as origin,
        psycopg.connect(postgres_database, autocommit=True) as db,
    ):
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        signer = ServerSigner(origin, key)
        _configure(signer)
        stale_at = clock() - timedelta(minutes=10)
        stale = Offer(
            hardware=GPU(id="NVIDIA L4", min_vcpus=6), available=True, usd_per_hour=Decimal(10)
        )
        db.execute(
            """UPDATE ondemands SET body=body - 'capacity', offer=%s::jsonb, offer_observed_at=%s
               WHERE name='gpu'""",
            (stale.model_dump_json(), stale_at),
        )
        job = Job(
            experiment="demo",
            command="train",
            max_hours=1,
            max_usd=Decimal(7),
            resources=Resources(vram_gb=10),
        )
        order = {
            "experiment": "demo",
            "rent": "gpu",
            "runs": [
                RunRequest(id=f"train@{seed}", seed=seed, job=job).model_dump(mode="json")
                for seed in (0, 1)
            ],
        }
        with pytest.raises(EtudeError, match="quote_unavailable"):
            control_request(signer, "POST", "/api/quote", body=order)

        run_provisioner(postgres_database, once=True, clock=clock)

        assert db.execute(
            "SELECT offer_observed_at, body ? 'capacity' FROM ondemands WHERE name='gpu'"
        ).fetchone() == (clock(), False)
        quote = ControlQuote.model_validate(
            control_request(signer, "POST", "/api/quote", body=order)
        )
        assert quote.offer_observed_at == clock()
        assert {machine.run: machine.alongside for machine in quote.machines} == {
            "demo/train@0": ("demo/train@1",),
            "demo/train@1": ("demo/train@0",),
        }
        assert cloud.offers == 1 and cloud.creates == 0

        def offer_after_edit() -> Offer:
            db.execute(
                """UPDATE ondemands SET body=jsonb_set(body, '{max_machines}', '2'),
                   offer=NULL, offer_observed_at=NULL, wait=NULL, updated_at=now() WHERE name='gpu'"""
            )
            return offer()

        monkeypatch.setattr(cloud, "offer", offer_after_edit)
        clock.advance(60)
        run_provisioner(postgres_database, once=True, clock=clock)
        status = ControlStatus.model_validate(control_request(signer, "GET", "/api/status"))
        (demand,) = status.ondemands
        assert demand.offer is None and demand.max_machines == 2
        (diagnostic,) = status.diagnostics
        assert diagnostic.supply == "gpu" and "offer discarded" in diagnostic.message
        assert cloud.offers == 2 and cloud.creates == 0


def _configure(
    signer: ServerSigner, template: MachineTemplate = L4, *, capacity: Capacity | None = None
) -> None:
    control_request(
        signer,
        "PUT",
        "/api/storages/primary",
        body={"provider": "s3", "bucket": "example", "prefix": "runs", "region": "us-east-1"},
    )
    control_request(
        signer, "PUT", "/api/providers/cloud", body={"kind": "runpod", "storage": "primary"}
    )
    control_request(
        signer,
        "PUT",
        "/api/ondemands/gpu",
        body={
            "template": template.model_copy(update={"provider": "cloud"}).model_dump(mode="json"),
            "capacity": None if capacity is None else capacity.model_dump(mode="json"),
        },
    )
    control_request(signer, "PUT", "/api/limits/demo", body={"max_usd": "15"})


def _order(*, source: bool = True) -> dict[str, object]:
    job = Job(
        experiment="demo",
        command="train",
        max_hours=1,
        max_usd=Decimal(10),
        max_attempts=2,
        repo="opaque repository" if source else None,
        revision="ab123" if source else None,
    )
    return {
        "experiment": "demo",
        "rent": "gpu",
        "runs": [RunRequest(id="train@0", seed=0, job=job).model_dump(mode="json")],
    }


def test_provisioner_refuses_a_loopback_origin_before_contacting_cloud(
    postgres_database: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    objects = BucketFixture()
    bucket = Bucket(
        "example", "us-east-1", Keys(access_key="fixture", secret_key="fixture"), objects
    )
    requests: list[str] = []

    def provider(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        requests.append(method)
        return HTTPReply(status=503, body=b"")

    monkeypatch.setattr(provisioner, "RunPodAPI", lambda key: RunPodAPI(key, provider))
    monkeypatch.setattr(provisioner, "open_bucket", lambda *args, **kwargs: bucket)
    monkeypatch.setenv("RUNPOD_API_KEY", "fixture-account-key")
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    with live_server(postgres_database) as origin:
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        signer = ServerSigner(origin, key)
        _configure(signer)
        control_request(signer, "POST", "/api/launch", body=_order(source=False))
        run_provisioner(postgres_database, once=True)
        status = ControlStatus.model_validate(control_request(signer, "GET", "/api/status"))
        wait = status.ondemands[0].wait
        assert wait is not None and "non-loopback HTTPS origin" in wait
        with psycopg.connect(postgres_database) as db:
            assert db.execute("SELECT count(*) FROM join_tokens").fetchone() == (0,)
            assert db.execute("SELECT count(*) FROM rentals").fetchone() == (0,)
    assert requests == [] and objects.asked == []


@pytest.mark.parametrize(
    "origin", ["https://local.localhost.", "https://127.1", "https://[::ffff:127.0.0.2]"]
)
def test_rental_origin_refuses_alternate_loopback_spellings(origin: str) -> None:
    assert provisioner._rental_origin(origin) is None


def test_ephemeral_rental_boots_through_machine_join_and_exits_cleanly(
    postgres_database: str, tmp_path: Path, command_python: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    objects = BucketFixture()
    provider = RunPod(objects, tmp_path / "provider", boot_on_create=False)
    monkeypatch.setattr(provisioner, "RunPodAPI", lambda key: RunPodAPI(key, provider))
    monkeypatch.setenv("RUNPOD_API_KEY", "fixture-account-key")
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    final_log = threading.Event()
    release_log = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.respond("GET")

        def do_POST(self) -> None:
            self.respond("POST")

        def do_PUT(self) -> None:
            self.respond("PUT")

        def respond(self, method: str) -> None:
            size = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(size)
            if (
                method == "PUT"
                and self.path.endswith("/bootstrap.log")
                and body.endswith(f" bootstrap: {CLOSED}\n".encode())
            ):
                final_log.set()
                if not release_log.wait(15):
                    self.send_error(503)
                    return
            reply = objects(method, self.path, body, dict(self.headers.items()))
            self.send_response(reply.status)
            for name, value in reply.headers.items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(reply.body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        bucket_origin = f"http://127.0.0.1:{http.server_port}"
        thread = threading.Thread(target=http.serve_forever)
        thread.start()

        class LocalBucket(Bucket):
            """The paid side effects and bucket signing are replaced at their boundaries."""

            def get_url(self, key: str, until: datetime) -> str:
                return f"{bucket_origin}/{quote_path(key)}"

            def put_url(self, key: str, until: datetime) -> str:
                return self.get_url(key, until)

            def grant(self, prefix: str, until: datetime, name: str) -> Grant:
                return Grant(prefix=prefix, form=PostForm(url=bucket_origin + "/", fields={}))

        bucket = LocalBucket(
            "example", "us-east-1", Keys(access_key="fixture", secret_key="fixture"), objects
        )
        monkeypatch.setattr(provisioner, "open_bucket", lambda *args, **kwargs: bucket)
        monkeypatch.setattr(client, "open_bucket", lambda *args, **kwargs: bucket)
        try:
            with (
                ExitStack() as web,
                psycopg.connect(postgres_database, autocommit=True) as db,
            ):
                origin = web.enter_context(live_server(postgres_database))
                store = PostgresLauncherStore(db)
                # The fixture's provider and Web are on the same host. Treat its
                # listener as the rental-reachable ingress for this boot test.
                monkeypatch.setattr(provisioner, "_rental_origin", lambda value: value)
                monkeypatch.setenv("ETUDE_SERVER_URL", origin)
                monkeypatch.setenv("ETUDE_SERVER_KEY", key.text())
                signer = ServerSigner(origin, key)
                _configure(
                    signer,
                    L4.model_copy(update={"data_center": "EU-RO-1"}),
                    capacity=Capacity(vcpus=2),
                )
                resume_training = tmp_path / "resume-training"
                recipe = tmp_path / "rental_eval.py"
                recipe.write_text("""
import os
from pathlib import Path

from etude.eval.match import environment
from etude.eval.records import Match
from etude.eval.tournament import evaluating
from tests.eval.games import play_with_evidence
from tests.eval.test_blocks import pair

match = Match(players=pair(Path.cwd()), config={"deal": 0}, games=2)
with evaluating(environment("duel"), matches=[match], run=os.environ["ETUDE_RUN"]) as run:
    run.play(play_with_evidence)
(Path(os.environ["ETUDE_OUTPUT_DIR"]) / "eval.txt").write_text("played")
""")
                order = {
                    "experiment": "demo",
                    "rent": "gpu",
                    "runs": [
                        RunRequest(
                            id="train@0",
                            seed=0,
                            job=Job(
                                experiment="demo",
                                max_hours=0.05,
                                max_usd=Decimal(1),
                                resources=Resources(vcpus=1),
                                command='test -z "$ETUDE_JOIN_TOKEN$ETUDE_SERVER_KEY" || exit 1\n'
                                "echo rental-console\n"
                                f"while [ ! -f {shell_quote(str(resume_training))} ]; do sleep 0.1; done\n"
                                'printf "kept" > "$ETUDE_OUTPUT_DIR/weights.bin"',
                            ),
                        ).model_dump(mode="json"),
                        RunRequest(
                            id="eval@0",
                            seed=0,
                            job=Job(
                                experiment="demo",
                                max_hours=0.05,
                                max_usd=Decimal(1),
                                resources=Resources(vcpus=1),
                                command=shell_join([command_python, str(recipe)]),
                            ),
                        ).model_dump(mode="json"),
                    ],
                }
                admission = LaunchAdmission.model_validate(
                    control_request(signer, "POST", "/api/launch", body=order)
                )
                runs = {run.address: run for run in admission.runs}
                train, evaluation = runs["demo/train@0"], runs["demo/eval@0"]
                run_provisioner(postgres_database, once=True)
                (env,) = provider.envs
                session = env["ETUDE_SESSION"]
                root = tmp_path / "rental"
                root.mkdir()
                (root / ".venv").symlink_to(Path(sys.executable).parent.parent)
                assert env["ETUDE_SERVER_URL"] == origin
                assert env["ETUDE_JOIN_TOKEN"].startswith("etudejoin_")
                log = root / "sessions" / session / "bootstrap.log"
                (training_attempt,) = store.attempts(run=train.address)
                receipt = f"runs/{train.address}/attempts/{training_attempt.id}.json"

                def has_console() -> bool:
                    return any(
                        stream.producer == "job" and "rental-console" in stream.text
                        for stream in client.logs(run=train.address).streams
                    )

                def has_parquet() -> bool:
                    return db.execute(
                        "SELECT 1 FROM run_files WHERE run_uid=%s AND key LIKE %s",
                        (evaluation.uid, "%/games.parquet"),
                    ).fetchone() == (1,)

                def delivered_training() -> bool:
                    with objects.lock:
                        body = objects.objects.get(receipt)
                    return body is not None and AttemptRecord.model_validate_json(body).delivered

                with subprocess.Popen(
                    [sys.executable, "-m", "tests.launch.rental_boot"],
                    env={**os.environ, **env, "ETUDE_HOME": str(root)},
                    start_new_session=True,
                ) as booted:
                    try:
                        _wait_for(has_console)
                        _wait_for(has_parquet)
                        assert booted.poll() is None and not delivered_training()
                        port = urlsplit(origin).port
                        assert port is not None
                        web.close()
                        _wait_for(
                            lambda: (
                                "worker console: Etude Server: cannot reach Etude Server"
                                in log.read_text()
                            )
                        )
                        resume_training.touch()
                        _wait_for(delivered_training)
                        run_provisioner(postgres_database, once=True)
                        assert provider.pods and store.session(session).ended_at is None
                        assert (
                            web.enter_context(live_server(postgres_database, port=port)) == origin
                        )

                        def finish_rental() -> bool:
                            assert booted.poll() is None, log.read_text()
                            run_provisioner(postgres_database, once=True)
                            return final_log.wait(0.25)

                        _wait_for(finish_rental)
                        row = db.execute(
                            "SELECT report FROM sessions WHERE id=%s", (session,)
                        ).fetchone()
                        assert row is not None
                        report = SessionReport.model_validate(row[0])
                        assert report.ended_at is not None and not report.observation.alive
                        run_provisioner(postgres_database, once=True)
                        assert store.session(session).ended_at is None
                        assert provider.pods, "a final heartbeat alone is not permission to delete"
                        release_log.set()
                        assert booted.wait(timeout=10) == 0, log.read_text()
                    finally:
                        resume_training.touch()
                        release_log.set()
                        if booted.poll() is None:
                            with suppress(ProcessLookupError):
                                os.killpg(booted.pid, signal.SIGTERM)
                            try:
                                booted.wait(timeout=6)
                            except subprocess.TimeoutExpired:
                                with suppress(ProcessLookupError):
                                    os.killpg(booted.pid, signal.SIGKILL)
                assert not (root / "machine.json").exists()
                run_provisioner(postgres_database, once=True)
                assert not provider.pods and store.session(session).ended_at is not None
                assert provider.creates == 1
                for run, name, expected in (
                    (train, "weights.bin", b"kept"),
                    (evaluation, "eval.txt", b"played"),
                ):
                    (attempt,) = store.attempts(run=run.address)
                    assert attempt.outcome == "succeeded"
                    assert client.fetch(run.address, name, tmp_path).read_bytes() == expected
                streams = client.logs(run=train.address).streams
                assert any(s.producer == "job" and "rental-console" in s.text for s in streams)
                (boot_log,) = [s for s in streams if s.producer == "bootstrap"]
                assert boot_log.complete
                assert "guardian: ready" in boot_log.text
                assert "worker exit: exit status 0" in boot_log.text
                status_page = _get(origin + "/experiments/demo/status")
                assert all(f"?run={run.uid}" in status_page for run in (train, evaluation))
                assert "of $15.00 committed" in status_page
                assert not any(
                    k.endswith(("bootstrap.json", "inbox.json")) for k in objects.objects
                )
                assert db.execute(
                    "SELECT revoked_at IS NOT NULL FROM issuer_keys WHERE role='machine'"
                ).fetchall() == [(True,)]
        finally:
            http.shutdown()
            thread.join()


def test_dead_rental_recovers_its_delivered_exit_without_polling_bucket_receipts(
    postgres_database: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert main(["server", "upgrade"]) == 0
    objects = BucketFixture()
    provider = RunPod(objects, tmp_path / "provider", boot_on_create=False)
    bucket = Bucket(
        "example", "us-east-1", Keys(access_key="fixture", secret_key="fixture"), objects
    )
    monkeypatch.setattr(provisioner, "RunPodAPI", lambda key: RunPodAPI(key, provider))
    monkeypatch.setattr(provisioner, "open_bucket", lambda *args, **kwargs: bucket)
    monkeypatch.setenv("RUNPOD_API_KEY", "fixture-account-key")
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    with (
        live_server(postgres_database) as origin,
        psycopg.connect(postgres_database, autocommit=True) as db,
    ):
        store = PostgresLauncherStore(db)
        # No host joins in this fixture. The provisioner advertises the remote
        # ingress while the client makes its requests on the loopback socket.
        monkeypatch.setenv("ETUDE_SERVER_URL", "https://etude.example")
        signer = ServerSigner(origin, key)
        _configure(signer, L4.model_copy(update={"data_center": "EU-RO-1"}))
        (run,) = LaunchAdmission.model_validate(
            control_request(signer, "POST", "/api/launch", body=_order(source=False))
        ).runs
        run_provisioner(postgres_database, once=True)
        (attempt,) = store.attempts(run=run.address)
        (pod,) = provider.pods
        receipt = f"runs/{run.address}/attempts/{attempt.id}.json"
        now = datetime.now(UTC)
        objects.objects[receipt] = (
            AttemptRecord(
                started_at=now,
                exited=Finished(
                    finished_at=now,
                    outcome="succeeded",
                    cause=None,
                    clocks={},
                    outputs=(),
                    exit_code=0,
                ),
                delivered=True,
            )
            .model_dump_json()
            .encode()
        )

        def receipt_reads() -> int:
            return sum(
                method == "GET" and name.partition("?")[0] == receipt
                for method, name in objects.asked
            )

        run_provisioner(postgres_database, once=True)
        assert receipt_reads() == 0
        assert store.attempts(run=run.address)[0].outcome is None

        provider.pods.pop(pod)
        run_provisioner(postgres_database, once=True)
        assert receipt_reads() == 1
        assert store.attempts(run=run.address)[0].outcome == "succeeded"
        assert store.session(attempt.session).ended_at is not None
        run_provisioner(postgres_database, once=True)
        assert receipt_reads() == 1 and provider.creates == 1


def test_provisioner_prunes_after_source_delivery_retries_and_browser_requests(
    postgres_database: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    clock.now = datetime.now(UTC)
    source_file = b"the laptop's source file"
    buffer = BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        member = tarfile.TarInfo("train.txt")
        member.size = len(source_file)
        tar.addfile(member, BytesIO(source_file))
    archive = buffer.getvalue()
    digest = sha256(archive).hexdigest()
    storage = Storage(
        name="primary", provider="s3", bucket="example", prefix="runs", region="us-east-1"
    )
    objects = MemoryBucket(storage.bucket)
    source_uploads = 0

    def request(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        nonlocal source_uploads
        if method == "PUT" and urlsplit(url).path == f"/{storage.source_key(digest)}":
            source_uploads += 1
        return objects(method, url, body, headers)

    bucket = Bucket(
        storage.bucket,
        "us-east-1",
        Keys(access_key="fixture", secret_key="fixture", session_token="fixture-session"),
        request,
    )
    admin, key = IssuerKey.generate(), IssuerKey.generate()
    create_key(postgres_database, admin, owner="alice", role="admin")
    create_key(postgres_database, key, owner="alice")
    decoy = IssuerKey.generate()
    create_key(postgres_database, decoy, owner="bob")
    credential = tmp_path / "provider-key"
    monkeypatch.setenv("RUNPOD_API_KEY_FILE", str(credential))

    class Cloud(FakeService):
        credential: str | None = None
        confirmations = 0

        def create(
            self, packet: Packet, server_grants: dict[str, ServerGrantTarget] | None = None
        ) -> str:
            assert self.credential == "rotated-fixture-key"
            assert bucket.get(storage.source_key(digest)) == archive
            delivery = BucketStorage(storage, bucket).prepare(
                packet.session, packet.work, packet.deadline
            )
            (work,) = packet.work
            source = delivery.fetch.sources[digest]
            assert source.sha256 == digest and source.size_bytes == len(archive)
            assert urlsplit(source.url).path == f"/{storage.source_key(digest)}"
            session = tmp_path / "sessions" / packet.session
            home = session / "attempts" / work.attempt
            home.mkdir(parents=True)
            (session / "sources").mkdir()
            fetched = bucket.get(urlsplit(source.url).path.removeprefix("/"))
            assert fetched is not None
            (session / "sources" / f"{digest}.tar").write_bytes(fetched)
            env, _ = _lay_out(session, home, work)
            assert env["ETUDE_COMMIT"] == "ab123"
            assert (Path(env["ETUDE_SOURCE_DIR"]) / "train.txt").read_bytes() == source_file
            assert server_grants is not None
            target = server_grants[work.attempt]
            grant = AttemptGrant.verify(target.token, {key.kid: key}.get, origin)
            assert (grant.run_uid, grant.attempt, grant.attempt_number) == (
                work.run_uid,
                work.attempt,
                self.creates + 1,
            )
            return super().create(packet, server_grants)

        def end(self, session_id: str) -> datetime | None:
            if self.creates == 2:
                self.confirmations += 1
                if self.confirmations == 1:
                    return None
            return super().end(session_id)

        def bill(self, session: Session, now: datetime) -> Bill | None:
            if session.ended_at is not None:
                return Bill(usd=Decimal("0.10"), through=session.ended_at)
            return None

    cloud = Cloud(clock, usd_per_hour="3.60")

    def services(
        store: LauncherStore,
        db: psycopg.Connection,
        keyring: Callable[[], EncryptionKeyring],
        *,
        origin: str | None,
        read: Callable[[str], str | None],
        colab_kernels: ColabKernels,
    ) -> dict[str, ProviderService]:
        def reach(demand: Machine | OnDemand) -> FakeService:
            cloud.credential = read("RUNPOD_API_KEY")
            return cloud

        return {"runpod": ProviderService(reach, Safeguards(), startup_seconds=0)}

    monkeypatch.setattr(provisioner, "rental_services", services)
    monkeypatch.setattr(provisioner, "open_bucket", lambda *args, **kwargs: bucket)
    with (
        live_server(postgres_database) as origin,
        psycopg.connect(postgres_database, autocommit=True) as db,
    ):
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        signer = ServerSigner(origin, key)
        _configure(ServerSigner(origin, admin))
        with pytest.raises(EtudeError, match="no cached offer for on-demand 'gpu' yet"):
            control_request(signer, "POST", "/api/quote", body=_order())
        store = PostgresLauncherStore(db, owner="alice", clock=clock)
        run_provisioner(postgres_database, once=True, clock=clock)
        assert any("RUNPOD_API_KEY_FILE" in note.message for note in store.diagnostics())
        assert cloud.offers == 0
        credential.write_text("initial-fixture-key\n")
        pass_number = 0

        def next_pass(seconds: float) -> None:
            nonlocal pass_number
            pass_number += 1
            status = control_request(signer, "GET", "/api/status")
            assert datetime.fromisoformat(str(status["provisioner_last_pass_at"])) == clock()
            if pass_number == 1:
                assert cloud.credential == "initial-fixture-key" and cloud.offers == 1
                assert (
                    control_request(signer, "POST", "/api/quote", body=_order())["ask_usd"] == "10"
                )
                control_request(
                    signer,
                    "POST",
                    "/api/launch",
                    body={**_order(), "source_archive": b64encode(archive).decode()},
                )
                assert not objects.versions("runs/sources/")
                credential.write_text("rotated-fixture-key\n")
            elif pass_number == 2:
                assert cloud.creates == 1
            elif pass_number == 3:
                (first,) = store.attempts(run="demo/train@0")
                assert first.started_at is not None and first.finished_at is None
                cloud.kill(first.session)
            elif pass_number == 4:
                first, retry = store.attempts(run="demo/train@0")
                assert first.outcome == "lost" and retry.number == 2 and cloud.creates == 2
                run = store.run(retry.run)
                run_path = f"/runs/{run.uid}"
                cancel = run_path + "/cancel"
                page = _get(origin + run_path)
                assert f'action="{cancel}"' in page
                # The retry has not pushed yet; the lost attempt's machine is history.
                assert "Attempt 2" in page and str(first.machine) not in page
                assert _browser_ask(origin, cancel) == (303, run_path, "")
                assert retry.id not in cloud.sessions[retry.session].stops
                assert "Cancellation requested" in _get(origin + run_path)
            elif pass_number == 5:
                retry = store.attempts(run="demo/train@0")[-1]
                assert retry.id in cloud.sessions[retry.session].stops
                terminate = f"/machines/{retry.machine}/terminate"
                machine_page = _get(origin + "/machines")
                assert f'action="{terminate}"' in machine_page
                assert f'href="/runs/{store.run(retry.run).uid}"' in machine_page
                assert "<td>gpu<small>Until" in machine_page
                assert _browser_ask(origin, terminate) == (303, "/machines", "")
                assert cloud.confirmations == 0
                assert "Termination requested" in _get(origin + "/machines/status")
            elif pass_number == 6:
                retry = store.attempts(run="demo/train@0")[-1]
                assert store.session(retry.session).ended_at is None
            else:
                retry = store.attempts(run="demo/train@0")[-1]
                assert (
                    retry.outcome == "cancelled"
                    and store.session(retry.session).ended_at is not None
                )
                assert list(objects.versions("runs/sources/")) == [storage.source_key(digest)]
                assert source_uploads == 1
                assert db.execute("SELECT count(*) FROM source_uploads").fetchone() == (1,)
                assert db.execute(
                    "SELECT count(DISTINCT rental_machine), sum(usd), bool_and(estimated) FROM billing_hours"
                ).fetchone() == (2, Decimal("0.04"), True)
                assert cloud.creates == 2 and cloud.offers == 2
                raise KeyboardInterrupt
            clock.advance(10)

        monkeypatch.setattr(provisioner, "sleep", next_pass)
        with pytest.raises(KeyboardInterrupt):
            run_provisioner(postgres_database, clock=clock)
        run = store.run("demo/train@0")
        assert run.launch.archive is not None
        store.retain_transfer(
            Transfer(
                id="billed-run-result",
                observed_at=clock() - timedelta(hours=1),
                backend="s3",
                key="result",
                operation="PUT",
                purpose="result",
                run=run.id,
                supplied_bytes=3,
                completed=True,
            )
        )
        run_provisioner(postgres_database, once=True, clock=clock)
        bill_query = "SELECT run,sum(usd),bool_or(estimated) FROM billing_hours GROUP BY run"
        assert db.execute(bill_query).fetchall() == [(run.uid, Decimal("0.20"), False)]
        assert store.run(run.id).launch.archive is None
        assert "billed-run-result" in {event.id for event in store.usage(run=run.id).events}
        (limit,) = store.experiment_spending("demo")
        assert limit.committed_usd == Decimal("0.20") and limit.reserved_usd == 0
        assert "$0.20 of $15.00 committed" in _get(origin + "/experiments/demo")
        assert "Termination requested" not in _get(origin + "/machines")
        dump = _dump_postgres(postgres_database)
        assert b"initial-fixture-key" not in dump and b"rotated-fixture-key" not in dump
        assert b"fixture-session" not in dump

        rentals = store.rentals()
        clock.advance(timedelta(days=30, seconds=1).total_seconds())
        run_provisioner(postgres_database, once=True, clock=clock)
        assert not store.usage(run=run.id).events
        assert db.execute(bill_query).fetchall() == [(run.uid, Decimal("0.20"), False)]
        assert store.rentals() == rentals
        resumed = store.submit_request(
            LaunchOrder(
                experiment="demo",
                rent="gpu",
                runs=(
                    RunRequest(
                        id=run.id,
                        seed=run.seed,
                        job=run.launch.spec.model_copy(update={"max_attempts": 3}),
                        resume=True,
                    ),
                ),
                source_archive=b64encode(archive).decode(),
            )
        )
        assert isinstance(resumed, LaunchAdmission) and resumed.runs[0].uid == run.uid
        run_provisioner(postgres_database, once=True, clock=clock)
        assert cloud.creates == 3 and source_uploads == 1


@pytest.mark.parametrize(
    ("via", "receipt"),
    [("browser", None), ("api", "lost"), ("api", "succeeded")],
    ids=["browser-no-receipt", "api-loss", "api-success"],
)
def test_terminate_cancels_running_rental_attempts(
    postgres_database: str,
    monkeypatch: pytest.MonkeyPatch,
    via: Literal["browser", "api"],
    receipt: Literal["lost", "succeeded"] | None,
) -> None:
    assert main(["server", "upgrade"]) == 0
    clock = Clock()
    clock.now = datetime.now(UTC)
    confirm_after = clock() + timedelta(seconds=30)

    class Cloud(FakeService):
        def end(self, session_id: str) -> datetime | None:
            if self.clock() < confirm_after:
                return None
            return super().end(session_id)

    cloud = Cloud(clock, seconds=22 if receipt is not None else 600)
    if receipt == "lost":
        cloud.outcome = lambda work: "lost"
    reach = ProviderService(lambda demand: cloud, Safeguards(), startup_seconds=0)
    monkeypatch.setattr(provisioner, "rental_services", lambda *a, **kw: {"runpod": reach})
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    with (
        live_server(postgres_database) as origin,
        psycopg.connect(postgres_database, autocommit=True) as db,
    ):
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        signer = ServerSigner(origin, key)
        _configure(signer, capacity=Capacity(vcpus=2))
        store = PostgresLauncherStore(db)
        job = Job(
            experiment="demo",
            command="train",
            max_hours=1,
            max_usd=Decimal(5),
            max_attempts=2,
            resources=Resources(vcpus=1),
        )
        order = {
            "experiment": "demo",
            "rent": "gpu",
            "runs": [
                RunRequest(id=f"train@{seed}", seed=seed, job=job).model_dump(mode="json")
                for seed in (0, 1)
            ],
        }
        admitted = LaunchAdmission.model_validate(
            control_request(signer, "POST", "/api/launch", body=order)
        )
        run_provisioner(postgres_database, once=True, clock=clock)
        clock.advance(10)
        run_provisioner(postgres_database, once=True, clock=clock)
        (rental,) = store.rentals(held_only=True)
        session = store.rented_session(rental.machine)
        first, second = store.attempts(session=session.id)
        assert all(a.started_at is not None and a.outcome is None for a in (first, second))
        route = f"/machines/{rental.machine}/terminate"
        db.execute(
            """INSERT INTO runs(uid,address,experiment,owner,machine)
               VALUES ('push-only','other/run','other','alice',%s)""",
            (rental.machine,),
        )
        calls = cloud.calls.copy()
        page = _get(origin + "/machines")
        assert 'href="/runs/push-only"' in page
        assert f'action="{route}"' in page
        assert ">Terminate and stop 2 runs</button>" in page
        if via == "browser":
            assert _browser_ask(origin, route) == (303, "/machines", "")
        else:
            assert control_request(signer, "POST", "/api" + route) == {
                "cancel_requested_runs": sorted(run.uid for run in admitted.runs)
            }
        assert cloud.calls == calls
        asked = store.session(session.id).terminate_requested_at
        assert asked is not None
        assert all(
            store.run(run.address).launch.cancel_requested_at == asked for run in admitted.runs
        )
        assert "Termination requested" in _get(origin + "/machines/status")

        clock.advance(10)
        unconfirmed_at = clock()
        run_provisioner(postgres_database, once=True, clock=clock)
        assert store.session(session.id).ended_at is None
        assert store.attempts(session=session.id) == (first, second)

        clock.advance(5)
        ended = clock()
        cloud.kill(session.id)
        clock.advance(5)
        run_provisioner(postgres_database, once=True, clock=clock)
        assert store.session(session.id).ended_at == ended
        assert store.rentals(held_only=True) == ()
        outcome = "succeeded" if receipt == "succeeded" else "cancelled"
        exit_code = {None: None, "lost": 1, "succeeded": 0}[receipt]
        for run in admitted.runs:
            (attempt,) = store.attempts(run=run.address)
            assert attempt.outcome == outcome
            assert attempt.exit_code == exit_code
            if receipt == "succeeded":
                assert attempt.finished_at is not None
                assert unconfirmed_at < attempt.finished_at < ended
                assert tuple(output.name for output in attempt.outputs) == ("weights.pt",)
            assert f">{outcome}</span>" in _get(origin + f"/runs/{run.uid}")
        assert cloud.creates == 1
        assert control_request(signer, "POST", "/api" + route) == {"cancel_requested_runs": []}


@pytest.mark.parametrize("revoke", [True, False], ids=["revoked-owner", "cancelled-run"])
def test_provisioner_settles_refused_dispatch_without_renting(
    postgres_database: str, monkeypatch: pytest.MonkeyPatch, revoke: bool
) -> None:
    assert main(["server", "upgrade"]) == 0
    key = IssuerKey.generate()
    create_key(postgres_database, key, owner="alice", role="admin")
    create_key(postgres_database, IssuerKey.generate(), owner="bob")
    cloud = FakeService(Clock())

    def reach(held: Machine | OnDemand) -> FakeService:
        if isinstance(held, OnDemand) and held.template.image is not None:
            raise LauncherError("fixture credentials unavailable at startup")
        return cloud

    monkeypatch.setattr(provisioner, "rental_services", lambda *a, **kw: {"runpod": reach})
    with (
        live_server(postgres_database) as origin,
        psycopg.connect(postgres_database, autocommit=True) as db,
    ):
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        signer = ServerSigner(origin, key)
        _configure(signer, L4.model_copy(update={"image": None}))
        control_request(signer, "POST", "/api/launch", body=_order(source=False))
        assert main(["server", "provisioner", "--once"]) == 0
        store = PostgresLauncherStore(db)
        (planned,) = store.attempts(run="demo/train@0")
        run_path = f"/runs/{store.run(planned.run).uid}"
        assert store.session(planned.session).claimed_at is None and planned.outcome is None
        if revoke:
            revoke_key(postgres_database, key.kid)
        else:
            run = store.run(planned.run)
            control_request(signer, "POST", f"/api/runs/{quote_path(run.id, safe='')}/cancel")

        assert main(["server", "provisioner", "--once"]) == 0
        (attempt,) = store.attempts(run="demo/train@0")
        assert attempt.outcome == ("failed" if revoke else "cancelled") and cloud.creates == 0
        assert store.rentals(held_only=True) == ()
        (standing,) = store.standings(datetime.now(UTC), runs=(attempt.run,)).runs
        assert standing.status.machine is None
        for path in (run_path, "/experiments/demo"):
            page = _get(origin + path)
            assert f">{attempt.outcome}</span>" in page
            assert f'action="{run_path}/cancel"' not in page
        if revoke:
            reason = "run owner has no active admin or member key"
            assert any(reason in d.message for d in store.diagnostics())
            page = _get(origin + run_path + "?tab=console")
            assert reason in page
            assert "Waiting for retained console." not in page
            page = _get(origin + f"/experiments/demo?run={store.run(planned.run).uid}")
            assert reason in page and planned.machine not in page


def test_all_cloud_drivers_can_construct_from_mounted_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_SECRETS_DIR", str(tmp_path))
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_SESSION_TOKEN_FILE", raising=False)
    names = (
        "RUNPOD_API_KEY",
        "VAST_API_KEY",
        "LIUM_API_KEY",
        "LIUM_SSH_PUBLIC_KEY",
        "LAMBDA_API_KEY",
        "LAMBDA_TERMINATE_KEY",
        "COLAB_ACCESS_TOKEN",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
    )
    for name in names:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name + "_FILE", raising=False)
        (tmp_path / name).write_text("fixture-value\n")

    store = open_store()
    store.add_storage(
        Storage(name="test", provider="s3", bucket="example", prefix="runs", region="us-east-1")
    )
    services = rental_services(
        store, store._db, lambda: configured_encryption_keyring(None), origin=None, read=read_secret
    )
    kinds: tuple[ProviderKind, ...] = ("runpod", "vast", "lium", "lambda", "ec2", "colab")
    assert set(services) == set(kinds)
    for kind in kinds:
        store.set_provider(Provider(name=kind, kind=kind, storage="test", registry=""))
        ondemand = OnDemand(
            name=kind, storage="test", template=MachineTemplate(provider=kind, gpu="L4")
        )
        assert isinstance(services[kind](ondemand), Executor)
    (tmp_path / "RUNPOD_API_KEY").unlink()
    with pytest.raises(LauncherError, match="RUNPOD_API_KEY is not set"):
        services["runpod"](
            OnDemand(name="runpod", storage="test", template=MachineTemplate(provider="runpod"))
        )
