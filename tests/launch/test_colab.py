"""Controlled Google Colab units, conversions, recovery, WebSocket bootstrap and effect counts."""

from __future__ import annotations

import ast
import json
import threading
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from websockets.sync.server import ServerConnection, serve

from etude.aws import Keys
from etude.errors import LauncherError
from etude.launch.errors import ProviderUnavailable, Refused
from etude.launch.executor import Execution, Executor, ProviderService
from etude.launch.listing import show_availability, show_machines, show_quote
from etude.launch.provisioner.machines import MachineRequest
from etude.launch.provisioner.providers.colab.api import (
    ColabAPI,
    resolve_template,
)
from etude.launch.provisioner.providers.colab.http import (
    XSSI_PREFIX,
    ColabCredentials,
    KernelChannel,
    execute_in_kernel,
    load_credentials,
)
from etude.launch.provisioner.providers.colab.machines import (
    ColabKernels,
    ColabMachines,
    Receipt,
    _kernel_bootstrap_code,
)
from etude.launch.provisioner.providers.startup import Boot
from etude.launch.records import (
    CPU,
    GPU,
    Capacity,
    Image,
    Machine,
    MachineTemplate,
    OnDemand,
    Provider,
    RunAttempt,
)
from etude.launch.records import Storage as Place
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import Finished, Observation, Progress, SessionReport, Work, read_progress
from etude.launch.storage.bucket import BucketStorage
from etude.launch.worker import attempts as worker_attempts
from etude.launch.worker.courier import Courier
from etude.records import Outcome, RunProgress
from etude.s3 import GRANT_LIMIT, Bucket
from etude.server.control import PostgresLauncherStore
from etude.server.journal import PostgresJournal
from etude.spec import Job, Resources
from etude.transport import HTTPReply
from tests.launch.fake import (
    dispatch,
    drive_courier,
    fixture_join,
    fixture_journal,
    open_store,
    quote_runs,
    report_session,
    stage_archives,
    submit,
)
from tests.launch.test_runpod_machines import Storage, released, repository

ENDPOINT = "gpu-l4-s-demo-123456"
PROXY_URL = "https://8080-gpu-l4-s-demo-123456.prod.r.colab.dev"
PROXY_TOKEN = "proxy-token-secret"
TEMPLATE = MachineTemplate(provider="colab", gpu="L4")


def _xssi(payload: object) -> bytes:
    return XSSI_PREFIX + json.dumps(payload).encode()


def _bucket(storage: Storage) -> Bucket:
    return Bucket("journal", "us-west-2", Keys(access_key="fixture", secret_key="fixture"), storage)


class FakeColab:
    def __init__(self, *, balance: float = 200.0, burn_rate: float = 1.94) -> None:
        self.balance = balance
        self.burn_rate = burn_rate
        self.external_assignments = 0
        self.assigned: dict[str, dict[str, object]] = {}
        self.counts: Counter[str] = Counter()
        self.lost_create_reply = False
        self.refuse_status: int | None = None
        self.delete_pending = False
        self.executed: list[str] = []
        self.kernel_state = "busy"
        self.ccu_lag_polls = 0
        self._lag_remaining = 0

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        parsed = urlsplit(url)
        path = parsed.path
        params = parse_qs(parsed.query)
        self.counts[f"{method} {path}"] += 1

        if parsed.hostname == "oauth2.googleapis.com":
            return HTTPReply(
                status=200,
                body=json.dumps({"access_token": "refreshed-token", "expires_in": 3600}).encode(),
            )
        if path == "/api/kernels":
            assert headers.get("X-Colab-Runtime-Proxy-Token") == PROXY_TOKEN
            if method == "GET":
                return HTTPReply(
                    status=200,
                    body=json.dumps(
                        [{"id": "fixture-kernel", "execution_state": self.kernel_state}]
                    ).encode(),
                )
            return HTTPReply(
                status=201,
                body=json.dumps({"id": "fixture-kernel", "execution_state": "starting"}).encode(),
            )
        assert headers.get("Authorization", "").startswith("Bearer ")
        if path == "/tun/m/ccu-info":
            count = len(self.assigned) + self.external_assignments
            if self._lag_remaining:
                self._lag_remaining -= 1
                count -= 1
            return HTTPReply(
                status=200,
                body=_xssi(
                    {
                        "currentBalance": self.balance,
                        "consumptionRateHourly": self.burn_rate * count,
                        "assignmentsCount": count,
                    }
                ),
            )
        if path == "/tun/m/assignments":
            return HTTPReply(
                status=200,
                body=_xssi({"assignments": list(self.assigned.values())}),
            )
        if path == "/tun/m/assign":
            nbh = params["nbh"][0]
            if method == "GET":
                if nbh in self.assigned:
                    return HTTPReply(status=200, body=_xssi(self.assigned[nbh]))
                return HTTPReply(
                    status=200,
                    body=_xssi(
                        {
                            "acc": params.get("accelerator", ["NONE"])[0],
                            "nbh": nbh,
                            "token": "xsrf-assign-token",
                            "variant": params.get("variant", ["DEFAULT"])[0],
                        }
                    ),
                )
            if method == "POST":
                assert headers.get("X-Goog-Colab-Token") == "xsrf-assign-token"
                if self.refuse_status is not None:
                    return HTTPReply(status=self.refuse_status, body=b"refused")
                accelerator = params.get("accelerator", ["NONE"])[0]
                variant = 1 if params.get("variant", ["DEFAULT"])[0] == "GPU" else 0
                shape = 1 if params.get("shape") == ["hm"] else 0
                record: dict[str, object] = {
                    "accelerator": accelerator,
                    "endpoint": ENDPOINT,
                    "variant": variant,
                    "machineShape": shape,
                    "runtimeProxyInfo": {
                        "token": PROXY_TOKEN,
                        "tokenExpiresInSeconds": 3600,
                        "url": PROXY_URL,
                    },
                }
                self.assigned[nbh] = record
                self._lag_remaining = self.ccu_lag_polls
                if self.lost_create_reply:
                    raise TimeoutError("lost POST reply")
                return HTTPReply(status=200, body=_xssi(record))
        if path.startswith("/tun/m/unassign/"):
            endpoint = path.removeprefix("/tun/m/unassign/")
            if not any(item["endpoint"] == endpoint for item in self.assigned.values()):
                return HTTPReply(status=404, body=b"gone")
            if method == "GET":
                return HTTPReply(status=200, body=_xssi({"token": "xsrf-unassign-token"}))
            if method == "POST":
                assert headers.get("X-Goog-Colab-Token") == "xsrf-unassign-token"
                if not self.delete_pending:
                    for key, value in list(self.assigned.items()):
                        if value["endpoint"] == endpoint:
                            del self.assigned[key]
                return HTTPReply(status=200, body=b"")
        raise AssertionError(f"unexpected request {method} {url}")

    def execute(self, url: str, token: str, kernel_id: str, code: str) -> None:
        self.counts["WS /api/kernels/channels"] += 1
        self.executed.append(code)


def _credentials(*, expired: bool = False) -> ColabCredentials:
    now = datetime.now(UTC)
    return ColabCredentials(
        access_token="initial-token",
        expiry=now - timedelta(minutes=1) if expired else now + timedelta(hours=1),
        client_id="client-id",
        client_secret="client-secret",
        refresh_token="refresh-token",
    )


def _request(session: str = "s1", *, hours: float = 1.0) -> MachineRequest:
    now = datetime.now(UTC)
    return MachineRequest(
        session=session,
        deadline=now + timedelta(hours=hours),
        startup_deadline=now + timedelta(minutes=15),
        cap_usd=Decimal("1.00"),
    )


def _scheduler(
    tmp_path: Path,
    colab: FakeColab,
    storage: Storage,
    *,
    usd_per_unit: Decimal | None = None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    template: MachineTemplate = TEMPLATE,
    max_usd_per_hour: Decimal | None = None,
    delivery_seconds: float | None = None,
    capacity: Capacity | None = None,
) -> Scheduler:
    store = open_store()
    place = Place(
        name="evidence", bucket="journal", prefix="etude/launch", provider="s3", region="us-west-2"
    )
    store.add_storage(place)
    bucket = _bucket(storage)
    api = ColabAPI(_credentials(), send=colab, execute=colab.execute)

    journal = fixture_journal(store, BucketStorage(place, bucket))

    def compose(held: Machine | OnDemand) -> Execution:
        assert isinstance(held, OnDemand)
        return Executor(
            ColabMachines(held.template, api, bucket, place.prefix, issue_join=fixture_join),
            journal,
        )

    service = ProviderService(
        compose,
        stock_image=False,
        startup_seconds=ColabMachines.startup_seconds,
    )
    scheduler = Scheduler(
        store,
        {"colab": service},
        clock=clock,
        stage_sources=stage_archives(store, lambda name: bucket),
    )
    scheduler.set_provider(
        Provider(
            name=template.provider,
            kind="colab",
            registry="",
            storage="evidence",
            usd_per_unit=usd_per_unit,
        )
    )
    scheduler.add_ondemand(
        OnDemand(
            name="colab-l4",
            template=template,
            max_machines=1,
            capacity=capacity,
            max_usd_per_hour=max_usd_per_hour,
            delivery_seconds=delivery_seconds,
        )
    )
    return scheduler


def _bootstrap_env(code: str) -> dict[str, str]:
    line = next(line for line in code.splitlines() if line.startswith("env = "))
    env = ast.literal_eval(line.removeprefix("env = "))
    assert isinstance(env, dict)
    return {str(k): str(v) for k, v in env.items()}


def test_template_resolution_has_no_fabricated_hardware_specs() -> None:
    l4 = resolve_template(MachineTemplate(provider="colab", gpu="l4"))
    assert not isinstance(l4, str)
    assert l4.variant == "GPU" and l4.accelerator == "L4" and not l4.high_mem
    assert isinstance(l4.hardware, GPU)
    assert l4.hardware.min_vcpus is None and l4.hardware.min_memory_gb is None
    assert str(l4.hardware) == "L4"

    t4_high = resolve_template(MachineTemplate(provider="colab", gpu="T4", memory_gb=32))
    assert not isinstance(t4_high, str)
    assert t4_high.high_mem
    assert str(t4_high.hardware) == "High-RAM: T4"

    cpu = resolve_template(MachineTemplate(provider="colab"))
    assert not isinstance(cpu, str)
    assert cpu.variant == "DEFAULT" and isinstance(cpu.hardware, CPU) and cpu.hardware.vcpus is None
    assert str(cpu.hardware) == "colab-standard" and not cpu.needs_compute_units


def test_ondemand_add_and_image_validate_colab_template_immediately(tmp_path: Path) -> None:
    scheduler = _scheduler(tmp_path, FakeColab(), Storage())
    for template, reason in (
        (MachineTemplate(provider="colab", gpu="L4", spot=True), "spot"),
        (MachineTemplate(provider="colab", gpu="H200"), "supported: .*L4.*A100"),
        (MachineTemplate(provider="colab", gpu="L4", gpu_count=2), "one GPU"),
        (MachineTemplate(provider="colab", vcpus=8), "--vcpus"),
        (MachineTemplate(provider="colab", disk_gb=100), "--disk-gb"),
        (MachineTemplate(provider="colab", data_center="us-west-1"), "--data-center"),
    ):
        with pytest.raises(LauncherError, match=reason):
            scheduler.add_ondemand(OnDemand(name="bad", template=template))
    with pytest.raises(LauncherError, match="--image"):
        scheduler.set_ondemand_image(
            "colab-l4",
            Image(requested="img@sha256:" + "0" * 64, resolved="img@sha256:" + "0" * 64),
        )


def test_oauth_token_refresh_and_credential_loading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    colab = FakeColab()
    api = ColabAPI(_credentials(expired=True), send=colab, execute=colab.execute)
    usage = api.ccu_info()
    assert usage.current_balance == 200.0
    assert colab.counts["POST /token"] == 1
    api.ccu_info()
    assert colab.counts["POST /token"] == 1

    # Loads ETUDE_HOME/colab-token.json without env vars or OS keychain prompts.
    home = tmp_path / "etude-home"
    home.mkdir()
    (home / "colab-token.json").write_text(
        json.dumps(
            {
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "home-rtok",
                "token_uri": "https://oauth2.googleapis.com/token",
            }
        )
    )
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.delenv("COLAB_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("COLAB_OAUTH_TOKEN", raising=False)
    monkeypatch.delenv("COLAB_OAUTH_TOKEN_FILE", raising=False)
    assert load_credentials().refresh_token == "home-rtok"

    token_file = tmp_path / "creds.json"
    token_file.write_text(
        json.dumps(
            {
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "file-rtok",
                "token_uri": "https://oauth2.googleapis.com/token",
            }
        )
    )
    monkeypatch.setenv("COLAB_OAUTH_TOKEN_FILE", str(token_file))
    assert load_credentials().refresh_token == "file-rtok"

    monkeypatch.setenv("COLAB_ACCESS_TOKEN", "direct-bearer")
    assert load_credentials().access_token == "direct-bearer"


def test_offer_units_balance_unknown_quote_and_live_provider_updates(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    colab, storage = FakeColab(balance=199.25), Storage()
    scheduler = _scheduler(
        tmp_path,
        colab,
        storage,
        usd_per_unit=Decimal("0.10"),
        max_usd_per_hour=Decimal("0.30"),
    )
    answer = scheduler.availability("colab-l4")
    assert answer.rentable
    assert answer.offer.unit == "cu"
    assert answer.offer.units_per_hour is None
    assert answer.offer.usd_per_unit == Decimal("0.10")
    # Positive conversion with unobserved burn rate is explicitly unknown, never $0/hr.
    assert answer.offer.usd_per_hour is None
    assert answer.offer.balance == Decimal("199.25")
    assert answer.offer.active == 0

    show_availability(answer)
    out = capsys.readouterr().out
    assert "in CU at $0.1/CU (rate observed on assign)" in out
    assert "[199.25 CU balance, 0 active]" in out
    assert "(ceiling $0.30 checked on assign)" in out

    # Quote reports unknown planned cost when usd_per_unit > 0 and rate is observed on assign.
    repo = repository(tmp_path)
    quote = quote_runs(
        scheduler,
        Job(command="true", repo=str(repo), max_hours=1, max_usd=Decimal("2")).runs(1),
        rent="colab-l4",
    )
    assert quote.max_usd is None
    assert quote.machines[0].usd_per_hour is None and quote.machines[0].max_usd is None
    show_quote(quote)
    quoted_out = capsys.readouterr().out
    assert "in CU at $0.1/CU (rate observed on assign)" in quoted_out
    assert "planned rental cost unknown until assign" in quoted_out
    assert "planned first-wave rental cost: unknown until assign; nothing rented" in quoted_out

    # Updating provider usd_per_unit takes effect immediately (no stale _reached cache).
    scheduler.set_provider(
        Provider(
            name="colab", kind="colab", registry="", storage="evidence", usd_per_unit=Decimal("0")
        )
    )
    zeroed = scheduler.availability("colab-l4")
    assert zeroed.offer.usd_per_unit == Decimal("0")
    assert zeroed.offer.usd_per_hour == Decimal("0")
    zero_quote = quote_runs(
        scheduler,
        Job(command="true", repo=str(repo), max_hours=1, max_usd=Decimal("2")).runs(1),
        rent="colab-l4",
    )
    assert zero_quote.max_usd == Decimal("0")


def test_offer_rejects_paid_gpu_without_balance_and_allows_cpu() -> None:
    bucket = _bucket(Storage())
    empty = FakeColab(balance=0.0)
    machines = ColabMachines(
        TEMPLATE,
        ColabAPI(_credentials(), send=empty, execute=empty.execute),
        bucket,
        "etude",
        issue_join=fixture_join,
    )
    offer = machines.offer()
    assert not offer.available and offer.reason and "compute units" in offer.reason
    assert empty.counts["GET /tun/m/ccu-info"] == 1

    cpu_machines = ColabMachines(
        MachineTemplate(provider="colab"),
        ColabAPI(_credentials(), send=empty, execute=empty.execute),
        bucket,
        "etude",
        issue_join=fixture_join,
    )
    cpu_offer = cpu_machines.offer()
    assert cpu_offer.available and cpu_offer.unit == "cu" and cpu_offer.usd_per_hour is None


def test_live_burn_rate_observed_with_lag_and_concurrent_sessions_guarded() -> None:
    bucket = _bucket(Storage())
    colab = FakeColab(burn_rate=1.94)
    colab.ccu_lag_polls = 1  # simulate one stale ccu-info poll right after POST /tun/m/assign
    machines = ColabMachines(
        TEMPLATE,
        ColabAPI(_credentials(), send=colab, execute=colab.execute),
        bucket,
        "etude",
        issue_join=fixture_join,
    )
    alloc = machines.create(_request("s1"))
    assert alloc.unit == "cu"
    assert alloc.units_per_hour == Decimal("1.94")
    assert alloc.usd_per_hour is None
    assert colab.counts["GET /tun/m/ccu-info"] == 3  # 1 before + 1 lagged + 1 updated

    # If a concurrent assignment changes count unexpectedly, ignore noisy delta.
    bucket2 = _bucket(Storage())

    class RacyColab(FakeColab):
        def __call__(
            self, method: str, url: str, body: bytes | None, headers: dict[str, str]
        ) -> HTTPReply:
            if urlsplit(url).path == "/tun/m/assign" and method == "POST":
                self.external_assignments += 1
            return super().__call__(method, url, body, headers)

    racy = RacyColab(burn_rate=1.94)
    machines2 = ColabMachines(
        TEMPLATE,
        ColabAPI(_credentials(), send=racy, execute=racy.execute),
        bucket2,
        "etude",
        issue_join=fixture_join,
    )
    alloc2 = machines2.create(_request("s2"))
    assert alloc2.units_per_hour is None
    assert alloc2.usd_per_hour is None


def test_create_lost_reply_recovers_via_deterministic_nbh_rate_and_bootstraps_once() -> None:
    bucket = _bucket(Storage())
    colab = FakeColab(burn_rate=1.94)
    colab.lost_create_reply = True
    api = ColabAPI(_credentials(), send=colab, execute=colab.execute)
    machines = ColabMachines(TEMPLATE, api, bucket, "etude", issue_join=fixture_join)

    with pytest.raises(ProviderUnavailable):
        machines.create(_request("s1"))

    assert colab.counts["POST /tun/m/assign"] == 1
    assert colab.counts["WS /api/kernels/channels"] == 0

    colab.lost_create_reply = False
    assert machines.find("s1") == ENDPOINT
    assert colab.counts["POST /tun/m/assign"] == 1

    allocation = machines.allocation("s1")
    assert allocation is not None and allocation.id == ENDPOINT
    # Sole active assignment on the account recovers exact CU/hr burn rate.
    assert allocation.units_per_hour == Decimal("1.94")
    assert colab.counts["POST /api/kernels"] == 1
    assert colab.counts["WS /api/kernels/channels"] == 1
    assert len(colab.executed) == 1
    assert "boot-claim" in colab.executed[0]
    assert "etude.launch.provisioner.providers.watchdog" in colab.executed[0]

    machines.allocation("s1")
    assert colab.counts["POST /api/kernels"] == 1
    assert colab.counts["WS /api/kernels/channels"] == 1


def test_colab_recovers_an_admitted_boot_after_its_reply_was_lost() -> None:
    bucket = _bucket(Storage())
    colab = FakeColab(burn_rate=1.94)

    def execute(url: str, token: str, kernel_id: str, code: str) -> None:
        colab.execute(url, token, kernel_id, code)
        raise ProviderUnavailable("fixture lost the kernel's execute reply")

    api = ColabAPI(_credentials(), send=colab, execute=execute)
    machines = ColabMachines(TEMPLATE, api, bucket, "etude", issue_join=fixture_join)
    with pytest.raises(ProviderUnavailable, match="lost the kernel's execute reply"):
        machines.create(_request())

    recovered = ColabMachines(TEMPLATE, api, bucket, "etude", issue_join=lambda *_: None)
    allocation = recovered.allocation("s1")
    assert allocation is not None and allocation.id == ENDPOINT
    assert colab.counts["POST /tun/m/assign"] == 1
    assert colab.counts["POST /api/kernels"] == 1
    assert len(colab.executed) == 1


def test_lost_assignment_reply_checks_recovered_rate_before_bootstrap() -> None:
    colab = FakeColab(burn_rate=2.0)
    colab.lost_create_reply = True
    machines = ColabMachines(
        TEMPLATE,
        ColabAPI(_credentials(), colab, execute=colab.execute),
        _bucket(Storage()),
        "etude",
        issue_join=fixture_join,
    )
    request = _request().model_copy(update={"max_units_per_hour": Decimal("1")})
    with pytest.raises(ProviderUnavailable):
        machines.create(request)
    assert machines.find(request.session) == ENDPOINT
    colab.delete_pending = True
    with pytest.raises(ProviderUnavailable, match="unassign unconfirmed"):
        machines.allocation(request.session)
    colab.delete_pending = False
    assert machines.allocation(request.session) is None
    assert not machines.alive(request.session)
    assert colab.counts["POST /tun/m/assign"] == 1
    assert colab.counts["POST /api/kernels"] == 0


def test_create_refusal_412_and_400_record_no_machine() -> None:
    for status, fragment in (
        (412, "too many active sessions"),
        (400, "entitlement"),
        (503, "no L4 capacity"),
    ):
        bucket = _bucket(Storage())
        colab = FakeColab()
        colab.refuse_status = status
        machines = ColabMachines(
            TEMPLATE,
            ColabAPI(_credentials(), send=colab, execute=colab.execute),
            bucket,
            "etude",
            issue_join=fixture_join,
        )
        with pytest.raises(Refused, match=fragment):
            machines.create(_request(f"s-refused-{status}"))
        assert machines.find(f"s-refused-{status}") is None


def test_end_confirms_absence_and_alive_tracks_assignments() -> None:
    bucket = _bucket(Storage())
    colab = FakeColab()
    opened: list[tuple[str, str, str]] = []
    closed: list[str] = []

    class FakeChannel:
        def __init__(self, url: str, token: str, kernel_id: str) -> None:
            opened.append((url, token, kernel_id))
            self.updates: list[tuple[str, str]] = []

        def update(self, base_url: str, proxy_token: str) -> None:
            self.updates.append((base_url, proxy_token))

        def close(self) -> None:
            closed.append(opened[-1][2])

    kernels = ColabKernels()

    def connect() -> ColabMachines:
        return ColabMachines(
            TEMPLATE,
            ColabAPI(_credentials(), send=colab, execute=colab.execute, watch=FakeChannel),
            bucket,
            "etude",
            kernels=kernels,
            issue_join=fixture_join,
        )

    machines = connect()
    machines.create(_request("s1"))
    assert opened == [(PROXY_URL, PROXY_TOKEN, "fixture-kernel")]
    assert machines.alive("s1") is True
    assert colab.counts["GET /api/kernels"] == 1
    # The next provisioner pass has a new API client and the same live channel.
    machines = connect()
    assert machines.alive("s1") is True
    assert colab.counts["GET /api/kernels"] == 1
    assert len(opened) == 1

    colab.delete_pending = True
    assert machines.end("s1") is None
    assert closed == ["fixture-kernel"]
    assert machines.alive("s1") is True

    # An exited bootstrap cell returns the kernel to idle; alive() detects it immediately.
    colab.kernel_state = "idle"
    kernels.checked_at.clear()
    assert machines.alive("s1") is False
    assert len(closed) == 2

    colab.delete_pending = False
    ended = machines.end("s1")
    assert ended is not None
    assert machines.alive("s1") is False
    raw = bucket.get("etude/sessions/s1/receipt.json")
    assert raw is not None and Receipt.model_validate_json(raw).endpoint == ENDPOINT


def test_websocket_kernel_channel_loopback() -> None:
    connected = threading.Event()
    received_path: list[str] = []

    def kernel(channel: ServerConnection) -> None:
        assert channel.request is not None
        assert channel.request.headers["X-Colab-Runtime-Proxy-Token"] == PROXY_TOKEN
        received_path.append(channel.request.path)
        connected.set()
        channel.send(json.dumps({"msg_type": "stream", "content": {"text": "."}}))
        try:
            channel.recv(timeout=5)
        except Exception:
            pass

    with serve(kernel, "127.0.0.1", 0) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        channel: KernelChannel | None = None
        try:
            port = server.socket.getsockname()[1]
            channel = KernelChannel(f"http://127.0.0.1:{port}", PROXY_TOKEN, "kid-1")
            assert connected.wait(timeout=5)
            channel.update(f"http://127.0.0.1:{port}", "rotated-token")
            channel.close()
            channel._thread.join(timeout=5)
            assert not channel._thread.is_alive()
        finally:
            if channel is not None:
                channel.close()
            server.shutdown()
            thread.join()
    assert received_path and received_path[0].startswith("/api/kernels/kid-1/channels?")


def test_websocket_execute_in_kernel_loopback() -> None:
    received: list[dict[str, object]] = []

    def kernel(channel: ServerConnection) -> None:
        assert channel.request is not None
        assert channel.request.headers["X-Colab-Runtime-Proxy-Token"] == PROXY_TOKEN
        assert channel.request.path.startswith("/api/kernels/kid-1/channels?")
        message = json.loads(channel.recv(timeout=5))
        assert message["header"]["msg_type"] == "execute_request"
        received.append(message["content"])
        channel.ping(b"hi")
        for parent in ("another-request", message["header"]["msg_id"]):
            channel.send(
                json.dumps(
                    {
                        "msg_type": "status",
                        "parent_header": {"msg_id": parent},
                        "content": {"execution_state": "busy"},
                    }
                )
            )

    with serve(kernel, "127.0.0.1", 0) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            port = server.socket.getsockname()[1]
            execute_in_kernel(f"http://127.0.0.1:{port}", PROXY_TOKEN, "kid-1", "print(1)")
        finally:
            server.shutdown()
            thread.join()
    (content,) = received
    assert content["code"] == "print(1)"
    assert content["silent"] is True and content["store_history"] is False


def test_colab_runtime_proxy_refuses_remote_cleartext() -> None:
    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        pytest.fail("refused proxy reached HTTP transport")

    api = ColabAPI(ColabCredentials(access_token="fixture"), send)
    url = "http://runtime.example.test:8080/prefix"
    for request in (api.start_kernel, api.list_kernels):
        with pytest.raises(ProviderUnavailable, match="runtime proxy must use HTTPS"):
            request(url, PROXY_TOKEN)
    with pytest.raises(ProviderUnavailable, match="runtime proxy must use HTTPS"):
        execute_in_kernel(url, PROXY_TOKEN, "kid-1", "print(1)")


def test_colab_scheduler_lifecycle_updates_cap_and_displays_cu_and_usd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "client"))
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(tmp_path, colab, storage, usd_per_unit=Decimal("0.10"))

    availability = scheduler.availability("colab-l4")
    assert availability.rentable and availability.offer.units_per_hour is None
    assert availability.offer.usd_per_hour is None

    repo = repository(tmp_path)
    run_id = submit(
        scheduler,
        Job(
            command='test -f train.sh && echo retained > "$ETUDE_OUTPUT_DIR/ok.txt"',
            repo=str(repo),
            max_hours=5.0,
            # Observed rate is 2.0 CU/hr * $0.10/CU = $0.20/hr -> $0.50 cap trims deadline to 2.5h!
            max_usd=Decimal("0.50"),
        ),
        rent="colab-l4",
        place=True,
    )[0]

    machines = scheduler.machines("colab-l4")
    assert len(machines) == 1
    assert machines[0].image is None
    assert machines[0].provider_id == ENDPOINT
    assert isinstance(machines[0].hardware, GPU) and str(machines[0].hardware) == "L4"

    rental = scheduler.rentals()[0].rental
    assert rental.unit == "cu"
    assert rental.units_per_hour == Decimal("2.0")
    assert rental.usd_per_hour == Decimal("0.200")
    assert rental.cap_usd == Decimal("0.50")

    # Attempt limit AND VM watchdog deadline both reflect the observed 2.5h budget window.
    (attempt,) = scheduler.attempts(run_id)
    assert attempt.limit_seconds == 9000
    assert attempt.limit_kind == "over_budget"

    show_machines(scheduler.machine_statuses(ended=False))
    listed = capsys.readouterr().out
    assert machines[0].name in listed and "CU (" in listed and "L4" in listed

    assert len(colab.executed) == 1
    env = _bootstrap_env(colab.executed[0])
    vm_deadline = datetime.fromisoformat(env["ETUDE_DEADLINE"])
    assert abs((vm_deadline - rental.deadline).total_seconds()) < 1.0
    errors: list[Exception] = []

    def worker() -> None:
        try:
            drive_courier(
                _colab_journal(scheduler, env["ETUDE_SESSION"]), tmp_path / "colab-vm", env, storage
            )
        except Exception as error:
            errors.append(error)

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    try:
        statuses = scheduler.wait(run_id, every=0.05, timeout=20)
        assert not errors
        assert statuses[0].outcome == "succeeded"
        assert statuses[0].unit == "cu" and statuses[0].units is not None
        assert "CU (" in str(statuses[0])
        assert released(scheduler, run_id).rental_ended
        assert not colab.assigned
        assert scheduler.machines("colab-l4")[0].deleted_at is not None
        assert colab.counts["POST /tun/m/assign"] == 1
        assert colab.counts[f"POST /tun/m/unassign/{ENDPOINT}"] == 1
        key = f"etude/launch/{run_id}/attempts/{attempt.id}/ok.txt"
        assert storage.objects[key] == b"retained\n"
    finally:
        thread.join(timeout=10)
        assert not thread.is_alive()


@pytest.mark.parametrize(
    ("lost_reply", "hours", "outcome"),
    [
        (False, 5.0, "over_budget"),
        (True, 5.0, "over_budget"),
        (False, 1.0, "out_of_time"),
        (False, None, "over_budget"),
    ],
)
def test_colab_records_the_limit_that_ended_the_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lost_reply: bool,
    hours: float | None,
    outcome: Outcome,
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "client"))
    now = datetime.now(UTC)
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(
        tmp_path,
        colab,
        storage,
        clock=lambda: now,
        usd_per_unit=Decimal("0.10"),
        delivery_seconds=120,
    )
    job = Job(
        command="train",
        repo=str(repository(tmp_path)),
        max_hours=hours,
        max_usd=Decimal("0.50"),
        max_attempts=2,
    )
    colab.lost_create_reply = lost_reply
    (run,) = submit(scheduler, job, rent="colab-l4")
    scheduler.tick()
    if lost_reply:
        assert not colab.executed
        colab.lost_create_reply = False
        scheduler.tick()  # find the assignment whose create reply was lost
    scheduler.tick()  # deliver the priced work through the outbox

    (attempt,) = scheduler.attempts(run)
    (cost,) = scheduler.rentals()
    (code,) = colab.executed
    environment = _bootstrap_env(code)
    packet_deadline = datetime.fromisoformat(environment["ETUDE_DEADLINE"]) - timedelta(seconds=120)
    outbox = dispatch(_colab_journal(scheduler, attempt.session), attempt.session)
    assert not outbox.packet.work
    home = tmp_path / "vm" / "sessions" / attempt.session
    for folder in ("stop", "work"):
        (home / folder).mkdir(parents=True)
    assert outbox.storage is not None
    courier = Courier(home, outbox.storage.runs, storage)
    courier.apply(outbox)
    work = Work.model_validate_json((home / "work" / f"{attempt.id}.json").read_text())
    assert work.limit_seconds == attempt.limit_seconds == (3600 if hours == 1 else 9000)

    now += timedelta(seconds=60)  # provisioning consumes part of the rental before work starts
    expected = min(packet_deadline, now + timedelta(seconds=work.limit_seconds))

    def reach_deadline(
        *_args: object, deadline: datetime | None, **_kwargs: object
    ) -> worker_attempts.Exit:
        nonlocal now
        assert deadline is not None and deadline == expected
        now = deadline
        return worker_attempts.Exit(code=-15, stopped="deadline")

    monkeypatch.setattr(worker_attempts, "_now", lambda: now)
    monkeypatch.setattr(worker_attempts, "_execute", reach_deadline)
    packet = outbox.packet.model_copy(update={"deadline": packet_deadline})
    worker_attempts._attempt(home, packet, work)
    courier.carry_out()
    report = read_progress(home / "attempts" / attempt.id, require_delivered=True)
    report_session(
        _colab_journal(scheduler, attempt.session)._db,
        attempt.session,
        SessionReport(
            observation=Observation(alive=True, progress=(report,)),
            started=True,
        ),
    )
    scheduler.tick()

    (finished,) = scheduler.attempts(run)
    assert (finished.outcome, finished.cause, finished.finished_at) == (outcome, None, expected)
    status = scheduler.read(run)
    assert (status.outcome, status.attempts) == (outcome, 1)
    now = cost.rental.deadline
    scheduler.tick()
    assert scheduler.read(run).rental_ended
    assert colab.counts["POST /tun/m/assign"] == 1
    assert colab.counts[f"POST /tun/m/unassign/{ENDPOINT}"] == 1


def _colab_journal(scheduler: Scheduler, session: str) -> PostgresJournal:
    service = scheduler._service(scheduler.session(session))
    assert isinstance(service, Executor) and isinstance(service.journal, PostgresJournal)
    return service.journal


def _finish_colab_job(
    scheduler: Scheduler,
    attempt: RunAttempt,
    started_at: datetime,
    finished_at: datetime,
    outcome: Outcome,
) -> None:
    report = Finished(
        finished_at=finished_at,
        outcome=outcome,
        cause=None,
        clocks={},
        outputs=(),
        exit_code=0 if outcome == "succeeded" else -15,
    ).progress(attempt.id, started_at)
    report_session(
        _colab_journal(scheduler, attempt.session)._db,
        attempt.session,
        SessionReport(
            observation=Observation(alive=True, progress=(report,)),
            started=True,
        ),
    )


def test_colab_without_job_hours_reuses_the_same_rental(tmp_path: Path) -> None:
    began = now = datetime.now(UTC)
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(tmp_path, colab, storage, clock=lambda: now)
    job = Job(command="true", repo=str(repository(tmp_path)), max_usd=Decimal("1.00"))
    (quoted,) = quote_runs(scheduler, job.runs(), rent="colab-l4").machines
    assert quoted.machine is None and quoted.max_usd == 0
    assert colab.counts["POST /tun/m/assign"] == 0
    (first,) = submit(scheduler, job, rent="colab-l4", place=True)
    (attempt,) = scheduler.attempts(first)
    (cost,) = scheduler.rentals()
    assert cost.rental.deadline == began + timedelta(seconds=GRANT_LIMIT)
    assert attempt.limit_seconds == GRANT_LIMIT

    now += timedelta(hours=1)
    _finish_colab_job(scheduler, attempt, began, now, "succeeded")
    (second,) = submit(scheduler, job, rent="colab-l4")
    scheduler.tick()
    (next_attempt,) = scheduler.attempts(second)
    assert next_attempt.session == attempt.session
    assert next_attempt.limit_seconds == GRANT_LIMIT - 3600

    second_started = now
    now += timedelta(minutes=10)
    _finish_colab_job(scheduler, next_attempt, second_started, now, "succeeded")
    scheduler.tick()
    prefix = f"etude/launch/sessions/{attempt.session}/"
    journal = _colab_journal(scheduler, attempt.session)
    assert dispatch(journal, attempt.session).finish
    storage.objects[prefix + "out/bootstrap.log"] = (
        f"{now.isoformat()} bootstrap: [producer closed]\n".encode()
    )
    report_session(
        journal._db,
        attempt.session,
        SessionReport(
            observation=Observation(alive=False, progress=()),
            started=True,
            ended_at=now,
        ),
    )
    scheduler.tick()
    assert scheduler.read(first).outcome == scheduler.read(second).outcome == "succeeded"
    assert scheduler.read(second).rental_ended
    assert colab.counts["POST /tun/m/assign"] == 1
    assert colab.counts[f"POST /tun/m/unassign/{ENDPOINT}"] == 1


def test_colab_recovers_the_rate_before_giving_its_free_capacity_to_a_queued_job(
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(
        tmp_path,
        colab,
        storage,
        clock=lambda: now,
        usd_per_unit=Decimal("0.10"),
        capacity=Capacity(vcpus=2),
    )
    repo = str(repository(tmp_path))
    colab.lost_create_reply = True
    (first,) = submit(
        scheduler,
        Job(command="true", repo=repo, resources=Resources(vcpus=1), max_usd=Decimal("0.50")),
        rent="colab-l4",
    )
    scheduler.tick()
    assert not colab.executed

    (second,) = submit(
        scheduler,
        Job(command="true", repo=repo, resources=Resources(vcpus=1), max_usd=Decimal("0.10")),
        rent="colab-l4",
    )
    colab.lost_create_reply = False
    scheduler.tick()

    (reserved,) = scheduler.attempts(first)
    (added,) = scheduler.attempts(second)
    assert added.session == reserved.session
    assert (reserved.limit_seconds, reserved.limit_kind) == (9000, "over_budget")
    assert (added.limit_seconds, added.limit_kind) == (3600, "over_budget")
    assert colab.counts["POST /tun/m/assign"] == 1


@pytest.mark.parametrize("kept", [False, True], ids=["grant", "hold"])
def test_colab_without_job_hours_retries_after_the_rental_deadline(
    tmp_path: Path, kept: bool
) -> None:
    began = now = datetime.now(UTC)
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(tmp_path, colab, storage, clock=lambda: now)
    if kept:
        scheduler.rent("colab-l4", 2)
    (run,) = submit(
        scheduler,
        Job(command="true", repo=str(repository(tmp_path)), max_usd=Decimal("1"), max_attempts=2),
        rent="colab-l4",
    )
    scheduler.tick()
    (attempt,) = scheduler.attempts(run)
    (cost,) = scheduler.rentals()
    window = 7200 if kept else GRANT_LIMIT
    assert cost.rental.deadline == began + timedelta(seconds=window)
    assert attempt.limit_seconds == window

    now = cost.rental.deadline
    _finish_colab_job(scheduler, attempt, began, now, "out_of_time")
    scheduler.tick()
    first, retry = scheduler.attempts(run)
    assert (first.outcome, first.cause) == ("lost", "machine_lost")
    assert retry.session != first.session and retry.limit_seconds == GRANT_LIMIT
    assert any("rental deadline reached" in d.message for d in scheduler.diagnostics(run=run))

    retry_started = now
    now += timedelta(seconds=GRANT_LIMIT)
    _finish_colab_job(scheduler, retry, retry_started, now, "out_of_time")
    scheduler.tick()
    status = scheduler.read(run)
    assert (status.phase, status.outcome, status.attempts) == ("done", "lost", 2)
    assert colab.counts["POST /tun/m/assign"] == 2


def test_colab_quotes_and_launches_without_job_hours_on_a_priced_hold(tmp_path: Path) -> None:
    colab = FakeColab(burn_rate=2.0)
    scheduler = _scheduler(
        tmp_path,
        colab,
        Storage(),
        usd_per_unit=Decimal("0.10"),
        template=MachineTemplate(provider="my-colab", gpu="L4"),
    )
    with pytest.raises(LauncherError, match="needs max_usd"):
        submit(scheduler, Job(command="true"), rent="colab-l4")
    machine = scheduler.rent("colab-l4", 2)
    job = Job(command="true", repo=str(repository(tmp_path)), max_usd=Decimal("0.10"))

    quote = quote_runs(scheduler, job.runs(), rent="colab-l4")
    (quoted,) = quote.machines
    assert quoted.machine == machine and quoted.max_usd == Decimal("0.10")
    (run,) = submit(scheduler, job, rent="colab-l4", place=True)
    (attempt,) = scheduler.attempts(run)
    assert (attempt.machine, attempt.limit_seconds, attempt.limit_kind) == (
        machine,
        1800,
        "over_budget",
    )
    assert colab.counts["POST /tun/m/assign"] == 1


def test_colab_manual_rent_respects_max_usd_and_terminate(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(tmp_path, colab, storage, usd_per_unit=Decimal("0.10"))
    # 2.0 CU/hr * $0.10/CU = $0.20/hr; --max-usd 0.20 trims a 2h request to 1h before boot.
    before = datetime.now(UTC)
    machine_name = scheduler.rent("colab-l4", hours=2.0, max_usd=Decimal("0.20"))
    (cost,) = scheduler.rentals()
    assert cost.rental.cap_usd == Decimal("0.20")
    assert cost.rental.usd_per_hour == Decimal("0.200")
    assert 3500 <= (cost.rental.deadline - before).total_seconds() <= 3700
    env = _bootstrap_env(colab.executed[0])
    vm_deadline = datetime.fromisoformat(env["ETUDE_DEADLINE"])
    assert abs((vm_deadline - cost.rental.deadline).total_seconds()) < 1.0

    show_machines(scheduler.machine_statuses(ended=False))
    out = capsys.readouterr().out
    assert machine_name in out and "L4" in out and "CU (" in out
    assert colab.counts["POST /tun/m/assign"] == 1

    store = scheduler._store
    assert isinstance(store, PostgresLauncherStore)
    store.request_terminate(machine_name, scheduler.now())
    scheduler.tick()
    assert store.machine(machine_name).deleted_at is not None
    assert not colab.assigned
    assert colab.counts[f"POST /tun/m/unassign/{ENDPOINT}"] == 1


def test_colab_ceiling_exceeded_unassigns_before_booting_kernel(tmp_path: Path) -> None:
    colab, storage = FakeColab(burn_rate=1.94), Storage()
    scheduler = _scheduler(
        tmp_path,
        colab,
        storage,
        usd_per_unit=Decimal("0.10"),
        max_usd_per_hour=Decimal("0.15"),  # 1.94 * 0.10 = $0.194/hr > $0.15/hr
    )
    repo = repository(tmp_path)
    (run,) = submit(
        scheduler,
        Job(command="true", repo=str(repo), max_hours=1.0, max_usd=Decimal("1.00")),
        rent="colab-l4",
        place=True,
    )
    assert "exceeds ceiling" in str(scheduler.read(run))
    # Runtime unassigned immediately; no kernel started; zero endpoints held.
    assert not colab.assigned
    assert colab.counts["POST /tun/m/assign"] == 1
    assert colab.counts[f"POST /tun/m/unassign/{ENDPOINT}"] == 1
    assert colab.counts["POST /api/kernels"] == 0
    assert colab.counts["WS /api/kernels/channels"] == 0


def test_colab_multi_attempt_sums_cu_and_marks_estimated_at_zero_usd(tmp_path: Path) -> None:
    # Start 30m before wall clock so ColabMachines.end() (wall UTC) lands 30m after attempt 1's claim.
    now = [datetime.now(UTC) - timedelta(minutes=30)]
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(tmp_path, colab, storage, usd_per_unit=Decimal(0), clock=lambda: now[0])

    repo = repository(tmp_path)
    (run_id,) = submit(
        scheduler,
        Job(command="true", repo=str(repo), max_hours=2.0, max_usd=Decimal("1.00"), max_attempts=2),
        rent="colab-l4",
        place=True,
    )
    (first,) = scheduler.attempts(run_id)
    report_session(
        _colab_journal(scheduler, first.session)._db,
        first.session,
        SessionReport(
            observation=Observation(
                alive=True, progress=(Progress.running(first.id, now[0], RunProgress()),)
            ),
            started=True,
        ),
    )
    scheduler.tick()
    # Attempt 1 runs for 30 minutes (1.00 CU), then Colab reclaims the runtime.
    now[0] += timedelta(minutes=30)
    colab.assigned.clear()
    scheduler.tick()
    first, second = scheduler.attempts(run_id)
    assert (first.outcome, first.cause) == ("lost", "machine_lost")
    assert first.machine != second.machine
    assert colab.counts["POST /tun/m/assign"] == 2
    # Attempt 2 is assigned on a fresh runtime and runs for 15 minutes (0.50 CU).
    now[0] += timedelta(minutes=15)
    status = scheduler.read(run_id)
    assert status.unit == "cu"
    assert status.units is not None and abs(status.units - Decimal("1.50")) < Decimal("0.01")
    assert status.usd == Decimal("0")
    assert status.estimated is True
    assert "~1.50 CU ($0.00)" in str(status)


def test_kernel_bootstrap_code_is_valid_python() -> None:
    code = _kernel_bootstrap_code(Boot(env={"ETUDE_SESSION": "s1"}, code="print('hi')"))
    compile(code, "<colab-bootstrap>", "exec")
    assert "boot-claim" in code and "start_new_session=True" in code


def test_unobserved_burn_rate_reports_unobserved_instead_of_zero_usd(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    class RacyColab(FakeColab):
        def __call__(
            self, method: str, url: str, body: bytes | None, headers: dict[str, str]
        ) -> HTTPReply:
            if urlsplit(url).path == "/tun/m/assign" and method == "POST":
                self.external_assignments += 1
            return super().__call__(method, url, body, headers)

    colab = RacyColab(burn_rate=2.0)
    scheduler = _scheduler(tmp_path, colab, Storage(), usd_per_unit=Decimal("0.10"))
    repo = repository(tmp_path)
    (run_id,) = submit(
        scheduler,
        Job(command="true", repo=str(repo), max_usd=Decimal("1.00")),
        rent="colab-l4",
        place=True,
    )
    status = scheduler.read(run_id)
    assert status.unit == "cu" and status.units is None and status.estimated is True
    assert "CU rate unobserved: max_usd not enforced" in str(status)
    (attempt,) = scheduler.attempts(run_id)
    (cost,) = scheduler.rentals()
    assert attempt.limit_seconds == GRANT_LIMIT
    assert (
        cost.rental.deadline - scheduler.session(attempt.session).planned_at
    ).total_seconds() == GRANT_LIMIT
    show_machines(scheduler.machine_statuses(ended=False))
    assert "CU rate unobserved" in capsys.readouterr().out


def test_queued_ceiling_refusal_backs_off_fifteen_minutes_and_formats_limit(
    tmp_path: Path,
) -> None:
    now = [datetime.now(UTC)]
    colab = FakeColab(burn_rate=2.0)
    # 0.15 / 0.09 = 1.6666... -> formats cleanly to 1.6667 CU/hour, not 28 digits.
    scheduler = _scheduler(
        tmp_path,
        colab,
        Storage(),
        usd_per_unit=Decimal("0.09"),
        max_usd_per_hour=Decimal("0.15"),
        clock=lambda: now[0],
    )
    repo = repository(tmp_path)
    (run_id,) = submit(
        scheduler,
        Job(command="true", repo=str(repo), max_hours=1.0, max_usd=Decimal("1.00")),
        rent="colab-l4",
    )
    scheduler.tick()
    assert colab.counts["POST /tun/m/assign"] == 1
    assert colab.counts[f"POST /tun/m/unassign/{ENDPOINT}"] == 1
    reason = scheduler.read(run_id).reason or ""
    assert "1.6667 CU/hour" in reason and "1.66666666" not in reason

    # Still paused after 2 minutes (no 60-second VM churn).
    now[0] += timedelta(minutes=2)
    scheduler.tick()
    assert colab.counts["POST /tun/m/assign"] == 1

    # Retries after the 15-minute ceiling pause.
    now[0] += timedelta(minutes=14)
    scheduler.tick()
    assert colab.counts["POST /tun/m/assign"] == 2


def test_courier_bounds_packet_deadline_by_trimmed_etude_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "client"))
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(
        tmp_path,
        colab,
        storage,
        usd_per_unit=Decimal("0.10"),
        delivery_seconds=120,
    )
    repo = repository(tmp_path)
    run_id = submit(
        scheduler,
        Job(command="true", repo=str(repo), max_hours=5.0, max_usd=Decimal("0.50")),
        rent="colab-l4",
        place=True,
    )[0]
    env = _bootstrap_env(colab.executed[0])
    vm_deadline = datetime.fromisoformat(env["ETUDE_DEADLINE"])
    monkeypatch.setenv("ETUDE_DEADLINE", env["ETUDE_DEADLINE"])
    monkeypatch.setenv("ETUDE_SESSION", env["ETUDE_SESSION"])
    vm_root = tmp_path / "colab-vm"

    def worker() -> None:
        drive_courier(_colab_journal(scheduler, env["ETUDE_SESSION"]), vm_root, env, storage)

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    try:
        statuses = scheduler.wait(run_id, every=0.05, timeout=20)
        assert statuses[0].outcome == "succeeded"
    finally:
        thread.join(timeout=10)
        assert not thread.is_alive()

    written = json.loads((vm_root / "sessions" / env["ETUDE_SESSION"] / "packet.json").read_text())
    packet_deadline = datetime.fromisoformat(written["deadline"])
    # packet.json deadline must be bounded by trimmed ETUDE_DEADLINE - delivery_seconds (120s).
    assert abs((vm_deadline - packet_deadline).total_seconds() - 120.0) < 1.0


def test_colab_reprices_pending_runs_at_their_weighted_rates(tmp_path: Path) -> None:
    colab, storage = FakeColab(burn_rate=2.0), Storage()
    scheduler = _scheduler(
        tmp_path, colab, storage, usd_per_unit=Decimal("0.10"), capacity=Capacity(vcpus=4)
    )
    job = Job(
        command="true",
        repo=str(repository(tmp_path)),
        max_hours=4,
        max_usd=Decimal("0.20"),
        resources=Resources(vcpus=3),
    )
    light = job.model_copy(update={"resources": Resources(vcpus=1)})
    heavy_run, light_run = submit(
        scheduler, [*job.runs(1), *light.runs(2)], rent="colab-l4", place=True
    )
    (heavy,) = scheduler.attempts(heavy_run)
    (light_attempt,) = scheduler.attempts(light_run)
    assert heavy.session == light_attempt.session
    # $0.20 at $0.15/hour buys 80 minutes, at $0.05/hour buys four hours.
    assert (heavy.limit_seconds, heavy.limit_kind) == (4800, "over_budget")
    assert (light_attempt.limit_seconds, light_attempt.limit_kind) == (14400, "out_of_time")
    assert colab.counts["POST /tun/m/assign"] == 1
