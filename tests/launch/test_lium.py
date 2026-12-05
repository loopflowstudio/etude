"""Controlled Lium inventory, rental recovery, timers, accounting and effect counts."""

from __future__ import annotations

import io
import json
import shlex
import shutil
import threading
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

import pytest

from etude.aws import Keys
from etude.cli import main
from etude.errors import LauncherError
from etude.launch import cli, database
from etude.launch.client import _open
from etude.launch.database import Database, launcher_file, migrations, open_home, upgrade
from etude.launch.errors import ProviderUnavailable, Refused
from etude.launch.executor import Executor, ProviderService
from etude.launch.listing import show_machines
from etude.launch.provisioner.machines import MachineRequest
from etude.launch.provisioner.providers import bootstrap as bootstrap_module
from etude.launch.provisioner.providers.bootstrap import guard
from etude.launch.provisioner.providers.lium.api import Create, LiumAPI, Pod
from etude.launch.provisioner.providers.lium.machines import _START, LiumMachines, Receipt
from etude.launch.provisioner.providers.startup import Boot
from etude.launch.provisioner.providers.watchdog import Watchdog
from etude.launch.provisioner.providers.watchdog import main as pod_main
from etude.launch.records import GPU, BootstrapLinks, MachineTemplate, OnDemand, Provider
from etude.launch.records import Storage as Place
from etude.launch.scheduler.loop import Scheduler
from etude.launch.storage.bucket import BucketJournal
from etude.launch.worker.courier import run as run_courier
from etude.s3 import Bucket
from etude.spec import Job
from etude.transport import HTTPReply
from tests.launch.counting import query_plan
from tests.launch.fake import claimed_session, open_database
from tests.launch.test_runpod_machines import Storage, released, repository, until

NODE = "89044090-3d31-4c5a-a388-0d0a30aef107"
POD = "34044090-3d31-4c5a-a388-0d0a30aef107"
TEMPLATE = MachineTemplate(provider="lium", gpu="RTX 5090", gpu_count=2)


class Marketplace:
    def __init__(self) -> None:
        self.nodes: list[dict[str, object]] = [
            {
                "id": NODE,
                "gpu_model": "RTX 5090",
                "gpu_count": 8,
                "available_gpu_count": 4,
                "available_now": True,
                "min_rentable_gpu_count": 1,
                "price_per_gpu_hour": 0.75,
                "tier": "secure",
                "country_code": "US",
                "cpu_count": 128,
                "ram_gb": 512,
            }
        ]
        self.quote: dict[str, object] = {
            "executor_id": NODE,
            "gpu_count": 2,
            "hours": 1,
            "price_per_hour": 1.5,
            "total_usd": 1.5,
            "allocation": {
                "cpu_count": 32,
                "ram_gb": 126,
                "local_volume_gb": 100,
                "storage_gb": 50,
                "share": 0.25,
            },
            "lines": [
                {"item": "compute", "quantity": 1, "amount_usd": 1.5},
                {"item": "volume", "quantity": 0, "amount_usd": 0},
                {"item": "backup", "quantity": 0, "amount_usd": 0},
                {"item": "egress", "quantity": 0, "amount_usd": None},
            ],
        }
        self.quotes = {NODE: self.quote}
        self.pod: dict[str, object] | None = None
        self.created: Create | None = None
        self.counts: Counter[str] = Counter()
        self.lost_reply = False
        self.invalid_facts = False
        self.visible = True
        self.acknowledge_timer = True
        self.delete_pending = False
        self.statement: dict[str, object] | None = None

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        path = urlsplit(url).path.removeprefix("/api/")
        self.counts[f"{method} {path}"] += 1
        reply: object
        if path == "public/v1/nodes":
            reply = {
                "nodes": self.nodes,
                "count": len(self.nodes),
                "generated_at": datetime.now(UTC).isoformat(),
            }
        elif path.startswith("executors/") and path.endswith("/quote"):
            reply = self.quotes[path.split("/")[1]]
        elif path == f"executors/{NODE}/rent":
            assert body is not None
            self.created = Create.model_validate_json(body)
            self.pod = {
                "id": POD,
                "executor_id": NODE,
                "pod_name": self.created.pod_name,
                "status": "PENDING",
                "created_at": datetime.now(UTC).replace(tzinfo=None).isoformat(),
                "price": 1.5,
                "gpu_count": "2",
                "ssh_connect_cmd": "",
                "removal_scheduled_at": None,
            }
            if self.invalid_facts:
                self.pod["created_at"] = "unreadable"
            if self.lost_reply:
                raise OSError("fixture lost create reply")
            reply = {"pod_id": POD}
        elif path == "pods":
            reply = [self.pod] if self.pod and self.visible else []
        elif path == f"pods/{POD}/schedule-removal":
            assert self.pod is not None and body is not None
            if self.acknowledge_timer:
                self.pod["removal_scheduled_at"] = (
                    datetime.fromisoformat(json.loads(body)["removal_scheduled_at"])
                    .replace(tzinfo=None)
                    .isoformat()
                )
            reply = {}
        elif path == f"pods/{POD}/statement":
            if self.statement is None:
                return HTTPReply(404, b"")
            reply = self.statement
        elif path == f"pods/{POD}":
            if method == "DELETE":
                if not self.delete_pending:
                    self.pod = None
                reply = {}
            elif self.pod is None or not self.visible:
                return HTTPReply(404, b"")
            else:
                reply = self.pod
        else:
            raise AssertionError(f"unhandled fixture path: {method} {path}")
        return HTTPReply(200, json.dumps(reply).encode())


def machines(market: Marketplace, storage: Storage) -> LiumMachines:
    bucket = Bucket(
        "journal", "us-west-2", Keys(access_key="fixture", secret_key="fixture"), storage
    )
    return LiumMachines(TEMPLATE, LiumAPI("fixture-account-key", market), bucket, "test")


def request() -> MachineRequest:
    return MachineRequest(
        session="session",
        deadline=datetime.now(UTC) + timedelta(minutes=5),
        cap_usd=Decimal("1.52"),
        bootstrap=BootstrapLinks(
            url="https://fixture/bootstrap",
            log_url="https://fixture/log",
            worker_log_url="https://fixture/worker",
        ),
    )


@pytest.fixture(autouse=True)
def public_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LIUM_SSH_PUBLIC_KEY", "ssh-ed25519 Zml4dHVyZQ==")


def test_quote_counts_gpus_and_only_allocated_resources() -> None:
    market = Marketplace()
    allocation = market.quote["allocation"]
    assert isinstance(allocation, dict)
    del allocation["share"]
    offer = machines(market, Storage()).offer()
    assert offer.available and offer.usd_per_hour == Decimal("1.52")
    assert isinstance(offer.hardware, GPU)
    assert offer.hardware.count == 2
    assert offer.hardware.min_vcpus == 32 and offer.hardware.min_memory_gb == 126
    assert market.counts == {"GET public/v1/nodes": 1, f"GET executors/{NODE}/quote": 1}


def test_offer_skips_small_disk_then_stops_at_cheapest_fit() -> None:
    market = Marketplace()
    cheap = "09044090-3d31-4c5a-a388-0d0a30aef107"
    expensive = "99044090-3d31-4c5a-a388-0d0a30aef107"
    node = market.nodes[0]
    market.nodes = [
        {**node, "id": expensive, "price_per_gpu_hour": 1},
        {**node, "disk_free_gb": 200},
        {**node, "id": cheap, "disk_free_gb": 150},
    ]
    shared = {
        "cpu_count": 32,
        "ram_gb": 126,
        "local_volume_gb": None,
        "storage_gb": None,
        "share": 0.25,
    }
    market.quote["allocation"] = shared
    market.quotes[cheap] = {**market.quote, "executor_id": cheap}
    offer = LiumAPI("fixture", market).offer(TEMPLATE.model_copy(update={"disk_gb": 50}))
    assert offer is not None
    assert str(offer.node.id) == NODE
    assert offer.hardware.disk_gb is None
    assert market.counts == {
        "GET public/v1/nodes": 1,
        f"GET executors/{cheap}/quote": 1,
        f"GET executors/{NODE}/quote": 1,
    }


@pytest.mark.parametrize("field", ["local_volume_gb", "storage_gb", "share"])
def test_quote_diagnoses_invalid_allocation_fields_without_values(field: str) -> None:
    market = Marketplace()
    allocation = {
        "cpu_count": 32,
        "ram_gb": 126,
        "local_volume_gb": None,
        "storage_gb": None,
        "share": 0.25,
    }
    market.quote["allocation"] = {**allocation, field: "private provider data"}
    with pytest.raises(ProviderUnavailable, match=rf"allocation\.{field}$") as error:
        machines(market, Storage()).offer()
    assert "private provider data" not in str(error.value)
    del allocation[field]
    market.quote["allocation"] = allocation
    with pytest.raises(ProviderUnavailable, match=rf"allocation\.{field}$"):
        machines(market, Storage()).offer()


def test_spot_template_quotes_only_spot_nodes() -> None:
    market = Marketplace()
    api = LiumAPI("fixture", market)
    spot = TEMPLATE.model_copy(update={"spot": True})
    assert api.offer(spot) is None
    market.nodes[0]["tier"] = "spot"
    offer = api.offer(spot)
    assert offer is not None
    assert offer.node.tier == "spot" and offer.price == Decimal("1.52")
    assert market.counts == {"GET public/v1/nodes": 2, f"GET executors/{NODE}/quote": 1}


@pytest.mark.parametrize(
    "change",
    [
        {"tier": "spot"},
        {"available_gpu_count": 1},
        {"min_rentable_gpu_count": 4},
        {"available_now": False},
    ],
)
def test_explicitly_unavailable_inventory_is_empty(change: dict[str, object]) -> None:
    market = Marketplace()
    market.nodes[0].update(change)
    assert not machines(market, Storage()).offer().available
    assert market.counts == {"GET public/v1/nodes": 1}


@pytest.mark.parametrize(
    "field", ["tier", "gpu_model", "available_gpu_count", "price_per_gpu_hour"]
)
def test_unknown_inventory_is_not_empty_stock(field: str) -> None:
    market = Marketplace()
    market.nodes[0].pop(field)
    with pytest.raises(ProviderUnavailable, match=rf"nodes\.0\.{field}$"):
        machines(market, Storage()).offer()


def test_missing_allocation_and_unquoted_storage_are_unknown() -> None:
    market = Marketplace()
    market.quote["allocation"] = None
    with pytest.raises(ProviderUnavailable, match=r": allocation$"):
        machines(market, Storage()).offer()
    market = Marketplace()
    market.quote["total_usd"] = 2
    with pytest.raises(ProviderUnavailable):
        machines(market, Storage()).offer()


def test_pod_inventory_diagnoses_bad_identity_without_values() -> None:
    market = Marketplace()
    market.pod = {"id": "private provider data", "pod_name": "etude-session"}
    with pytest.raises(ProviderUnavailable, match=r"pod inventory is unreadable: 0\.id$") as error:
        LiumAPI("fixture", market).named("etude-session")
    assert "private provider data" not in str(error.value)


def test_create_revalidates_price_and_reserves_whole_hour() -> None:
    market, storage = Marketplace(), Storage()
    machine = machines(market, storage)
    machine.offer()
    market.nodes[0]["price_per_gpu_hour"] = 1
    market.quote.update(price_per_hour=2, total_usd=2)
    market.quote["lines"] = [
        {"item": "compute", "quantity": 1, "amount_usd": 2},
        {"item": "volume", "quantity": 0, "amount_usd": 0},
        {"item": "backup", "quantity": 0, "amount_usd": 0},
        {"item": "egress", "quantity": 0, "amount_usd": None},
    ]
    with pytest.raises(Refused, match="budget"):
        machine.create(request())
    assert market.created is None
    assert market.counts == {"GET public/v1/nodes": 2, f"GET executors/{NODE}/quote": 2}


@pytest.mark.parametrize(
    "key", ["", "ssh-rsa Zml4dHVyZQ==", "ssh-ed25519 Zml4dHVyZQ==\nssh-ed25519 YW5vdGhlcg=="]
)
def test_invalid_key_is_refused_before_writing_intent_or_renting(
    monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    monkeypatch.setenv("LIUM_SSH_PUBLIC_KEY", key)
    market, storage = Marketplace(), Storage()
    with pytest.raises(
        Refused,
        match="LIUM_SSH_PUBLIC_KEY must be one ssh-ed25519 or ecdsa-sha2 public key; "
        "ssh-rsa is not accepted",
    ):
        machines(market, storage).create(request())
    assert not storage.objects and not market.counts


def test_create_acknowledges_timer_and_keeps_secrets_off_provider() -> None:
    market, storage = Marketplace(), Storage()
    wanted = request()
    allocation = machines(market, storage).create(wanted)
    assert allocation.id == POD and allocation.hardware is not None
    assert allocation.created_at.tzinfo is UTC
    assert market.created is not None and market.pod is not None
    assert market.created.termination_hours == 1 and not market.created.enable_backups
    assert wanted.deadline is not None
    assert Pod.model_validate(market.pod).removal_scheduled_at == wanted.deadline
    assert "bootstrap" not in market.created.model_dump_json()
    assert "fixture-account-key" not in b"".join(storage.objects.values()).decode(errors="ignore")
    assert market.counts == {
        "GET public/v1/nodes": 1,
        f"GET executors/{NODE}/quote": 1,
        f"POST executors/{NODE}/rent": 1,
        f"GET pods/{POD}": 2,
        f"POST pods/{POD}/schedule-removal": 1,
    }


def test_lost_create_recovers_without_second_paid_request() -> None:
    market, storage = Marketplace(), Storage()
    market.lost_reply = True
    with pytest.raises(ProviderUnavailable):
        machines(market, storage).create(request())
    key = "test/sessions/session/intent.json"
    intent = json.loads(storage.objects[key])
    # Intents kept by older launchers did not retain the allocation share.
    del intent["offer"]["quote"]["allocation"]["share"]
    storage.objects[key] = json.dumps(intent).encode()
    market.visible = False
    with pytest.raises(ProviderUnavailable, match="Lium create has no pod yet; settles"):
        machines(market, storage).find("session")
    market.visible = True
    found = machines(market, storage).find("session")
    assert found == POD
    assert machines(market, storage).create(request()).id == POD
    assert market.pod is not None and market.pod["removal_scheduled_at"] is not None
    assert market.counts[f"POST executors/{NODE}/rent"] == 1
    assert market.counts["GET pods"] == 2


def test_lost_create_settles_only_after_timer_and_readable_absent_inventory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    market, storage = Marketplace(), Storage()
    market.lost_reply = True
    wanted = request()
    assert wanted.deadline is not None
    settles = wanted.deadline + timedelta(hours=LiumMachines.safeguards.reservation_hours)
    clock = [datetime.now(UTC)]

    class Time(datetime):
        @classmethod
        def now(cls, tz: object = None) -> Time:
            return cls.fromtimestamp(clock[0].timestamp(), UTC)

    monkeypatch.setattr("etude.launch.provisioner.providers.lium.machines.datetime", Time)
    with pytest.raises(ProviderUnavailable):
        machines(market, storage).create(wanted)
    market.pod = None
    clock[0] = settles - timedelta(microseconds=1)
    message = (
        f"Lium create has no pod yet; settles as nothing rented after {settles:%Y-%m-%d %H:%M} UTC"
    )
    with pytest.raises(ProviderUnavailable) as pending:
        machines(market, storage).find("session")
    assert str(pending.value) == message
    clock[0] = settles
    market.pod = {"status": "PENDING"}  # unreadable inventory cannot confirm absence
    with pytest.raises(ProviderUnavailable, match="inventory is unreadable"):
        machines(market, storage).find("session")
    market.pod = None
    assert machines(market, storage).find("session") is None
    assert machines(market, storage).allocation("session") is None
    assert market.counts == {
        "GET public/v1/nodes": 1,
        f"GET executors/{NODE}/quote": 1,
        f"POST executors/{NODE}/rent": 1,
        "GET pods": 4,
    }


@pytest.mark.parametrize(
    ("status", "alive"),
    [
        ("PENDING", True),
        ("RUNNING", True),
        ("STOP_PENDING", True),
        ("START_PENDING", True),
        ("REBOOT_PENDING", True),
        ("CREATION_FAILED", False),
        ("BROKEN", False),
        ("STOPPED", False),
        ("DELETING", False),
        ("FAILED", False),
        ("REBOOT_FAILED", False),
        ("UNKNOWN", True),
        (None, True),
    ],
)
def test_health_uses_status_without_reading_pod_facts(status: str | None, alive: bool) -> None:
    market, storage = Marketplace(), Storage()
    market.invalid_facts = True
    machine = machines(market, storage)
    with pytest.raises(ProviderUnavailable, match="valid required fields"):
        machine.create(request())
    assert market.pod is not None
    market.pod["status"] = status
    market.counts.clear()
    assert machine.alive("session") is alive
    assert market.counts == {f"GET pods/{POD}": 1}


def test_unacknowledged_timer_is_retried_before_work() -> None:
    market, storage = Marketplace(), Storage()
    market.acknowledge_timer = False
    with pytest.raises(ProviderUnavailable, match="acknowledge"):
        machines(market, storage).create(request())
    assert "test/sessions/session/booted.json" not in storage.objects
    market.acknowledge_timer = True
    assert machines(market, storage).allocation("session") is not None
    assert market.counts[f"POST pods/{POD}/schedule-removal"] == 2
    assert market.counts[f"POST executors/{NODE}/rent"] == 1


def test_ssh_bootstrap_starts_once_after_running(monkeypatch: pytest.MonkeyPatch) -> None:
    market, storage = Marketplace(), Storage()
    machine = machines(market, storage)
    machine.create(request())
    assert market.pod is not None
    market.pod.update(status="RUNNING", ssh_connect_cmd="ssh root@192.0.2.1 -p 2200")
    environments: list[dict[str, str]] = []

    def start(session: str, pod: Pod, boot: Boot) -> None:
        environments.append(boot.env)

    monkeypatch.setattr("etude.launch.provisioner.providers.lium.machines._start", start)
    machine.allocation("session")
    machines(market, storage).allocation("session")
    assert len(environments) == 1
    assert environments[0]["ETUDE_BOOTSTRAP_URL"] == "https://fixture/bootstrap"
    assert not any("KEY" in name for name in environments[0])
    assert market.counts[f"POST pods/{POD}/schedule-removal"] == 1


def test_ssh_bootstrap_uses_private_host_trust_and_retains_sanitized_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_ssh = shutil.which("ssh")
    assert real_ssh is not None
    home = tmp_path / "etude home"
    known_hosts = home / "sessions" / "session" / "known_hosts"
    user_hosts = tmp_path / "user_hosts"
    user_hosts.write_text("")
    config = tmp_path / "ssh_config"
    config.write_text(
        f"StrictHostKeyChecking yes\nUserKnownHostsFile {user_hosts}\n"
        f"ForwardAgent yes\nControlMaster auto\nControlPath {tmp_path}/master\n"
    )
    ssh = tmp_path / "ssh"
    ssh.write_text(
        "#!/bin/sh\n"
        f'if [ "$1" = -G ]; then exec {shlex.quote(real_ssh)} -F {shlex.quote(str(config))} "$@"; fi\n'
        f'{shlex.quote(real_ssh)} -F {shlex.quote(str(config))} -G "$@" </dev/null '
        "| grep -E '^(stricthostkeychecking|userknownhostsfile|forwardagent|controlpath) ' >&2\n"
        "echo 'Permission denied https://fixture/signed?secret=private-credential' >&2\n"
        "exit 255\n"
    )
    ssh.chmod(0o700)
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.setenv("PATH", f"{tmp_path}:/usr/bin:/bin")
    market, storage = Marketplace(), Storage()
    machine = machines(market, storage)
    machine.create(request())
    assert market.pod is not None
    market.pod.update(status="RUNNING", ssh_connect_cmd="ssh root@192.0.2.1 -p 2200")
    with pytest.raises(ProviderUnavailable, match="Lium SSH bootstrap failed") as failed:
        machine.allocation("session")
    detail = str(failed.value)
    assert "stricthostkeychecking accept-new" in detail
    assert f"userknownhostsfile {known_hosts}" in detail
    assert "forwardagent no" in detail
    assert "controlpath " not in detail
    assert "Permission denied [redacted URL]" in detail
    assert "private-credential" not in detail
    assert known_hosts.stat().st_mode & 0o777 == 0o600
    assert known_hosts.parent.stat().st_mode & 0o777 == 0o700
    assert user_hosts.read_text() == ""
    assert "test/sessions/session/booted.json" not in storage.objects


def test_delete_requires_absence_and_retries_pending_removal() -> None:
    market, storage = Marketplace(), Storage()
    machine = machines(market, storage)
    machine.create(request())
    market.delete_pending = True
    assert machine.end("session") is None
    market.delete_pending = False
    assert machine.end("session") is not None
    assert market.pod is None and market.counts[f"DELETE pods/{POD}"] == 2


def test_ledger_survives_deletion_without_inventing_settlement() -> None:
    market, storage = Marketplace(), Storage()
    machine = machines(market, storage)
    machine.create(request())
    assert market.pod is not None
    start = market.pod["created_at"]
    now = datetime.now(UTC)
    market.statement = {
        "pod_id": POD,
        "created_at": start,
        "removed_at": now.replace(tzinfo=None).isoformat(),
        "removed": True,
        "billed_until": now.replace(tzinfo=None).isoformat(),
        "total": 0.03,
        "days": [{"amount": 0.03, "billed_until": now.replace(tzinfo=None).isoformat()}],
    }
    machine.end("session")
    session = claimed_session("session", POD, now)
    bill = machine.bill(session, now)
    assert bill is not None and bill.usd == Decimal("0.03") and bill.through == now
    market.statement["total"] = 0.04
    with pytest.raises(ProviderUnavailable, match="coverage"):
        machine.bill(session, now)
    market.statement["billed_until"] = None
    assert machine.bill(session, now) is None


def test_provider_ssh_command_cannot_add_options() -> None:
    market = Marketplace()
    machine = machines(market, Storage())
    machine.create(request())
    assert market.pod is not None
    for command in ("ssh -oProxyCommand=touch root@192.0.2.1 -p 22", "ssh evil@192.0.2.1 -p 22"):
        with pytest.raises(ProviderUnavailable, match="SSH address"):
            Pod.model_validate({**market.pod, "ssh_connect_cmd": command}).address
    assert UUID(POD) == Pod.model_validate(market.pod).id


def test_offline_configuration_and_safeguards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("LIUM_API_KEY", raising=False)
    upgrade(tmp_path, development=True)
    scheduler = _open(tmp_path)
    try:
        scheduler.add_storage(
            Place(
                name="evidence", bucket="fixture", prefix="test", provider="s3", region="us-west-2"
            )
        )
        scheduler.set_provider(Provider(name="lium", kind="lium", registry="", storage="evidence"))
        scheduler.add_ondemand(OnDemand(name="5090", template=TEMPLATE))
        assert scheduler.providers()[0].kind == "lium"
        assert scheduler.ondemands()[0].template.gpu_count == 2
        assert scheduler.safeguards("5090") == ("provider lifetime", "launcher cleanup")
    finally:
        assert isinstance(scheduler._store, Database)
        scheduler._store.close()


def _scheduler(store: Database, market: Marketplace, storage: Storage) -> Scheduler:
    bucket = Bucket(
        "journal", "us-west-2", Keys(access_key="fixture", secret_key="fixture"), storage
    )
    place = Place(
        name="evidence", bucket="journal", prefix="test", provider="s3", region="us-west-2"
    )
    executor = Executor(machines(market, storage), None, BucketJournal(place, bucket))

    provider = ProviderService(
        lambda _: executor, LiumMachines.safeguards, startup_seconds=LiumMachines.startup_seconds
    )
    scheduler = Scheduler(store, {"lium": provider})
    scheduler.add_storage(place)
    scheduler.set_provider(Provider(name="lium", kind="lium", registry="", storage="evidence"))
    scheduler.add_ondemand(OnDemand(name="5090", template=TEMPLATE))
    return scheduler


def test_pending_phase_in_readiness_reuses_pod_detail(tmp_path: Path) -> None:
    market, storage = Marketplace(), Storage()
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        name = scheduler.rent("5090", hours=0.1, max_usd=Decimal(2))
        session = store.rented_session(name)
        key = f"test/sessions/{session.id}/receipt.json"
        retained = json.loads(storage.objects[key])
        del retained["pod"]["phase"]
        retained["pod"]["estimated_ready_seconds"] = 240  # written by an earlier release
        storage.objects[key] = json.dumps(retained).encode()

        assert market.pod is not None
        market.pod.update(phase="pulling image", estimated_ready_seconds=240)
        market.counts.clear()
        scheduler.tick()
        assert market.counts == {f"GET pods/{POD}": 2}  # detail and existing health check
        market.pod.update(estimated_ready_seconds=0)
        scheduler.tick()
        readiness = [
            diagnostic.message
            for diagnostic in scheduler.diagnostics(machine=name)
            if diagnostic.operation == "machine readiness" and diagnostic.session == session.id
        ]
        assert readiness == ["Lium pod PENDING", "Lium pod PENDING: pulling image"]
    finally:
        store.close()


def test_public_rental_budget_covers_fallback_timer(tmp_path: Path) -> None:
    market, storage = Marketplace(), Storage()
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        with pytest.raises(LauncherError):
            scheduler.rent("5090", hours=0.1, max_usd=Decimal("1.51"))
        assert market.created is None
        quoted = scheduler.quote(
            Job(command="true", max_hours=0.1, max_usd=Decimal(2)).runs(1), rent="5090"
        )
        assert quoted.machines[0].max_usd == Decimal("1.52")
        name = scheduler.rent("5090", hours=0.1, max_usd=Decimal(2))
        rental = store.rental_for(store.rented_session(name))
        assert rental is not None and rental.cap_usd == Decimal("1.52")
        scheduler.terminate(name)
        assert market.pod is None
        assert market.counts[f"POST executors/{NODE}/rent"] == 1
    finally:
        store.close()


@pytest.mark.parametrize(
    ("seconds", "minutes", "reserve", "billable_hours", "queued"),
    [
        (0, 6, 1800, 1, False),
        (0, 30, 1800, 1, False),
        (0, 40, 1800, 2, False),
        (600, 6, 600, 1, False),
        (600, 45, 600, 1, True),
        (2400, 6, 2400, 1, False),
        (2400, 6, 2400, 1, True),
    ],
)
def test_lium_quotes_and_records_startup_reserve_and_cutoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    seconds: int,
    minutes: int,
    reserve: int,
    billable_hours: int,
    queued: bool,
) -> None:
    market, storage = Marketplace(), Storage()
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        monkeypatch.setattr(cli, "default", lambda: scheduler)
        assert main(["ondemand", "startup", "5090", "--seconds", str(seconds)]) == 0
        cap = Decimal("1.52") * billable_hours
        job = Job(command="true", max_hours=minutes / 60, max_usd=cap)
        quote = scheduler.quote(job.runs(1), rent="5090")
        assert quote.machines[0].max_usd == cap
        submit = scheduler.queue if queued else scheduler.launch
        (run,) = submit(job.runs(1), rent="5090")
        if queued:
            scheduler.tick()
        (attempt,) = scheduler.attempts(run)
        session = store.session(attempt.session)
        rental = store.rental_for(session)
        assert rental is not None and rental.cap_usd == cap
        assert rental.deadline - session.planned_at == timedelta(seconds=reserve + minutes * 60)
        assert session.claimed_at is not None
        expected = session.claimed_at + timedelta(seconds=seconds) if seconds else None
        assert session.startup_deadline == expected
        assert market.created is not None and market.created.termination_hours == billable_hours
    finally:
        store.close()


@pytest.mark.parametrize("queued", [False, True], ids=["launch", "queue"])
def test_lium_dollar_only_window_rounds_down_to_whole_hours(tmp_path: Path, queued: bool) -> None:
    market, storage = Marketplace(), Storage()
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        job = Job(command="true", max_usd=Decimal("5.00"))
        quote = scheduler.quote(job.runs(), rent="5090")
        assert quote.max_usd == Decimal("4.56") and market.created is None
        submit = scheduler.queue if queued else scheduler.launch
        (run,) = submit(job, rent="5090")
        if queued:
            scheduler.tick()
        (attempt,) = scheduler.attempts(run)
        session = store.session(attempt.session)
        rental = store.rental_for(session)
        assert attempt.limit_seconds == 3 * 3600
        assert rental is not None and rental.cap_usd == quote.max_usd
        assert rental.deadline - session.planned_at == timedelta(hours=3)
        assert market.created is not None and market.created.termination_hours == 3
    finally:
        store.close()


def test_lium_dollar_only_job_below_one_hour_is_blocked_before_staging(tmp_path: Path) -> None:
    market, storage = Marketplace(), Storage()
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        job = Job(command="sh train.sh", repo=str(repository(tmp_path)), max_usd=Decimal("1.00"))
        reason = "max_usd 1.00 does not cover one hour at $1.52/hour (rental reserves whole hours)"
        with pytest.raises(LauncherError) as refused:
            scheduler.quote(job.runs(), rent="5090")
        assert reason in str(refused.value)
        (run,) = scheduler.queue(job, rent="5090")
        scheduler.tick()
        status = scheduler.read(run)
        assert status.blocked and status.reason is not None and reason in status.reason
        assert scheduler.attempts(run) == ()
        assert storage.asked == [] and market.created is None
    finally:
        store.close()


def test_startup_migration_preserves_stored_ondemand(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    known = migrations()
    migration = "ondemand_startup_allowance"
    preceding = known[: next(i for i, item in enumerate(known) if item.name == migration)]
    monkeypatch.setattr(database, "_merged", lambda: {item.name: item.sha256 for item in known})
    expected = OnDemand(name="5090", template=TEMPLATE, startup_seconds=2400)
    with monkeypatch.context() as old:
        old.setattr(database, "migrations", lambda: preceding)
        upgrade(tmp_path)
        store = open_home(tmp_path)
        body = {**expected.model_dump(mode="json"), "setup_seconds": 900}
        store._db.execute(
            "INSERT INTO ondemands(name, body) VALUES (?, ?)", (expected.name, json.dumps(body))
        )
        store._db.commit()
        store.close()
    result = upgrade(tmp_path)
    assert migration in result.applied
    (export,) = result.exports
    saved = json.loads(export.read_text())
    assert saved["table"] == "ondemands" and json.loads(saved["values"]["body"]) == body
    store = open_home(tmp_path)
    try:
        assert store.ondemand(expected.name) == expected
        (stored,) = store._db.execute(
            "SELECT body FROM ondemands WHERE name=?", (expected.name,)
        ).fetchone()
        assert json.loads(stored) == expected.model_dump(mode="json")
        plan = query_plan(store, lambda: store.rental_supply(expected.name))
        assert len(plan) == 2 and all("SEARCH" in step for step in plan), plan
    finally:
        store.close()


@pytest.mark.parametrize("cancel", [False, True])
def test_lium_executes_and_retains_outputs_before_server_deletion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cancel: bool,
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "client"))
    market, storage = Marketplace(), Storage()
    store = open_database(launcher_file(tmp_path))
    scheduler = _scheduler(store, market, storage)
    environments: list[dict[str, str]] = []

    def start(session: str, pod: Pod, boot: Boot) -> None:
        environments.append(boot.env)

    monkeypatch.setattr("etude.launch.provisioner.providers.lium.machines._start", start)
    errors: list[Exception] = []

    def leave_deletion_to_server() -> None:
        pass

    def worker() -> None:
        try:
            run_courier(
                environments[0]["ETUDE_BOOTSTRAP_URL"],
                leave_deletion_to_server,
                root=tmp_path / "pod",
                send=storage,
                every=0.05,
            )
        except Exception as error:
            errors.append(error)

    job = Job(
        repo=str(repository(tmp_path)),
        command='test -f train.sh && echo retained > "$ETUDE_OUTPUT_DIR/result.txt"; '
        + ("sleep 30" if cancel else "echo finished"),
        max_hours=0.05,
        max_usd=Decimal(2),
        max_attempts=1,
    )
    runs = scheduler.launch(job.runs(17) if cancel else job.runs(17, 18), rent="5090")
    thread: threading.Thread | None = None
    try:
        assert market.pod is not None
        market.pod.update(status="RUNNING", ssh_connect_cmd="ssh -p 2200 root@192.0.2.1")
        scheduler.tick()
        assert len(environments) == 1
        thread = threading.Thread(target=worker)
        thread.start()
        if cancel:
            until(scheduler, runs[0], "running")
            scheduler.cancel(runs[0])
        statuses = scheduler.wait(*runs, every=0.05, timeout=20)
        assert statuses[0].outcome == ("cancelled" if cancel else "succeeded")
        assert released(scheduler, runs[0]).rental_ended
        assert market.pod is None and market.counts[f"POST executors/{NODE}/rent"] == 1
        assert market.counts[f"DELETE pods/{POD}"] == 1 and len(environments) == 1
        destination = scheduler.fetch(runs[0], "result.txt", tmp_path / "output")
        assert destination.read_text() == "retained\n"
    finally:
        for run in runs:
            scheduler.cancel(run)
        if thread is not None:
            thread.join(timeout=10)
            assert not thread.is_alive()
        store.close()
    assert errors == []


def test_local_watchdog_stops_work_without_provider_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seconds = [0.0]
    start = datetime.now(UTC)
    terminated: list[int] = []

    def sleep(duration: float) -> None:
        seconds[0] += duration

    def killpg(group: int, signal: int) -> None:
        terminated.append(group)

    monkeypatch.setattr("etude.launch.provisioner.providers.watchdog.os.killpg", killpg)
    guard(
        Watchdog(),
        "4321",
        start + timedelta(seconds=3),
        Decimal(1),
        sleep=sleep,
        now=lambda: start + timedelta(seconds=seconds[0]),
        monotonic=lambda: seconds[0],
    )
    assert terminated == [4321] and seconds[0] == 3


def test_failed_ssh_reply_can_recover_without_renting_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    market, storage = Marketplace(), Storage()
    machine = machines(market, storage)
    machine.create(request())
    assert market.pod is not None
    market.pod.update(status="RUNNING", ssh_connect_cmd="ssh -p 2200 root@192.0.2.1")
    attempts = [0]

    def start(session: str, pod: Pod, boot: Boot) -> None:
        attempts[0] += 1
        if attempts[0] == 1:
            raise ProviderUnavailable("fixture lost SSH reply")

    monkeypatch.setattr("etude.launch.provisioner.providers.lium.machines._start", start)
    with pytest.raises(ProviderUnavailable):
        machine.allocation("session")
    assert machines(market, storage).allocation("session") is not None
    assert attempts[0] == 2 and market.counts[f"POST executors/{NODE}/rent"] == 1
    assert market.counts[f"POST pods/{POD}/schedule-removal"] == 1


def test_lium_cli_configuration_is_offline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    upgrade(tmp_path, development=True)
    monkeypatch.delenv("LIUM_API_KEY", raising=False)
    assert (
        main(
            [
                "storage",
                "add",
                "evidence",
                "--bucket",
                "fixture",
                "--prefix",
                "test",
                "--provider",
                "s3",
                "--region",
                "us-west-2",
            ]
        )
        == 0
    )
    assert main(["provider", "set", "lium", "--kind", "lium", "--storage", "evidence"]) == 0
    assert (
        main(
            [
                "ondemand",
                "add",
                "5090",
                "--provider",
                "lium",
                "--gpu",
                "RTX 5090",
                "--gpu-count",
                "2",
            ]
        )
        == 0
    )
    scheduler = _open(tmp_path)
    try:
        assert scheduler.ondemands()[0].template.gpu_count == 2
    finally:
        assert isinstance(scheduler._store, Database)
        scheduler._store.close()


@pytest.mark.parametrize("guardian_ready", [False, True])
def test_lium_bootstrap_requires_watchdog_before_install(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    guardian_ready: bool,
) -> None:
    marker = tmp_path / "guardian-started"
    monkeypatch.setattr(bootstrap_module, "GUARDIAN_MARKER", marker)
    monkeypatch.setenv("ETUDE_SESSION", "fixture")
    monkeypatch.delenv("ETUDE_BOOTSTRAP_LOG_URL", raising=False)
    events: list[str] = []

    class Timer:
        def __init__(self, *args: object, **kwargs: object) -> None:
            events.append("guardian spawned")

        def poll(self) -> int | None:
            if not guardian_ready:
                return 1
            marker.write_text("started")
            return None

    def ensure_uv() -> None:
        assert marker.exists()
        events.append("install")
        raise OSError("fixture installation failure")

    monkeypatch.setattr("subprocess.Popen", Timer)
    monkeypatch.setattr(bootstrap_module, "ensure_uv", ensure_uv)
    assert pod_main(["rental", "boot"]) == 1
    assert events == (["guardian spawned", "install"] if guardian_ready else ["guardian spawned"])
    log = (tmp_path / "sessions/fixture/bootstrap.log").read_text()
    assert "provider timer and server own machine deletion" in log
    assert "bootstrap exit" in log


def test_replayed_remote_start_cannot_start_a_second_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Replace only OS process boundaries; execute the exact claim/start script.
    monkeypatch.setattr("os.fork", lambda: 0)
    monkeypatch.setattr("os.setsid", lambda: None)
    monkeypatch.setattr("os.dup2", lambda source, destination: None)
    output = tmp_path / "starts"
    payload = Boot(
        env={}, code=f"pathlib.Path({str(output)!r}).write_text('started')"
    ).model_dump_json()
    code = _START.replace("'/run/etude'", repr(str(tmp_path / "run")))
    monkeypatch.setattr("sys.stdin", io.StringIO(payload))
    exec(code, {})
    assert output.read_text() == "started"
    output.write_text("first worker still owns the claim")
    monkeypatch.setattr("sys.stdin", io.StringIO(payload))
    with pytest.raises(SystemExit) as stopped:
        exec(code, {})
    assert stopped.value.code == 0
    assert output.read_text() == "first worker still owns the claim"


def test_unacknowledged_timer_still_allows_cleanup_at_startup_deadline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    market, storage = Marketplace(), Storage()
    market.acknowledge_timer = False
    clock = [datetime.now(UTC)]

    class Time(datetime):
        @classmethod
        def now(cls, tz: object = None) -> Time:
            return cls.fromtimestamp(clock[0].timestamp(), UTC)

    monkeypatch.setattr("etude.launch.provisioner.providers.lium.machines.datetime", Time)
    store = open_database(launcher_file(tmp_path))
    scheduler = _scheduler(store, market, storage)
    monkeypatch.setattr(scheduler, "_clock", lambda: clock[0])
    scheduler.set_startup("5090", 10)
    try:
        name = scheduler.rent("5090", hours=0.1, max_usd=Decimal(2))
        assert market.pod is not None
        clock[0] += timedelta(seconds=11)
        scheduler.tick()  # recover the receipt without trying to start expired work
        scheduler.tick()  # server deletes despite the failed schedule acknowledgement
        assert market.pod is None
        assert store.machine(name).deleted_at is not None
        assert market.counts[f"POST executors/{NODE}/rent"] == 1
        assert market.counts[f"DELETE pods/{POD}"] == 1
    finally:
        store.close()


def test_incompatible_paid_allocation_is_deleted_without_starting_work() -> None:
    market, storage = Marketplace(), Storage()
    machine = machines(market, storage)
    machine.create(request())
    assert market.pod is not None
    market.pod["gpu_count"] = 1
    with pytest.raises(ProviderUnavailable, match="different node or GPU count"):
        machine.allocation("session")
    assert market.pod is None and market.counts[f"DELETE pods/{POD}"] == 1
    assert "test/sessions/session/booted.json" not in storage.objects
    assert machine.end("session") is not None


@pytest.mark.parametrize("terminate", [True, False])
def test_unreadable_created_pod_is_recorded_and_deleted_by_identity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    terminate: bool,
) -> None:
    market, storage = Marketplace(), Storage()
    market.invalid_facts = True
    clock = [datetime.now(UTC)]
    starts: list[str] = []

    def start(session: str, pod: Pod, boot: Boot) -> None:
        starts.append(str(pod.id))

    monkeypatch.setattr("etude.launch.provisioner.providers.lium.machines._start", start)
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        monkeypatch.setattr(scheduler, "_clock", lambda: clock[0])
        scheduler.set_startup("5090", 10)
        name = scheduler.rent("5090", hours=0.1, max_usd=Decimal(2))
        session = store.rented_session(name)
        receipt = Receipt.model_validate_json(
            storage.objects[f"test/sessions/{session.id}/receipt.json"]
        )
        assert str(receipt.id) == POD and receipt.pod is None
        assert session.provider_id is None
        scheduler.tick()
        assert store.rented_session(name).provider_id == POD
        scheduler.tick()
        assert any(
            d.operation == "machine readiness"
            and d.session == session.id
            and "Lium reply is missing valid required fields" in d.message
            for d in scheduler.diagnostics(machine=name)
        )
        show_machines(scheduler.machine_statuses(ended=False))
        assert "starting" in capsys.readouterr().out
        if terminate:
            assert scheduler.terminate(name).deleted_at is not None
        else:
            clock[0] += timedelta(seconds=11)
            scheduler.tick()
        assert store.rented_session(name).ended_at is not None
        assert store.machine(name).deleted_at is not None
        show_machines(scheduler.machine_statuses(ended=True))
        listing = capsys.readouterr().out
        assert name in listing and "deleted" in listing and "ended" in listing
        assert market.pod is None and not starts
        assert market.counts[f"POST executors/{NODE}/rent"] == 1
        assert market.counts[f"DELETE pods/{POD}"] == 1
        assert market.counts["GET pods"] == 0
        assert market.counts[f"POST pods/{POD}/schedule-removal"] == 0
    finally:
        store.close()


def test_terminate_reads_only_status_after_deleting_unreadable_pod() -> None:
    market, storage = Marketplace(), Storage()
    market.invalid_facts = True
    machine = machines(market, storage)
    with pytest.raises(ProviderUnavailable, match="valid required fields"):
        machine.create(request())
    assert machine.find("session") == POD
    now = datetime.now(UTC)
    assert machine.bill(claimed_session("session", POD, now), now) is None
    market.delete_pending = True
    assert machine.end("session") is None
    assert market.pod is not None
    market.delete_pending = False
    market.counts.clear()
    assert machine.end("session") is not None
    assert market.pod is None
    assert market.counts == {f"DELETE pods/{POD}": 1, f"GET pods/{POD}": 1}


def test_provider_timestamp_offsets_are_preserved_as_utc() -> None:
    market = Marketplace()
    machine = machines(market, Storage())
    machine.create(request())
    assert market.pod is not None
    market.pod["created_at"] = "2026-11-17T08:01:32.886331-08:00"
    assert Pod.model_validate(market.pod).created_at == datetime(
        2026, 11, 17, 16, 1, 32, 886331, tzinfo=UTC
    )


def test_unreadable_pod_startup_deadline_settles_its_runs_as_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    market, storage = Marketplace(), Storage()
    market.invalid_facts = True
    clock = [datetime.now(UTC)]
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        monkeypatch.setattr(scheduler, "_clock", lambda: clock[0])
        scheduler.set_startup("5090", 10)
        (run,) = scheduler.queue(
            Job(command="true", max_hours=0.1, max_usd=Decimal(2), max_attempts=1).runs(1),
            rent="5090",
        )
        scheduler.tick()
        scheduler.tick()
        attempt = scheduler.attempts(run)[0]
        assert store.session(attempt.session).provider_id == POD
        clock[0] += timedelta(seconds=11)
        scheduler.tick()
        status = scheduler.read(run)
        assert status.outcome == "lost" and status.rental_ended
        assert scheduler.attempts(run)[0].finished_at is not None
        assert market.pod is None
        assert market.counts[f"POST executors/{NODE}/rent"] == 1
        assert market.counts[f"DELETE pods/{POD}"] == 1
        assert market.counts["GET pods"] == 0
    finally:
        store.close()


@pytest.mark.parametrize("terminate", [False, True])
def test_lost_create_with_no_pod_settles_rental_after_provider_timer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    terminate: bool,
) -> None:
    market, storage = Marketplace(), Storage()
    market.lost_reply = True
    clock = [datetime.now(UTC)]

    class Time(datetime):
        @classmethod
        def now(cls, tz: object = None) -> Time:
            return cls.fromtimestamp(clock[0].timestamp(), UTC)

    monkeypatch.setattr("etude.launch.provisioner.providers.lium.machines.datetime", Time)
    store = open_database(launcher_file(tmp_path))
    try:
        scheduler = _scheduler(store, market, storage)
        monkeypatch.setattr(scheduler, "_clock", lambda: clock[0])
        name = scheduler.rent("5090", hours=0.1, max_usd=Decimal(2))
        session = store.rented_session(name)
        rental = store.rental_for(session)
        assert rental is not None
        market.pod = None
        settles = rental.deadline + timedelta(hours=1)
        clock[0] = settles - timedelta(microseconds=1)
        scheduler.tick()
        assert store.rented_session(name).refused_at is None
        assert scheduler.rentals()[0].usd > 0
        with pytest.raises(ProviderUnavailable, match="settles as nothing rented after"):
            scheduler.terminate(name)
        assert any(
            "settles as nothing rented after" in d.message
            for d in scheduler.diagnostics(machine=name)
        )
        market.counts.clear()
        clock[0] = settles
        if terminate:
            scheduler.terminate(name)
        else:
            scheduler.tick()
        settled = store.rented_session(name)
        assert settled.refused_at == settles and settled.provider_id is None
        assert session.id not in {s.id for s in store.unsettled_sessions()}
        assert scheduler.rentals()[0].usd == 0
        show_machines(scheduler.machine_statuses(ended=True))
        assert (
            f"unavailable, nothing rented {settles:%Y-%m-%d %H:%M} UTC" in capsys.readouterr().out
        )
        assert market.counts == {"GET pods": 1}
        clock[0] += timedelta(hours=1)
        scheduler.tick()
        assert scheduler.rentals()[0].usd == 0
        assert market.counts == {"GET pods": 1}
    finally:
        store.close()


def test_lost_create_keeps_identity_before_reading_unreadable_facts() -> None:
    market, storage = Marketplace(), Storage()
    market.lost_reply = True
    market.invalid_facts = True
    with pytest.raises(ProviderUnavailable):
        machines(market, storage).create(request())
    market.counts.clear()
    recovered = machines(market, storage)
    assert recovered.find("session") == POD
    assert recovered.end("session") is not None
    assert market.pod is None
    assert market.counts == {
        "GET pods": 1,
        f"DELETE pods/{POD}": 1,
        f"GET pods/{POD}": 1,
    }
