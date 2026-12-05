"""The RunPod client against recorded reply shapes; nothing here reaches the network."""

from __future__ import annotations

import base64
import io
import json
import urllib.error
from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

from etude.aws import Keys
from etude.errors import LauncherError
from etude.launch.database import launcher_file
from etude.launch.errors import ProviderRejected, ProviderUnavailable, Refused
from etude.launch.listing import show_machines
from etude.launch.provisioner.machines import MachineRequest
from etude.launch.provisioner.providers.http import MAX_ERROR_BYTES, send_to_provider
from etude.launch.provisioner.providers.runpod.api import PodFact, RunPodAPI
from etude.launch.provisioner.providers.runpod.machines import STOCK_IMAGE, RunPodMachines
from etude.launch.records import CPU, GPU, BootstrapLinks, MachineTemplate
from etude.launch.records import Provider as Account
from etude.s3 import Bucket
from etude.transport import HTTPReply
from tests.launch.counting import Counting, Counts
from tests.launch.fake import bench, claimed_session, open_database
from tests.launch.test_runpod_machines import RunPod, Storage, signed_url_expiry

POD = {
    "id": "abc123",
    "name": "etude-7f3a",
    "cost": 0.59,
    "createdAt": "2026-10-11T12:10:00+00:00",
    "status": "RUNNING",
    "env": {"SECRET": "never kept"},
    "ssh": {"direct": {"host": "127.0.0.1", "port": 22}},  # irrelevant to self-start
}


class Provider:
    """Replies by method and path, and remembers what it was asked."""

    def __init__(self, replies: dict[str, tuple[int, Any]]) -> None:
        self.replies = replies
        self.asked: list[tuple[str, str, Any]] = []

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        assert headers["Authorization"] == "Bearer key"
        path = url.removeprefix("https://api.runpod.io/v2/")
        self.asked.append((method, path, None if body is None else json.loads(body)))
        reply = self.replies.get(f"{method} {path.split('?')[0]}")
        if reply is None:
            raise OSError("no route to host")
        status, value = reply
        return HTTPReply(status, b"" if value is None else json.dumps(value).encode())


@pytest.mark.parametrize("count", [1, 2])
def test_a_quote_reads_price_and_positive_absence_of_stock(count: int) -> None:
    gpus = [
        {"id": "NVIDIA L4", "price": {"secure": 0.59}, "availability": "HIGH"},
        {"id": "NVIDIA A40", "price": {"secure": 0.4}, "availability": "NONE"},
    ]
    api = RunPodAPI("key", Provider(replies={"GET catalog/gpus": (200, {"gpus": gpus})}))
    l4 = api.quote(gpu="NVIDIA L4", vcpus=6, memory_gb=48, gpu_count=count)
    assert l4.usd_per_hour == Decimal("0.59") * count and l4.available
    assert l4.hardware == GPU(id="NVIDIA L4", count=count, min_vcpus=6, min_memory_gb=48)
    assert not api.quote(gpu="NVIDIA A40", vcpus=6, memory_gb=48).available
    with pytest.raises(ProviderUnavailable):
        api.quote(gpu="NVIDIA H100", vcpus=6, memory_gb=48)


def test_a_quote_for_one_data_center_counts_only_stock_there() -> None:
    places = [{"id": "EU-RO-1", "availability": "LOW"}, {"id": "US-TX-3", "availability": "NONE"}]
    l4 = {
        "id": "NVIDIA L4",
        "price": {"secure": 0.59},
        "availability": "LOW",
        "dataCenters": places,
    }
    api = RunPodAPI("key", Provider(replies={"GET catalog/gpus": (200, {"gpus": [l4]})}))
    for place, available in (("EU-RO-1", True), ("US-TX-3", False), ("EU-SE-1", False)):
        quote = api.quote(gpu="NVIDIA L4", vcpus=4, memory_gb=16, data_center=place)
        assert quote.available == available  # a place not listed has none


def cpu_flavor(
    id: str, per_vcpu: float, ram_per_vcpu: int, stock: dict[str, str]
) -> dict[str, Any]:
    return {
        "id": id,
        "price": {"securePerVcpu": per_vcpu},
        "ramGbPerVcpu": ram_per_vcpu,
        "vcpu": {"min": 2, "max": 32},
        "availability": "HIGH" if set(stock.values()) - {"NONE"} else "NONE",
        "dataCenters": [{"id": place, "availability": level} for place, level in stock.items()],
    }


def test_without_a_gpu_the_cheapest_fitting_cpu_pod_is_quoted() -> None:
    cpus = [
        cpu_flavor("cpu3c", 0.03, 2, {"US-KS-2": "HIGH", "EU-RO-1": "NONE"}),
        cpu_flavor("cpu3g", 0.04, 4, {"US-KS-2": "HIGH", "EU-RO-1": "LOW"}),
        cpu_flavor("cpu5c", 0.02, 2, {}),  # cheapest, but out of stock everywhere
    ]
    provider = Provider(replies={"GET catalog/cpus": (200, {"cpus": cpus})})
    api = RunPodAPI("key", provider)
    # 8 vCPUs with 16 GB fits the compute flavor exactly.
    quote = api.quote(gpu=None, vcpus=8, memory_gb=16)
    assert quote.hardware == CPU(flavor="cpu3c", vcpus=8) and quote.available
    assert quote.usd_per_hour == Decimal("0.24")
    # Sizes round up to a power of two, and grow until the memory fits.
    assert api.quote(gpu=None, vcpus=6, memory_gb=48).hardware == CPU(flavor="cpu3g", vcpus=16)
    assert api.quote(gpu=None, vcpus=4, memory_gb=16).hardware == CPU(flavor="cpu3g", vcpus=4)
    # Only stock in a named place counts.
    there = api.quote(gpu=None, vcpus=8, memory_gb=16, data_center="EU-RO-1")
    assert there.hardware == CPU(flavor="cpu3g", vcpus=8) and there.available
    nowhere = api.quote(gpu=None, vcpus=8, memory_gb=16, data_center="US-TX-3")
    assert not nowhere.available
    with pytest.raises(LauncherError, match="no RunPod CPU pod"):
        api.quote(gpu=None, vcpus=8, memory_gb=512)


def test_a_cpu_pod_is_asked_for_by_flavor_and_size_without_a_gpu() -> None:
    provider = Provider(replies={"POST pods": (200, {**POD, "cost": 0.24})})
    api = RunPodAPI("key", provider)
    api.create(
        name="etude-7f3a",
        hardware=CPU(flavor="cpu3c", vcpus=8),
        image="registry.example/etude@sha256:" + "a" * 64,
        registry="",
        env={},
        disk_gb=40,
        entrypoint=("python3.12", "-c", "boot"),
    )
    ((_, _, asked),) = provider.asked
    assert asked["cpu"] == {"id": "cpu3c", "vcpuCount": 8} and "gpu" not in asked


@pytest.mark.parametrize("count", [1, 2, 4])
def test_create_sends_one_pinned_request_and_keeps_only_checked_facts(count: int) -> None:
    provider = Provider(replies={"POST pods": (200, POD)})
    api = RunPodAPI("key", provider)
    wanted: dict[str, Any] = {
        "name": "etude-7f3a",
        "hardware": GPU(id="NVIDIA L4", count=count, min_vcpus=6, min_memory_gb=48),
        "registry": "reg1",
        "env": {"ETUDE_SESSION": "etude-7f3a"},
        "disk_gb": 40,
        "entrypoint": ("python3.12", "-c", "boot"),
    }
    pod = api.create(image="registry.example/etude@sha256:" + "a" * 64, **wanted)
    assert pod == PodFact(
        id="abc123",
        name="etude-7f3a",
        usd_per_hour=Decimal("0.59"),
        created_at=datetime(2026, 10, 11, 12, 10, tzinfo=UTC),
        status="RUNNING",
        hardware=wanted["hardware"],
    )
    (asked,) = provider.asked
    assert asked[2]["gpu"] == {
        "id": "NVIDIA L4",
        "count": count,
        "minRamPerGpu": {1: 48, 2: 24, 4: 12}[count],
        "minVcpuCountPerGpu": {1: 6, 2: 3, 4: 2}[count],
    }
    assert asked[2]["cloud"] == "SECURE" and asked[2]["ports"] == ["22/tcp"]
    assert asked[2]["startSsh"] is True
    with pytest.raises(ValueError, match="pinned by digest"):
        api.create(image="registry.example/etude:latest", **wanted)
    assert len(provider.asked) == 1


def test_a_failed_or_mismatched_create_is_unknown_not_refused() -> None:
    wanted: dict[str, Any] = {
        "name": "etude-7f3a",
        "hardware": GPU(id="NVIDIA L4", min_vcpus=6, min_memory_gb=48),
        "image": "registry.example/etude@sha256:" + "a" * 64,
        "registry": "reg1",
        "env": {},
        "disk_gb": 40,
        "entrypoint": ("python3.12", "-c", "boot"),
    }
    for replies in (
        {},
        {"POST pods": (500, None)},
        {"POST pods": (408, None)},
        {"POST pods": (200, {**POD, "name": "other"})},
    ):
        with pytest.raises(ProviderUnavailable):
            RunPodAPI("key", Provider(replies=replies)).create(**wanted)


def test_provider_error_redacts_a_key_supplied_outside_the_environment() -> None:
    key = "fixture-mounted-runpod-key"

    def refuse(_method: str, _url: str, _body: bytes | None, _headers: dict[str, str]) -> HTTPReply:
        return HTTPReply(401, json.dumps({"detail": f"Refused {key}"}).encode())

    with pytest.raises(ProviderRejected, match=r"Refused \[redacted\]"):
        RunPodAPI(key, refuse).quote(gpu="NVIDIA L4", vcpus=4, memory_gb=16)


def test_a_pod_is_found_by_name_across_pages_and_absence_needs_the_last_page() -> None:
    other = {**POD, "id": "zzz", "name": "etude-other"}
    one_page = {"pods": [other, POD], "pagination": {"hasNextPage": False, "nextCursor": None}}
    api = RunPodAPI("key", Provider(replies={"GET pods": (200, one_page)}))
    found = api.named("etude-7f3a")
    assert found is not None and found.id == "abc123"
    assert api.named("etude-none") is None
    endless = {"pods": [other], "pagination": {"hasNextPage": True, "nextCursor": "same"}}
    with pytest.raises(ProviderUnavailable, match="did not end"):
        RunPodAPI("key", Provider(replies={"GET pods": (200, endless)})).named("etude-none")
    with pytest.raises(ProviderUnavailable):
        RunPodAPI("key", Provider(replies={})).named("etude-7f3a")


def test_delete_checks_retained_creation_time_and_dates_confirmed_absence() -> None:
    fact = RunPodAPI._pod(POD)
    live = Provider(replies={"GET pods/abc123": (200, POD), "DELETE pods/abc123": (200, None)})
    assert RunPodAPI("key", live).delete(fact).tzinfo is not None
    assert [method for method, _, _ in live.asked] == ["GET", "DELETE"]
    reused = Provider(
        replies={"GET pods/abc123": (200, {**POD, "createdAt": "2026-10-12T00:00:00+00:00"})}
    )
    with pytest.raises(ProviderUnavailable, match="different pod"):
        RunPodAPI("key", reused).delete(fact)
    gone = Provider(replies={"GET pods/abc123": (404, None)})
    assert RunPodAPI("key", gone).delete(fact).tzinfo is not None
    assert all(method == "GET" for method, _, _ in reused.asked + gone.asked)


def _ledger(pod_id: str, *hours: datetime) -> Provider:
    rows = [
        {
            "podId": pod_id,
            "startTime": hour.isoformat(),
            "endTime": (hour + timedelta(hours=1)).isoformat(),
            "totalAmount": 0.49,
        }
        for hour in hours
    ]
    return Provider(replies={"GET billing/pods": (200, {"records": rows})})


def _billing_machines(counted: Counting, ledger: Provider) -> RunPodMachines:
    return RunPodMachines(
        Account(name="runpod", kind="runpod", registry="", storage="test"),
        MachineTemplate(provider="runpod"),
        RunPodAPI("key", counted.transport("provider", ledger)),
        Bucket(
            "journal",
            "us-west-2",
            Keys(access_key="fixture", secret_key="fixture"),
            counted.transport("bucket", Storage()),
        ),
        "test",
    )


def test_bills_are_whole_hours_for_this_pod_only() -> None:
    first = datetime(2026, 10, 11, 12, tzinfo=UTC)
    start = first.replace(minute=10)
    now = first.replace(hour=14, minute=30)
    api = RunPodAPI("key", _ledger("abc123", first.replace(hour=13), first))
    assert [(b.hour.hour, b.usd) for b in api.bills("abc123", start, now)] == [
        (12, Decimal("0.49")),
        (13, Decimal("0.49")),
    ]
    with pytest.raises(ProviderUnavailable, match="incomplete"):
        api.bills("someone-else", start, now)
    assert api.bills("abc123", start, first.replace(minute=50)) == ()


def test_runpod_billing_reads_no_receipt_and_stops_at_an_interior_gap(tmp_path: Path) -> None:
    at = datetime(2026, 10, 11, 12, 59, tzinfo=UTC)
    retained = claimed_session("session", "abc123", at)
    first = at.replace(hour=13, minute=0)
    now = first + timedelta(hours=12)  # An old gap is still open without a recorded end.
    with closing(open_database(launcher_file(tmp_path))) as store:
        counted = Counting(store)
        machines = _billing_machines(counted, _ledger("abc123", first, first + timedelta(hours=2)))
        bill = machines.bill(retained, now)
        assert bill is not None
        assert (bill.usd, bill.through) == (Decimal("0.49"), first + timedelta(hours=1))
        assert counted.snapshot() == Counts(provider=1)


@pytest.mark.parametrize(
    ("ended_hour", "billed_hours", "poll_hours", "through_hour"),
    [
        pytest.param(12, (), (17, 18), 18, id="never-charged"),
        pytest.param(12, (10, 18), (24, 25), 25, id="ledger-outlasts-worker"),
        pytest.param(20, (10, 11), (25, 26), 26, id="recorded-end-outlasts-ledger"),
        pytest.param(12, (10, 11), (13,), 12, id="hours-cover-self-deletion"),
    ],
)
def test_deleted_runpod_bill_settles_and_stops_polling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    ended_hour: int,
    billed_hours: tuple[int, ...],
    poll_hours: tuple[int, ...],
    through_hour: int,
) -> None:
    b = bench(tmp_path)
    with closing(b.store):
        day = b.clock().replace(hour=0)
        b.clock.now = day.replace(hour=10, minute=30)
        name = b.scheduler.rent("l4", hours=2)
        session = b.store.rented_session(name)
        b.store.confirm_ended(session, day + timedelta(hours=ended_hour))
        assert session.provider_id is not None
        ledger = _ledger(session.provider_id, *(day + timedelta(hours=h) for h in billed_hours))
        counted = Counting(b.store)
        machines = _billing_machines(counted, ledger)
        monkeypatch.setattr(b.service, "bill", machines.bill)

        for hour in poll_hours[:-1]:
            b.clock.now = day + timedelta(hours=hour)
            b.scheduler.bill()
            show_machines(b.scheduler.machine_statuses(ended=True))
            assert "~" in capsys.readouterr().out
            assert counted.snapshot() == Counts(provider=1)
            counted.reset()

        b.clock.now = day + timedelta(hours=poll_hours[-1])
        b.scheduler.bill()
        usd = Decimal("0.49") * len(billed_hours)
        (cost,) = b.scheduler.rentals()
        assert cost.usd == cost.rental.billed_usd == usd
        assert cost.rental.billed_through == day + timedelta(hours=through_hour)
        assert not cost.estimated
        show_machines(b.scheduler.machine_statuses(ended=True))
        assert capsys.readouterr().out.rstrip().endswith(f"${usd:.4f} billed")
        assert counted.snapshot() == Counts(provider=1)

        counted.reset()
        b.clock.advance(3600)
        b.scheduler.bill()
        assert counted.snapshot() == Counts()


def test_stock_create_counts_package_reuse_without_waiting_for_ssh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Installed programs carry fixed provenance; counts must not depend on local Git history.
    monkeypatch.setattr("etude.launch.provisioner.providers.package.frontier", lambda root: b"{}")
    storage = Storage()
    provider = Provider(
        replies={
            "GET catalog/gpus": (200, {"gpus": [{"id": "NVIDIA L4", "price": {"secure": 0.59}}]}),
            "POST pods": (200, POD),
        }
    )
    counting = Counting(open_database(launcher_file(tmp_path)))
    bucket = Bucket(
        "journal",
        "us-west-2",
        Keys(access_key="fixture", secret_key="fixture"),
        counting.transport("bucket", storage),
    )
    api = RunPodAPI("key", counting.transport("provider", provider))
    account = Account(
        name="runpod", kind="runpod", registry="unused-private-registry", storage="west"
    )
    template = MachineTemplate(provider="runpod", gpu="NVIDIA L4")
    machines = RunPodMachines(account, template, api, bucket, "test")
    request = MachineRequest(
        session="7f3a",
        deadline=datetime.now(UTC) + timedelta(hours=14),
        cap_usd=Decimal(10),
        bootstrap=BootstrapLinks(
            url="https://fixture/bootstrap",
            log_url="https://fixture/bootstrap.log",
            worker_log_url="https://fixture/worker.log",
        ),
    )
    with counting.record():
        machines.create(request)
        assert counting.snapshot() == Counts(provider=2, bucket=3)
    with counting.record():
        machines.create(request)
        assert counting.snapshot() == Counts(provider=2, bucket=1)
    # A new command also reuses the same digest object, after one existence read.
    with counting.record():
        RunPodMachines(account, template, api, bucket, "test").create(request)
        assert counting.snapshot() == Counts(provider=2, bucket=2)
    # Receipt lookup neither polls for an SSH address nor rewrites frozen facts.
    receipt_key = "test/sessions/7f3a/receipt.json"
    for address in (None, "ssh://root@127.0.0.1:22"):
        receipt = RunPodAPI._pod(POD).model_copy(update={"address": address})
        body = receipt.model_dump_json().encode()
        storage.objects[receipt_key] = body
        with counting.record():
            found = machines.allocation("7f3a")
            assert found is not None and found.usd_per_hour == receipt.usd_per_hour
            assert counting.snapshot() == Counts(bucket=1)
        assert storage.objects[receipt_key] == body
    # A lost create reply is still recovered by name and retained exactly once.
    del storage.objects[receipt_key]
    provider.replies["GET pods"] = (
        200,
        {"pods": [POD], "pagination": {"hasNextPage": False, "nextCursor": None}},
    )
    with counting.record():
        identity = machines.find("7f3a")
        assert identity == POD["id"]
        assert counting.snapshot() == Counts(provider=1, bucket=2)
    expired = request.model_copy(update={"session": "expired", "deadline": datetime.now(UTC)})
    with counting.record():
        with pytest.raises(Refused, match="deadline expired during preparation"):
            machines.create(expired)
        assert counting.snapshot() == Counts(provider=1, bucket=0)
    payloads = [payload for method, path, payload in provider.asked if method == "POST"]
    assert len([key for key in storage.objects if "/programs/" in key]) == 1
    for payload in payloads:
        assert payload["image"] == STOCK_IMAGE and payload["registry"] == ""
        assert payload["ports"] == ["22/tcp"] and payload["startSsh"] is True
        assert "PUBLIC_KEY" not in payload["env"]  # RunPod injects the account's keys.
        python, option, boot = payload["entrypoint"]
        assert (python, option) == ("python3.12", "-c")
        assert "from etude.launch.provisioner.providers.runpod.pod import main" in boot
        assert "os.environ.pop('ETUDE_GUARDIAN')" in boot
        assert len(boot.encode()) < 512  # below the previously accepted small bootstrap
        assert len(base64.b64decode(payload["env"]["ETUDE_GUARDIAN"])) < 32_000
        assert request.deadline is not None
        assert signed_url_expiry(payload["env"]["ETUDE_PACKAGE_URL"]) == request.deadline.replace(
            microsecond=0
        )


@pytest.mark.parametrize("recover_facts", [False, True])
def test_unreadable_inventory_facts_do_not_block_owned_pod_deletion(
    tmp_path: Path, recover_facts: bool
) -> None:
    storage = Storage()
    market = RunPod(storage, tmp_path)
    market.pods = {
        "foreign": {"id": "foreign", "name": "another-session"},
        "abc123": {"id": "abc123", "name": "etude-7f3a", "createdAt": "invalid"},
    }
    counts = Counting(open_database(launcher_file(tmp_path)))
    machines = RunPodMachines(
        Account(name="runpod", kind="runpod", registry="", storage="west"),
        MachineTemplate(provider="runpod", gpu="NVIDIA L4"),
        RunPodAPI("key", counts.transport("provider", market)),
        Bucket(
            "journal",
            "us-west-2",
            Keys(access_key="fixture", secret_key="fixture"),
            counts.transport("bucket", storage),
        ),
        "test",
    )
    with counts.record():
        assert machines.find("7f3a") == "abc123"
        assert counts.snapshot() == Counts(provider=1, bucket=2)
    if recover_facts:
        market.pods["abc123"] = POD.copy()
        with counts.record():
            allocation = machines.allocation("7f3a")
            assert allocation is not None and allocation.usd_per_hour == Decimal("0.59")
            assert machines.allocation("7f3a") == allocation
            assert counts.snapshot() == Counts(provider=1, bucket=3)
        del market.pods["abc123"]["cost"]
    else:
        market.pods["abc123"]["name"] = "reused"
        with pytest.raises(ProviderUnavailable, match="different pod"):
            machines.end("7f3a")
        market.pods["abc123"]["name"] = "etude-7f3a"
    with counts.record():
        assert machines.end("7f3a") is not None
        assert set(market.pods) == {"foreign"}
        assert counts.snapshot() == Counts(provider=2, bucket=1)


def test_one_cpu_rental_quotes_creates_and_deletes_with_pinned_provider_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Installed programs carry fixed provenance; counts must not depend on local Git history.
    monkeypatch.setattr("etude.launch.provisioner.providers.package.frontier", lambda root: b"{}")
    cpu_pod = {**POD, "cost": 0.24}
    provider = Provider(
        replies={
            "GET catalog/cpus": (
                200,
                {"cpus": [cpu_flavor("cpu3c", 0.03, 2, {"US-KS-2": "HIGH"})]},
            ),
            "POST pods": (200, cpu_pod),
            "GET pods/abc123": (200, cpu_pod),
            "DELETE pods/abc123": (200, None),
        }
    )
    counting = Counting(open_database(launcher_file(tmp_path)))
    bucket = Bucket(
        "journal",
        "us-west-2",
        Keys(access_key="fixture", secret_key="fixture"),
        counting.transport("bucket", Storage()),
    )
    api = RunPodAPI("key", counting.transport("provider", provider))
    account = Account(name="runpod", kind="runpod", registry="unused", storage="west")
    template = MachineTemplate(provider="runpod", vcpus=8, memory_gb=16)
    machines = RunPodMachines(account, template, api, bucket, "test")
    request = MachineRequest(
        session="7f3a",
        deadline=datetime.now(UTC) + timedelta(minutes=5),
        cap_usd=Decimal(1),
        bootstrap=BootstrapLinks(
            url="https://fixture/bootstrap",
            log_url="https://fixture/bootstrap.log",
            worker_log_url="https://fixture/worker.log",
        ),
    )
    with counting.record():
        assert machines.offer().usd_per_hour == Decimal("0.24")
        assert counting.snapshot() == Counts(provider=1)
    with counting.record():
        allocation = machines.create(request)
        assert counting.snapshot() == Counts(provider=2, bucket=3)
    assert allocation.usd_per_hour == Decimal("0.24")
    assert allocation.hardware == CPU(flavor="cpu3c", vcpus=8)
    with counting.record():
        assert machines.end("7f3a") is not None
        assert counting.snapshot() == Counts(provider=2, bucket=1)
    (created,) = [payload for method, _, payload in provider.asked if method == "POST"]
    assert created["cpu"] == {"id": "cpu3c", "vcpuCount": 8} and "gpu" not in created
    assert created["disk"] == 40 and created["image"] == STOCK_IMAGE


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 429])
def test_a_create_refusal_carries_bounded_sanitized_provider_words(
    status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RUNPOD_API_KEY", "private-provider-token")
    api = RunPodAPI(
        "key",
        Provider(
            replies={
                "POST pods": (
                    status,
                    {"detail": "No stock private-provider-token\n\x1b " + "x" * 500},
                )
            }
        ),
    )
    with pytest.raises(Refused) as failure:
        api.create(
            name="etude-7f3a",
            hardware=CPU(flavor="cpu3c", vcpus=2),
            image="r/e@sha256:" + "a" * 64,
            registry="",
            env={},
            disk_gb=40,
            entrypoint=("python3.12",),
        )
    assert str(failure.value).startswith("No stock [redacted]")
    assert len(str(failure.value)) == 300
    assert "\n" not in str(failure.value) and "\x1b" not in str(failure.value)


def test_provider_transport_reads_only_a_bounded_error_body(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(request: object, *, timeout: float | None, context: object) -> None:
        raise urllib.error.HTTPError(
            "https://fixture", 400, "Bad Request", Message(), io.BytesIO(b"x" * 8192)
        )

    monkeypatch.setattr("urllib.request.urlopen", fail)
    reply = send_to_provider("POST", "https://fixture", b"{}", {})
    assert reply.status == 400 and reply.body == b"x" * MAX_ERROR_BYTES
