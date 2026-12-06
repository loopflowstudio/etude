"""EC2 pricing, idempotent acquisition and confirmed teardown over the signed transport."""

import base64
import hashlib
import json
import os
import shlex
import subprocess
from collections import Counter
from datetime import UTC, datetime, timedelta, tzinfo
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from etude.aws import Keys
from etude.launch.errors import Refused
from etude.launch.listing import show_availability
from etude.launch.provisioner.machines import MachineRequest
from etude.launch.provisioner.providers.ec2.api import EC2API
from etude.launch.provisioner.providers.ec2.machines import EC2Machines
from etude.launch.provisioner.providers.host import fetch_boot, user_data
from etude.launch.records import MachineTemplate, OnDemand, Provider
from etude.launch.records import Storage as Place
from etude.launch.scheduler.loop import Scheduler
from etude.launch.scheduler.resources import effective_capacity
from etude.push import MachineGPU, MachineHardware
from etude.s3 import Bucket
from etude.server.keys import EncryptionKeyring, generate_encryption_key
from etude.server.provisioner import rental_services
from etude.transport import HTTPReply
from tests.launch.fake import fixture_join, open_store
from tests.launch.test_runpod_machines import Storage, signed_url_expiry


def _product(rate: str, flavor: str | None = None) -> str:
    dimension = {"one": {"pricePerUnit": {"USD": rate}}}
    return json.dumps(
        {
            "product": {"attributes": {"instanceType": flavor}},
            "terms": {"OnDemand": {"standard": {"priceDimensions": dimension}}},
        }
    )


class Region:
    def __init__(self) -> None:
        self.calls: Counter[str] = Counter()
        self.state: str | None = None
        self.launched = datetime.now(UTC)
        self.volume = True
        self.image_exists = True
        self.quota = 4
        self.spot_price = "0.5"
        self.launches: dict[str, bytes] = {}
        self.extra_prices: tuple[tuple[str, str, str], ...] = ()
        self.full: set[str] = set()  # zones that refuse for capacity
        self.boot = ""

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        assert body
        target = headers.get("x-amz-target", "").split(".")[-1]
        instance = f"""<item><instanceId>i-l4</instanceId><launchTime>{self.launched.isoformat()}</launchTime>
        <instanceState><name>{self.state}</name></instanceState></item>"""
        if target:
            self.calls[target] += 1
            payload: object
            if target == "GetParameter":
                if not self.image_exists:
                    return HTTPReply(400, b"{}", {"x-amzn-errortype": "ParameterNotFound"})
                payload = {"Parameter": {"Value": "ami-gpu"}}
            elif target == "GetServiceQuota":
                payload = {
                    "Quota": {
                        "QuotaName": "All G and VT Spot Instance Requests"
                        if json.loads(body)["QuotaCode"] == "L-3819A6DF"
                        else "Running On-Demand G and VT instances",
                        "Value": self.quota,
                    }
                }
            else:
                filters = {f["Field"]: f["Value"] for f in json.loads(body)["Filters"]}
                if "instanceType" in filters:
                    rates = {"g6.2xlarge": "0.9776", "g6.xlarge": "0.8048"}
                    products = [
                        _product(rates[name], name) for name in filters["instanceType"].split(",")
                    ]
                else:
                    products = [_product("0.08" if "volumeApiName" in filters else "0.005")]
                payload = {"PriceList": products}
            return HTTPReply(200, json.dumps(payload).encode())
        fields = parse_qs(body.decode())
        action = fields["Action"][0]
        self.calls[action] += 1
        if action == "DescribeInstanceTypes":
            items = [
                f"""<item><instanceType>{name}</instanceType>
                <gpuInfo><gpus><item><manufacturer>NVIDIA</manufacturer><name>L4</name><count>1</count></item></gpus><totalGpuMemoryInMiB>24576</totalGpuMemoryInMiB></gpuInfo>
                <vCpuInfo><defaultVCpus>{cpus}</defaultVCpus></vCpuInfo>
                <memoryInfo><sizeInMiB>{cpus * 4096}</sizeInMiB></memoryInfo></item>"""
                for name, cpus in (("g6.2xlarge", 8), ("g6.xlarge", 4))
            ]
            xml = "<instanceTypeSet>" + "".join(items) + "</instanceTypeSet>"
        elif action == "DescribeSpotPriceHistory":
            xml = (
                "<spotPriceHistorySet>"
                + "".join(
                    f"<item><instanceType>g6.xlarge</instanceType><availabilityZone>{zone}</availabilityZone>"
                    f"<spotPrice>{price}</spotPrice><timestamp>{at}</timestamp></item>"
                    for zone, price, at in (
                        ("us-west-2a", "1.2", "2026-11-17T08:00:00Z"),
                        ("us-west-2b", self.spot_price, "2026-11-17T09:00:00Z"),
                        ("us-west-2a", "0.1", "2026-11-17T07:00:00Z"),
                        *self.extra_prices,
                    )
                )
                + "</spotPriceHistorySet>"
            )
        elif action == "RunInstances":
            zone = fields.get("Placement.AvailabilityZone", [""])[0]
            if zone in self.full:
                error = f"<Error><Code>InsufficientInstanceCapacity</Code><Message>no {zone}</Message></Error>"
                return HTTPReply(400, f"<Response><Errors>{error}</Errors></Response>".encode())
            token = fields["ClientToken"][0]
            if token not in self.launches:
                self.launches[token] = body
                self.state = "running"
                self.boot = base64.b64decode(fields["UserData"][0]).decode()
                raise OSError("launch reply lost")
            if self.launches[token] != body:
                raise AssertionError("same token submitted with different EC2 launch parameters")
            xml = f"<instancesSet>{instance}</instancesSet>"
        elif action == "TerminateInstances":
            self.state = "shutting-down"
            xml = ""
        elif action == "DescribeVolumes":
            xml = "<volumeSet><item/></volumeSet>" if self.volume else "<volumeSet/>"
        elif action == "DescribeInstances":
            xml = (
                f"<reservationSet><item><instancesSet>{instance}</instancesSet></item></reservationSet>"
                if self.state
                else "<reservationSet/>"
            )
        else:
            raise AssertionError(action)
        return HTTPReply(200, f'<response xmlns="urn:ec2">{xml}</response>'.encode())


def test_availability_quotes_a_gpu_and_explains_quota_without_creating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    profile = tmp_path / "credentials"
    profile.write_text("[lab]\naws_access_key_id = fixture\naws_secret_access_key = fixture\n")
    monkeypatch.setenv("AWS_PROFILE", "lab")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(profile))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    region = Region()
    store = open_store()
    scheduler = Scheduler(
        store,
        rental_services(
            store,
            store._db,
            lambda: EncryptionKeyring(generate_encryption_key()),
            origin="https://etude.example.invalid",
            read=os.environ.get,
            send=region,
        ),
    )
    scheduler.add_storage(
        Place(name="west", bucket="test", prefix="etude", provider="s3", region="us-west-2")
    )
    scheduler.set_provider(Provider(name="aws", kind="ec2", registry="", storage="west"))
    l4 = MachineTemplate(provider="aws", gpu="L4")
    scheduler.add_ondemand(OnDemand(name="l4", template=l4, max_machines=1))
    listing = scheduler.availability("l4")
    booted = MachineHardware(
        accelerator="cuda", gpus=(MachineGPU(name="L4", memory_gb=23034 / 1024),)
    )
    before = effective_capacity(None, offer=listing.offer.hardware).vram_gb
    after = effective_capacity(None, observed=booted).vram_gb
    assert before is not None and after is not None and 0 < before <= after
    show_availability(listing)
    assert "g6.xlarge: L4 with at least 4 vCPUs, 16 GB at $0.8226/hour" in capsys.readouterr().out
    assert region.calls == {"DescribeInstanceTypes": 1, "GetProducts": 3, "GetServiceQuota": 1}
    region.quota = 0
    show_availability(scheduler.availability("l4"))
    line = capsys.readouterr().out
    assert "none available: AWS quota 'Running On-Demand G and VT instances' is 0 vCPUs" in line
    assert "not rentable now" in line
    assert region.calls["RunInstances"] == 0
    spot = l4.model_copy(update={"spot": True})
    scheduler.add_ondemand(OnDemand(name="interruptible", template=spot))
    show_availability(scheduler.availability("interruptible"))
    assert "All G and VT Spot Instance Requests' is 0 vCPUs" in capsys.readouterr().out
    region.quota = 4
    region.calls.clear()
    show_availability(scheduler.availability("interruptible"))
    assert "$0.5678/hour, spot" in capsys.readouterr().out
    assert region.calls == {
        "DescribeInstanceTypes": 1,
        "GetProducts": 3,
        "GetServiceQuota": 1,
        "DescribeSpotPriceHistory": 1,
    }


def test_unknown_gpu_lists_catalog_names_and_missing_region_needs_no_read() -> None:
    region = Region()
    keys = Keys(access_key="fixture", secret_key="fixture")
    template = MachineTemplate(provider="aws", gpu="NVIDIA L4")
    answer = EC2API(keys, "", region).offer(template, None)
    assert not answer.available and answer.reason and "--data-center" in answer.reason
    assert not region.calls
    answer = EC2API(keys, "us-west-2", region).offer(template, None)
    assert not answer.available and answer.hardware is None
    assert answer.reason == "EC2 has no GPU named 'NVIDIA L4'; it names: L4"
    assert region.calls == {"DescribeInstanceTypes": 1}


@pytest.mark.parametrize(("spot_price", "bid"), [(None, None), ("0.5", "0.55"), ("0.8", "0.8048")])
def test_retry_recovers_one_rental_and_waits_for_guest_shutdown(
    spot_price: str | None, bid: str | None
) -> None:
    region, storage = Region(), Storage()
    keys = Keys(access_key="fixture", secret_key="fixture")
    api = EC2API(keys, "us-west-2", region)
    # All three signed URLs must fit in the 16 KiB provider payload even with
    # a long STS session token.
    session_token = base64.b64encode(hashlib.shake_256(b"session token").digest(1450)).decode()
    bucket = Bucket(
        "test",
        "us-west-2",
        Keys(access_key="fixture", secret_key="fixture", session_token=session_token),
        storage,
    )
    if spot_price:
        region.spot_price = spot_price
    template = MachineTemplate(provider="aws", gpu="L4", spot=spot_price is not None)
    machine = EC2Machines(template, api, None, bucket, "test", issue_join=fixture_join)
    request = MachineRequest(
        session="one",
        deadline=datetime.now(UTC) + timedelta(hours=1),
        startup_deadline=datetime.now(UTC) + timedelta(minutes=10),
        cap_usd=Decimal("1"),
    )
    allocation = machine.create(request)
    assert allocation.id == "i-l4"
    (launch,) = [parse_qs(body.decode()) for body in region.launches.values()]
    if bid is None:
        assert "InstanceMarketOptions.MarketType" not in launch
    else:
        assert launch["InstanceMarketOptions.MarketType"] == ["spot"]
        assert launch["Placement.AvailabilityZone"] == ["us-west-2b"]
        assert launch["InstanceMarketOptions.SpotOptions.MaxPrice"] == [bid]
    assert region.calls["RunInstances"] == 2 and len(region.launches) == 1
    assert len(region.boot.encode()) < 16384
    curl = next(line for line in region.boot.splitlines() if line.startswith("curl "))
    url = shlex.split(curl)[-1]
    assert request.startup_deadline is not None
    assert signed_url_expiry(url) == request.startup_deadline.replace(microsecond=0)
    boot = storage.objects[urlsplit(url).path.lstrip("/")]
    assert b"--gpus all" in boot and b"providers.watchdog" in boot
    join = fixture_join(request.session, request.startup_deadline)
    if any(join.token.encode() in body for body in storage.objects.values()):
        pytest.fail("EC2 retained a raw join token in the bucket")
    for name in ("ETUDE_JOIN_TOKEN", "ETUDE_PACKAGE_URL", "ETUDE_BOOTSTRAP_LOG_URL"):
        assert f"export {name}=" in region.boot
        assert f"export {name}=".encode() not in boot
        assert f"--env {name}".encode() in boot
    assert f"export ETUDE_JOIN_TOKEN={shlex.quote(join.token)}" in region.boot
    assert "export ETUDE_GUARDIAN=" not in region.boot
    package = next(
        line for line in region.boot.splitlines() if line.startswith("export ETUDE_PACKAGE_URL=")
    )
    package_url = shlex.split(package)[-1].partition("=")[2]
    assert request.deadline is not None
    assert signed_url_expiry(package_url) == request.deadline.replace(microsecond=0)
    # A process crash between EC2 accepting the launch and receipt publication
    # leaves only the intent and the tagged instance.
    del storage.objects["test/sessions/one/receipt.json"]
    recovered = EC2Machines(template, api, None, bucket, "test", issue_join=fixture_join)
    assert recovered.create(request) == allocation
    assert region.calls["RunInstances"] == 2
    assert recovered.alive("one")
    assert recovered.end("one") is None
    assert recovered.end("one") is None
    region.state = "terminated"
    assert not recovered.alive("one")
    assert recovered.end("one") is None
    region.volume = False
    assert recovered.end("one") is not None
    assert region.calls["TerminateInstances"] == 1


@pytest.mark.parametrize(
    ("receipt_minutes", "volume", "alive", "volume_reads"),
    [(60, False, False, 2), (60, True, True, 2), (1, False, True, 0), (None, False, True, 0)],
)
def test_empty_inventory_after_launch(
    receipt_minutes: int | None, volume: bool, alive: bool, volume_reads: int
) -> None:
    region, storage = Region(), Storage()
    keys = Keys(access_key="fixture", secret_key="fixture")
    machines = EC2Machines(
        MachineTemplate(provider="aws", gpu="L4"),
        EC2API(keys, "us-west-2", region),
        None,
        Bucket("test", "us-west-2", keys, storage),
        "test",
        issue_join=fixture_join,
    )
    region.launched -= timedelta(minutes=receipt_minutes or 60)
    machines.create(
        MachineRequest(
            session="one",
            deadline=datetime.now(UTC) + timedelta(hours=1),
            cap_usd=Decimal("1"),
        )
    )
    if receipt_minutes is None:
        del storage.objects["test/sessions/one/receipt.json"]
    region.state, region.volume = None, volume
    region.calls.clear()
    assert machines.alive("one") is alive
    assert (machines.end("one") is None) is alive
    assert region.calls == Counter(DescribeInstances=2, DescribeVolumes=volume_reads)


def test_spot_asks_each_zone_its_bid_covers_after_a_capacity_refusal() -> None:
    region, storage = Region(), Storage()
    keys = Keys(access_key="fixture", secret_key="fixture")
    api = EC2API(keys, "us-west-2", region)
    bucket = Bucket("test", "us-west-2", keys, storage)
    # The bid is 0.55: it covers 2c at 0.54 but not 2d at 0.60.
    region.extra_prices = (
        ("us-west-2c", "0.54", "2026-11-17T09:00:00Z"),
        ("us-west-2d", "0.60", "2026-11-17T09:00:00Z"),
    )
    template = MachineTemplate(provider="aws", gpu="L4", spot=True)
    request = MachineRequest(
        session="one",
        deadline=datetime.now(UTC) + timedelta(hours=1),
        cap_usd=Decimal("1"),
    )
    region.full = {"us-west-2b", "us-west-2c"}
    with pytest.raises(Refused, match=r"no us-west-2c \(asked us-west-2b, us-west-2c\)"):
        EC2Machines(template, api, None, bucket, "test", issue_join=fixture_join).create(request)
    assert region.calls["RunInstances"] == 2 and not region.launches
    region.full = {"us-west-2b"}
    region.calls.clear()
    machine = EC2Machines(template, api, None, bucket, "other", issue_join=fixture_join)
    assert machine.create(request).id == "i-l4"
    (launch,) = [parse_qs(body.decode()) for body in region.launches.values()]
    assert launch["Placement.AvailabilityZone"] == ["us-west-2c"]
    assert launch["InstanceMarketOptions.SpotOptions.MaxPrice"] == ["0.55"]
    assert region.calls["RunInstances"] == 3  # 2b refused, 2c's lost reply replayed


def test_missing_host_image_refuses_before_acquisition() -> None:
    region = Region()
    region.image_exists = False
    keys = Keys(access_key="fixture", secret_key="fixture")
    machine = EC2Machines(
        MachineTemplate(provider="aws", gpu="L4"),
        EC2API(keys, "us-west-2", region),
        None,
        Bucket("test", "us-west-2", keys, Storage()),
        "test",
        issue_join=fixture_join,
    )
    request = MachineRequest(
        session="one",
        deadline=datetime.now(UTC) + timedelta(hours=1),
        cap_usd=Decimal("1"),
    )
    with pytest.raises(Refused, match="ParameterNotFound"):
        machine.create(request)
    assert machine.find("one") is None
    assert region.calls["RunInstances"] == 0


def test_startup_window_ending_during_preparation_leaves_no_boot_object(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    region, storage = Region(), Storage()
    keys = Keys(access_key="fixture", secret_key="fixture")
    machine = EC2Machines(
        MachineTemplate(provider="aws", gpu="L4"),
        EC2API(keys, "us-west-2", region),
        None,
        Bucket("test", "us-west-2", keys, storage),
        "test",
        issue_join=fixture_join,
    )
    start = datetime.now(UTC)
    cutoff = start + timedelta(seconds=60)
    now = start

    class Clock:
        @staticmethod
        def now(tz: tzinfo | None = None) -> datetime:
            return now

    def prepare() -> bytes:
        nonlocal now
        now = cutoff
        return b"fixture client archive"

    monkeypatch.setattr("etude.launch.provisioner.providers.startup.program_archive", prepare)
    monkeypatch.setattr("etude.launch.provisioner.providers.ec2.machines.datetime", Clock)
    request = MachineRequest(
        session="one",
        deadline=start + timedelta(hours=1),
        startup_deadline=cutoff,
        cap_usd=Decimal("1"),
    )
    with pytest.raises(Refused, match="EC2 create window expired"):
        machine.create(request)
    assert region.calls["RunInstances"] == 0
    assert not any(method == "PUT" and "/sessions/one/" in key for method, key in storage.asked)


@pytest.mark.parametrize(
    ("seconds", "intact", "started"), [(60, True, True), (60, False, False), (-1, True, False)]
)
def test_host_powers_off_after_work_or_failed_boot(
    tmp_path: Path, seconds: int, intact: bool, started: bool
) -> None:
    payload = b'test -e "$PROOF/armed" && touch "$PROOF/started"\n'
    (tmp_path / "payload").write_bytes(payload)
    # Every host effect is redirected into this directory. The timer and
    # payload run as separate commands, as they do under cloud-init.
    for name, command in {
        "date": "echo 1700000000",
        "systemd-run": 'for arg do case "$arg" in --on-active=*) echo "$arg" > "$PROOF/armed";; esac; done',
        "systemctl": 'test "$*" = "--no-block poweroff" && touch "$PROOF/off"',
        "mktemp": 'echo "$PROOF"',
        "curl": 'test "$1" = --tlsv1.3 && cp "$PROOF/payload" boot',
    }.items():
        path = tmp_path / name
        path.write_text("#!/bin/sh\n" + command + "\n")
        path.chmod(0o700)
    digest = hashlib.sha256(payload if intact else b"changed").hexdigest()
    script = user_data(
        datetime.fromtimestamp(1700000000 + seconds, UTC),
        "systemctl --no-block poweroff",
        fetch_boot("https://signed.invalid/boot", digest),
    )
    env = {**os.environ, "PROOF": str(tmp_path), "PATH": f"{tmp_path}:{os.environ['PATH']}"}
    result = subprocess.run(
        ["/bin/bash"],
        input=script,
        text=True,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        timeout=60,
    )
    assert (result.returncode == 0) == intact
    assert (tmp_path / "off").exists()
    if seconds > 0:
        assert (tmp_path / "armed").read_text().strip() == f"--on-active={seconds}s"
    assert (tmp_path / "started").exists() == started
    assert (tmp_path / "boot").exists() == (seconds > 0)
