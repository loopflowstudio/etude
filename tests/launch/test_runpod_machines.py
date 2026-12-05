"""RunPod end to end with nothing real outside this machine.

Storage and the provider are stand-ins that speak the same HTTP the real ones
do. What runs "in the pod" is the real pod code: the courier in a thread, and
the real session process it starts.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs, unquote, urlsplit

import pytest
from pydantic import ValidationError

from etude import join as machine_join
from etude.aws import Keys
from etude.jobs import continue_from
from etude.launch import client
from etude.launch.executor import Executor, ProviderService
from etude.launch.listing import show_machines, show_runs
from etude.launch.logging import CLOSED, log_to, write_log
from etude.launch.provisioner.machines import OwnedMachine
from etude.launch.provisioner.providers.bootstrap import guard
from etude.launch.provisioner.providers.runpod.api import RunPodAPI
from etude.launch.provisioner.providers.runpod.machines import RunPodMachines
from etude.launch.provisioner.providers.runpod.pod import GuardianAPI
from etude.launch.records import (
    BootstrapLinks,
    Image,
    Machine,
    MachineTemplate,
    OnDemand,
    Pool,
    Provider,
    Status,
)
from etude.launch.records import Storage as Place
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import (
    WORKER_LOG,
    AttemptRecord,
    Bootstrap,
    Finished,
    Packet,
    Work,
    WorkerLog,
    attempt_log,
    log_piece,
)
from etude.launch.storage.bucket import BucketJournal
from etude.launch.storage.files import write
from etude.launch.worker import courier as courier_module
from etude.launch.worker.courier import Courier
from etude.launch.worker.courier import run as run_in_pod
from etude.push import ServerSigner, operator_request
from etude.records import ArtifactRef, Clock
from etude.s3 import Bucket
from etude.server import provisioner
from etude.server.control import PostgresLauncherStore
from etude.server.journal import PostgresJournal
from etude.server.keys import configured_encryption_keyring
from etude.spec import Input, Job, RunRequest, Until
from etude.storage_timeout import StorageUnavailable
from etude.train.tracking import TrainingRun as TrackedRun
from etude.transport import HTTPReply, emit
from tests.experiments import authored
from tests.launch.counting import Counting, Counts, job_text
from tests.launch.fake import Clock as TestClock
from tests.launch.fake import open_store, stage_archives, submit
from tests.postgres import fresh_database
from tests.served import join_host, operating
from tests.train.tracking import open_run

TRAIN = """
echo "seed $ETUDE_SEED to $ETUDE_UNTIL_VALUE"
echo "trained to $ETUDE_UNTIL_VALUE" > "$ETUDE_OUTPUT_DIR/weights.pt"
printf '{"clocks": {"steps": %s}}' "$ETUDE_UNTIL_VALUE" > "$ETUDE_OUTPUT_DIR/etude-result.json"
"""

# A tracked job that resumes from its run's latest checkpoint, or its parent's.
TRACKED = """
import os
from pathlib import Path
from etude.records import Clock
from etude.train.tracking import track
run = track(clocks=[Clock(name='steps', kind='step', meaning='training steps')])
latest = (run._checkpoint_here(_saved_checkpoint) if (_saved_checkpoint := run._latest_record()) is not None else None)
start = 0 if latest is None else int(latest.at["steps"])
kept = "" if latest is None else latest.path.read_text()
target = int(os.environ["ETUDE_UNTIL_VALUE"])
print(f"seed {os.environ['ETUDE_SEED']} from {start} to {target}")
for step in range(start + 1, target + 1):
    run.log({"loss": 1.0 / step}, steps=step)
weights = Path(os.environ["ETUDE_OUTPUT_DIR"]) / "weights.pt"
weights.write_text(kept + f"trained to {target}\\n")
run.checkpoint(weights, steps=target)
run.finish()
"""


@pytest.fixture(autouse=True)
def isolate_download_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "client"))


def signed_url_expiry(url: str) -> datetime:
    query = parse_qs(urlsplit(url).query)
    stamp = datetime.fromisoformat(query["X-Amz-Date"][0])
    return stamp + timedelta(seconds=int(query["X-Amz-Expires"][0]))


class Storage:
    """A bucket in memory, speaking enough of S3's HTTP for the client and the pod.

    It also answers as STS, handing out temporary keys unless `grants` is off.
    """

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.uploads: dict[str, dict[int, bytes]] = {}
        self.asked: list[tuple[str, str]] = []
        self.grants = True
        self.lock = threading.Lock()

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        parts = urlsplit(url)
        key = unquote(parts.path.lstrip("/"))
        query = parse_qs(parts.query, keep_blank_values=True)
        with self.lock:
            self.asked.append((method, key + ("?" + parts.query if parts.query else "")))
            if parts.netloc.startswith("sts."):
                if not self.grants:
                    return HTTPReply(status=403, body=b"<ErrorResponse/>")
                return HTTPReply(
                    status=200,
                    body=b"<GetFederationTokenResponse><GetFederationTokenResult><Credentials><AccessKeyId>ASIATEMPORARY</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken></Credentials></GetFederationTokenResult></GetFederationTokenResponse>",
                )
            if method == "POST" and "uploads" in query:
                upload = f"upload{len(self.uploads)}"
                self.uploads[upload] = {}
                return HTTPReply(
                    status=200, body=f"<Result><UploadId>{upload}</UploadId></Result>".encode()
                )
            if "uploadId" in query:
                held = self.uploads[query["uploadId"][0]]
                if method == "PUT":
                    number = int(query["partNumber"][0])
                    held[number] = body or b""
                    return HTTPReply(status=200, body=b"", headers={"etag": f'"tag{number}"'})
                if method == "POST":
                    assert all(f'"tag{n}"' in (body or b"").decode() for n in held)
                    self.objects[key] = b"".join(held[n] for n in sorted(held))
                del self.uploads[query["uploadId"][0]]
                return HTTPReply(status=200, body=b"")
            if method == "POST":
                boundary = headers["Content-Type"].split("boundary=")[1].encode()
                fields: dict[str, bytes] = {}
                for part in (body or b"").split(b"--" + boundary)[1:-1]:
                    head, _, value = part.partition(b"\r\n\r\n")
                    name = head.split(b'name="')[1].split(b'"')[0].decode()
                    fields[name] = value.removesuffix(b"\r\n")
                self.objects[fields["key"].decode()] = fields["file"]
                return HTTPReply(status=204, body=b"")
            if method == "PUT":
                if headers.get("if-none-match") == "*" and key in self.objects:
                    return HTTPReply(status=412, body=b"")
                self.objects[key] = body or b""
                return HTTPReply(status=200, body=b"")
            if method == "DELETE":
                self.objects.pop(key, None)
                return HTTPReply(status=204, body=b"")
            if "list-type" in query:
                found = sorted(k for k in self.objects if k.startswith(query["prefix"][0]))
                keys = "".join(
                    f"<Contents><Key>{k}</Key><Size>{len(self.objects[k])}</Size></Contents>"
                    for k in found
                )
                page = (
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"<IsTruncated>false</IsTruncated>{keys}</ListBucketResult>"
                )
                return HTTPReply(status=200, body=page.encode())
            if key in self.objects:
                value = self.objects[key]
                if "Range" in headers:
                    start, end = map(int, headers["Range"].removeprefix("bytes=").split("-"))
                    return HTTPReply(
                        status=206,
                        body=value[start : end + 1],
                        headers={
                            "content-range": f"bytes {start}-{end}/{len(value)}",
                            "content-length": str(end - start + 1),
                            "etag": hashlib.sha256(value).hexdigest(),
                        },
                    )
                return HTTPReply(status=200, body=value)
            return HTTPReply(status=404, body=b"")


@dataclass
class RunPod:
    """The provider: it keeps pods, and "boots" each one by running the real pod code."""

    storage: Storage
    root: Path
    pods: dict[str, dict[str, Any]] = field(default_factory=dict)
    creates: int = 0
    boot_on_create: bool = True
    lose_reply: bool = False
    refusal: str | None = None
    available: str = "HIGH"
    envs: list[dict[str, str]] = field(default_factory=list)
    # Pods delete themselves from their own threads while the client reads them.
    lock: threading.Lock = field(default_factory=threading.Lock)

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        with self.lock:
            return self._answer(method, url, body)

    def _delete(self, id: str) -> None:
        with self.lock:
            self._remove_pod(id)

    def _remove_pod(self, id: str) -> None:
        # The guardian and provisioner can race to delete one pod.
        if self.pods.pop(id, None) is not None:
            with self.storage.lock:
                self.storage.asked.append(("TERMINATE", id))

    def boot(self, id: str, bootstrap_url: str) -> None:
        run_in_pod(
            bootstrap_url, lambda: self._delete(id), self.root, send=self.storage, every=0.05
        )

    def _answer(self, method: str, url: str, body: bytes | None) -> HTTPReply:
        path = urlsplit(url).path.removeprefix("/v2/")
        if path == "catalog/gpus":
            here = [{"id": "EU-RO-1", "availability": self.available}]
            gpu = {"id": "NVIDIA L4", "price": {"secure": 0.59}, "dataCenters": here}
            return HTTPReply(200, json.dumps({"gpus": [gpu]}).encode())
        if path == "catalog/cpus":
            here = [{"id": "EU-RO-1", "availability": self.available}]
            cpu = {
                "id": "cpu3g",
                "price": {"securePerVcpu": 0.04},
                "ramGbPerVcpu": 4,
                "vcpu": {"min": 2, "max": 32},
                "dataCenters": here,
            }
            return HTTPReply(200, json.dumps({"cpus": [cpu]}).encode())
        if method == "POST":
            asked = json.loads(body or b"{}")
            assert asked["dataCenterIds"] == ["EU-RO-1"]  # the pool's place is the one asked for
            self.creates += 1
            if self.refusal is not None:
                return HTTPReply(400, json.dumps({"detail": self.refusal}).encode())
            with self.storage.lock:  # one timeline of storage requests and pod creates
                self.storage.asked.append(("CREATE", asked["name"]))
            id = f"pod{self.creates}"
            pod = {"id": id, "name": asked["name"], "cost": 0.59, "status": "RUNNING"}
            pod["createdAt"] = datetime.now(UTC).isoformat()
            self.pods[id] = pod
            env = asked["env"]
            assert not any("KEY" in name or "SECRET" in name for name in env)
            assert asked["ports"] == ["22/tcp"] and asked["startSsh"] is True
            self.envs.append(env)
            if self.boot_on_create:
                threading.Thread(
                    target=self.boot, args=(id, env["ETUDE_BOOTSTRAP_URL"]), daemon=True
                ).start()
            if self.lose_reply:
                self.lose_reply = False
                raise OSError("the reply never arrived")
            return HTTPReply(200, json.dumps(pod).encode())
        if path == "pods":
            paging = {"hasNextPage": False, "nextCursor": None}
            return HTTPReply(
                200, json.dumps({"pods": list(self.pods.values()), "pagination": paging}).encode()
            )
        id = path.removeprefix("pods/")
        if method == "DELETE":
            self._remove_pod(id)
            return HTTPReply(200, b"")
        if id not in self.pods:
            return HTTPReply(404, b"")
        return HTTPReply(200, json.dumps(self.pods[id]).encode())


class BucketObjects:
    """The in-memory bucket as tracking's readers see a bucket (`etude.storage.Storage`)."""

    def __init__(self, storage: Storage, bucket: str) -> None:
        self.storage, self.bucket = storage, bucket
        self.name = f"s3-{bucket}"

    def put(self, key: str, data: bytes) -> None:
        self.storage.objects[key] = data

    def put_file(self, key: str, path: Path) -> None:
        self.storage.objects[key] = path.read_bytes()

    def delete(self, key: str) -> bool:
        return self.storage.objects.pop(key, None) is not None

    def get(self, key: str) -> bytes:
        if key not in self.storage.objects:
            raise FileNotFoundError(key)
        return self.storage.objects[key]

    def get_range(self, key: str, start: int, length: int) -> bytes:
        return self.get(key)[start : start + length]

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def keys(self, prefix: str) -> list[str]:
        return sorted(self.versions(prefix))

    def versions(self, prefix: str) -> dict[str, str]:
        found = self.storage.objects.items()
        return {
            key: hashlib.sha256(body).hexdigest() for key, body in found if key.startswith(prefix)
        }


@dataclass
class Cloud:
    scheduler: Scheduler
    storage: Storage
    provider: RunPod
    store: PostgresLauncherStore
    service: Executor


def cloud(
    tmp_path: Path,
    *,
    delivery_seconds: float | None = None,
    gpu: str | None = "NVIDIA L4",
    spot: bool = False,
    r2: bool = False,
    postgres: str | None = None,
) -> Cloud:
    """A RunPod account and its storage: S3, or R2 without an API token."""
    storage = Storage()
    provider = RunPod(storage, tmp_path / "pod")
    store = open_store(postgres)
    account = Provider(name="runpod", kind="runpod", registry="reg1", storage="west")
    place = (
        Place(name="west", bucket="journals", prefix="etude/t", provider="r2")
        if r2
        else Place(
            name="west", bucket="journals", prefix="etude/t", provider="s3", region="us-west-2"
        )
    )
    template = MachineTemplate(
        provider="runpod",
        gpu=gpu,
        spot=spot,
        vcpus=6,
        memory_gb=48,
        disk_gb=40,
        image=Image(requested="r/e:fixture", resolved="r/e@sha256:" + "a" * 64),
        data_center="EU-RO-1",
    )
    keys = Keys(access_key="access", secret_key="secret")
    bucket = (
        Bucket("journals", "auto", keys, storage, account="account", provider="r2")
        if r2
        else Bucket("journals", "us-west-2", keys, storage)
    )
    service = Executor(
        RunPodMachines(account, template, RunPodAPI("key", provider), bucket, place.prefix),
        None,
        BucketJournal(place, bucket),
    )
    scheduler = Scheduler(
        store,
        {"runpod": ProviderService(lambda held: service, startup_seconds=60)},
        stage_sources=stage_archives(store, lambda name: bucket),
    )
    scheduler.add_storage(place)
    scheduler.set_provider(account)
    scheduler.add_ondemand(
        OnDemand(
            name="l4",
            template=template,
            max_machines=1,
            delivery_seconds=delivery_seconds,
        )
    )
    return Cloud(scheduler, storage, provider, store, service)


def joined_bucket(
    cloud: Cloud,
    postgres: str,
    origin: str,
    root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Scheduler, Storage]:
    """A joined pool consuming signed dispatch, with the courier's HTTP replaced by two buckets."""
    east = Storage()

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        storage = east if urlsplit(url).netloc.startswith("other.") else cloud.storage
        return storage(method, url, body, headers)

    control = PostgresJournal(cloud.store._db, lambda: configured_encryption_keyring(postgres))
    keys = {"AWS_ACCESS_KEY_ID": "access", "AWS_SECRET_ACCESS_KEY": "secret"}

    def pulse(seconds: float) -> None:
        time.sleep(seconds)
        host.heartbeat()

    def reach(machine: Machine | OnDemand) -> Executor:
        assert machine.storage is not None
        journal = provisioner._bucket_journal(
            cloud.store, machine.storage, read=keys.get, send=send
        )
        return Executor(OwnedMachine(), control, journal, control=control)

    scheduler = Scheduler(
        cloud.store,
        {
            "runpod": ProviderService(lambda _: cloud.service, startup_seconds=60),
            "joined": ProviderService(reach, startup_seconds=0),
        },
        sleep=pulse,
        stage_sources=stage_archives(
            cloud.store,
            lambda name: (
                provisioner._bucket_journal(cloud.store, name, read=keys.get, send=send)._bucket
            ),
        ),
    )
    scheduler.add_storage(
        Place(name="east", bucket="other", prefix="etude/e", provider="s3", region="us-east-1")
    )
    scheduler.add_pool(Pool(name="mini", storage="east"))

    def start_courier(
        joined: machine_join._Host, session: Path, packet: Packet, links: BootstrapLinks
    ) -> None:
        session.mkdir(parents=True, exist_ok=True)
        try:
            (session / "start-claim").touch(exist_ok=False)
        except FileExistsError:
            return
        with log_to(session / "courier.log"):
            courier_module._serve(
                links.url, session.parent, send, time.sleep, 0.02, session / "log", ""
            )

    monkeypatch.setattr(machine_join._Host, "_start_courier", start_courier)
    host = join_host(postgres, origin, "mini", root)
    return scheduler, east


def until(scheduler: Scheduler, run: str, phase: str) -> Status:
    for _ in range(400):
        status = scheduler.status(run)
        if status.phase == phase:
            return status
        time.sleep(0.05)
    raise AssertionError(f"run never reached {phase}: {status}")


def released(scheduler: Scheduler, run: str) -> Status:
    """The done run's status once its pod has delivered its last files and deleted itself."""
    for _ in range(400):
        scheduler.tick()
        status = scheduler.status(run)
        if status.rental_ended:
            return status
        time.sleep(0.05)
    raise AssertionError(f"the rental never ended: {status}")


def repository(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "train.sh").write_text(TRAIN)
    for command in (
        ["init", "-q"],
        ["add", "train.sh"],
        ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "train"],
    ):
        subprocess.run(["git", "-C", str(repo), *command], check=True)
    return repo


def test_a_runs_source_is_in_storage_before_any_pod_is_rented_for_it(tmp_path: Path) -> None:
    c = cloud(tmp_path)
    c.scheduler.set_ondemand_max("l4", 2)
    job = Job(
        experiment="capacity",
        command="sh train.sh",
        repo=str(repository(tmp_path)),
        max_hours=0.05,
        max_usd=Decimal(1),
    )
    runs = submit(c.scheduler, job.runs(1, 2), rent="l4", place=True)
    timeline = [(method, key.partition("?")[0]) for method, key in c.storage.asked]
    uploads = [
        i for i, (method, key) in enumerate(timeline) if method == "PUT" and "/sources/" in key
    ]
    creates = [i for i, (method, _) in enumerate(timeline) if method == "CREATE"]
    assert len(uploads) == 1 and len(creates) == 2  # one archive for the cohort, then the pods
    assert uploads[0] < creates[0]
    (key,) = {timeline[i][1] for i in uploads}
    assert key.startswith("etude/t/sources/") and key.endswith(".tar")  # named by digest
    statuses = c.scheduler.wait(*runs, every=0.05, timeout=30)
    assert [s.outcome for s in statuses] == ["succeeded", "succeeded"]


def test_inputs_reach_the_job_by_name_once_and_wrong_bytes_are_refused(tmp_path: Path) -> None:
    c = cloud(tmp_path)
    c.provider.boot_on_create = False

    def settle(run: str) -> Status:
        (attempt,) = c.scheduler.attempts(run)
        (pod,) = c.provider.pods
        # Deliver the inbox and its finish request before booting the simulated pod.
        c.service.finish(attempt.session)
        c.provider.boot(pod, c.provider.envs[-1]["ETUDE_BOOTSTRAP_URL"])
        c.scheduler.tick()
        status = c.scheduler.read(run)
        assert status.rental_ended
        return status

    weights = b"weights from an earlier tournament\n"
    c.storage.objects["shared/weights.pt"] = weights
    given = Input(
        name="weights.pt",
        key="shared/weights.pt",
        sha256=hashlib.sha256(weights).hexdigest(),
        size_bytes=len(weights),
    )
    job = Job(
        experiment="capacity",
        command='cat "$ETUDE_INPUTS_DIR/weights.pt"',
        inputs=(given,),
        max_hours=0.05,
        max_usd=Decimal(1),
        max_attempts=1,
    )
    (run,) = submit(c.scheduler, job, rent="l4", place=True)
    assert settle(run).outcome == "succeeded"
    verified, said = job_text(c.scheduler.logs(refresh=True, run=run)).split("\n", 1)
    assert verified.startswith(f"inputs: verified weights.pt ({len(weights)} bytes, ")
    assert said == weights.decode()
    reads = [k for m, k in c.storage.asked if m == "GET" and k.startswith("shared/weights.pt")]
    assert len(reads) == 1  # one verified download, by the worker, through a scoped link

    wrong = given.model_copy(update={"sha256": hashlib.sha256(b"other").hexdigest()})
    (refused,) = submit(
        c.scheduler,
        job.model_copy(update={"inputs": (wrong,), "max_attempts": 3}),
        rent="l4",
        place=True,
    )
    status = settle(refused)
    assert (status.outcome, status.cause) == ("lost", "input_undelivered")
    assert len(c.scheduler.attempts(refused)) == 1  # a retry would be given the same bytes
    said = job_text(c.scheduler.logs(refresh=True, run=refused))  # the job's command never started
    assert said.startswith("source preparation failed: Undelivered: input weights.pt was not")
    assert (
        c.scheduler._store.run(refused).job != c.scheduler._store.run(run).job
    )  # inputs are identity
    assert c.provider.pods == {}
    with pytest.raises(ValidationError, match="portable relative path"):
        given.model_validate({**given.model_dump(), "name": "../weights.pt"})
    with pytest.raises(ValidationError, match="its own name"):
        job.model_validate({**job.model_dump(), "inputs": [given.model_dump()] * 2})


def tracked_repository(tmp_path: Path) -> Path:
    """A repository whose `train.py` is the `TRACKED` job."""
    repo = repository(tmp_path)
    (repo / "train.py").write_text(TRACKED)
    subprocess.run(["git", "-C", str(repo), "add", "train.py"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid"]
        + ["commit", "-qm", "track"],
        check=True,
    )
    return repo


@pytest.mark.parametrize("delivery_seconds", [None, 60])
def test_a_run_from_a_commit_runs_in_a_pod_and_continues_in_another(
    tmp_path: Path, delivery_seconds: float | None
) -> None:
    c = cloud(tmp_path, delivery_seconds=delivery_seconds)
    repo = tracked_repository(tmp_path)
    job = Job(
        experiment="capacity",
        command=f"{sys.executable} train.py",
        repo=str(repo),
        until=Until.parse("steps=3"),
        max_hours=0.05,
        max_usd=Decimal(1),
    )
    (first,) = submit(c.scheduler, RunRequest(job=job, seed=7), rent="l4", place=True)
    session = c.scheduler.attempts(first)[0].session
    packet = Packet.model_validate_json(
        c.storage.objects[f"etude/t/sessions/{session}/packet.json"]
    )
    deadline = datetime.fromisoformat(c.provider.envs[0]["ETUDE_DEADLINE"])
    assert packet.deadline == deadline
    c.scheduler.wait(first, every=0.05, timeout=30)
    status = released(c.scheduler, first)
    assert (status.outcome, authored(status.clocks)) == ("succeeded", {"steps": 3})
    assert (
        job_text(c.scheduler.logs(refresh=True, run=first)).splitlines()[-1] == "seed 7 from 0 to 3"
    )
    assert c.provider.pods == {}  # the pod deleted itself once its work was delivered

    # The parent's checkpoint, resolved from the bucket, reaches the next pod as an input.
    parent = c.scheduler._store.run(first)
    (second,) = submit(
        c.scheduler,
        continue_from(parent, "steps=7", source=BucketObjects(c.storage, "journals")),
        rent="l4",
        place=True,
    )
    c.scheduler.wait(second, every=0.05, timeout=30)
    status = released(c.scheduler, second)
    assert (status.outcome, authored(status.clocks)) == ("succeeded", {"steps": 7})
    verified, said = job_text(c.scheduler.logs(refresh=True, run=second)).split("\n", 1)
    assert verified.startswith("inputs: verified parent-checkpoint.pt (13 bytes, ")
    assert said.splitlines()[-1] == "seed 7 from 3 to 7"
    (attempt,) = c.store.attempts(run=second)
    key = f"etude/t/{second}/attempts/{attempt.id}/weights.pt"
    assert c.storage.objects[key] == b"trained to 3\ntrained to 7\n"
    assert c.provider.creates == 2 and c.provider.pods == {}

    # The journal retains the rental deadline when a delivery allowance is set.
    session = c.scheduler.attempts(second)[-1].session
    sent = json.loads(c.storage.objects[f"etude/t/sessions/{session}/packet.json"])
    pod_deadline = datetime.fromisoformat(c.provider.envs[-1]["ETUDE_DEADLINE"])
    assert datetime.fromisoformat(sent["deadline"]) == pod_deadline
    assert "access_deadline" not in sent
    assert sent["delivery_seconds"] == delivery_seconds

    held = next(r for r in c.store.rentals() if r.machine == status.machine or "")
    machine = c.store.machine(held.machine)
    assert ((machine.kind != "rented"), machine.provider_id, machine.deleted_at is not None) == (
        False,
        "pod2",
        True,
    )
    folder = f"etude/t/sessions/{session}/"
    keys = [k.removeprefix(folder) for k in c.storage.objects if k.startswith(folder)]
    # The pod was deleted after its end note and the tail of its log arrived.
    assert {"packet.json", "bootstrap.json", "inbox.json", "receipt.json"} <= set(keys)
    assert {"out/ended", "out/worker-log.json"} <= set(keys)
    # Everything about the run is in its own folder, whichever machine wrote it.
    attempt_id = c.scheduler.attempts(second)[0].id
    folder = f"etude/t/{second}/"
    keys = [k.removeprefix(folder) for k in c.storage.objects if k.startswith(folder)]
    assert {f"attempts/{attempt_id}.json", log_piece(attempt_log(attempt_id), 0)} <= set(keys)
    assert {"run.json", "checkpoints/steps-7.json", "checkpoints/steps-7.pt"} <= set(keys)


def test_a_pods_checkpoint_reaches_a_joined_worker_in_another_bucket(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    postgres = fresh_database()
    c = cloud(tmp_path, postgres=postgres)
    job = Job(
        experiment="capacity",
        command=f"{sys.executable} train.py",
        repo=str(tracked_repository(tmp_path)),
        until=Until.parse("steps=3"),
        max_hours=0.05,
        max_usd=Decimal(1),
    )
    (first,) = submit(c.scheduler, RunRequest(job=job, seed=7), rent="l4", place=True)
    assert released(c.scheduler, first).outcome == "succeeded"
    assert c.provider.pods == {}  # nothing holds the parent's folder but the bucket
    folder = f"etude/t/{first}/"
    assert folder + "out.json" in c.storage.objects
    parent = c.scheduler._store.run(first)
    source = BucketObjects(c.storage, "journals")
    with operating(postgres, monkeypatch) as origin:
        scheduler, east = joined_bucket(c, postgres, origin, tmp_path / "mini", monkeypatch)
        for until in ("steps=7", "steps=5"):
            (run,) = submit(
                scheduler, continue_from(parent, until, source=source), "mini", place=True
            )
            (status,) = scheduler.wait(run, every=0.05, timeout=30)
            assert (status.outcome, authored(status.clocks)) == (
                "succeeded",
                {"steps": int(until[6:])},
            )
            assert all(a.machine == "mini-host" for a in scheduler.attempts(run))
            shown = job_text(scheduler.logs(refresh=True, run=run))
            assert "inputs: verified parent-checkpoint.pt (13 bytes, " in shown
            assert shown.splitlines()[-1] == f"seed 7 from 3 to {until[6:]}"
            assert east.objects[f"etude/e/{run}/checkpoints/steps-{until[6:]}.pt"] == (
                f"trained to 3\ntrained to {until[6:]}\n".encode()
            )

    # The second courier reused the first verified download. The producer's
    # folder was never copied wholesale to the destination bucket or host.
    assert (
        sum(
            m == "GET" and key.startswith(folder + "checkpoints/steps-3.pt?")
            for m, key in c.storage.asked
        )
        == 1
    )
    assert not any(key.startswith(f"etude/e/{first}/") for key in east.objects)
    assert not (tmp_path / "mini/track" / first).exists()


def test_joined_history_keeps_its_storage_after_the_pool_moves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    postgres = fresh_database()
    cloud_fixture = cloud(tmp_path, postgres=postgres)
    job = Job(
        experiment="capacity",
        command=f"{sys.executable} train.py",
        repo=str(tracked_repository(tmp_path)),
        until=Until.parse("steps=3"),
        max_hours=1,
        max_attempts=2,
    )
    root = tmp_path / "mini"
    with operating(postgres, monkeypatch) as origin:
        scheduler, east = joined_bucket(cloud_fixture, postgres, origin, root, monkeypatch)
        (run,) = submit(scheduler, RunRequest(job=job, seed=7), "mini")
        (first,) = scheduler.wait(run, every=0.05, timeout=30)
        assert first.outcome == "succeeded"
        prior = scheduler._store.run(run)
        old_path = f"etude/e/{run}/checkpoints/steps-3.pt"
        assert east.objects[old_path] == b"trained to 3\n"

        signer = ServerSigner.configured()
        assert signer is not None
        operator_request(signer, "PUT", "/api/pools/mini", body={"storage": "west"})
        assert cloud_fixture.store.machine("mini-host").storage == "west"

        def open_bucket(name: str, provider: str, *, region: str | None = None) -> Bucket:
            assert name == "other" and provider == "s3" and region is not None
            return Bucket(name, region, Keys(access_key="a", secret_key="s"), east)

        monkeypatch.setattr(client, "open_bucket", open_bucket)
        assert (
            client.fetch(run, "weights.pt", tmp_path / "fetched").read_bytes() == b"trained to 3\n"
        )
        assert job_text(client.logs(run=run)).splitlines()[-1] == "seed 7 from 0 to 3"

        # Simulate a log that wasn't retained at settlement. The ended session still points east.
        attempt = scheduler.attempts(run)[0]
        cloud_fixture.store._db.execute(
            "DELETE FROM log_streams WHERE id=%s", (f"{attempt.session}/{attempt.id}",)
        )
        assert (
            job_text(scheduler.logs(run=run, refresh=True)).splitlines()[-1] == "seed 7 from 0 to 3"
        )

        revised = job.model_copy(update={"until": Until.parse("steps=7")})
        submit(scheduler, RunRequest(job=revised, seed=7, id=run, resume=True), "mini")
        (resumed,) = scheduler.wait(run, every=0.05, timeout=30)
        assert (resumed.outcome, authored(resumed.clocks)) == ("succeeded", {"steps": 7})
        assert scheduler._store.run(run).uid == prior.uid
        west = cloud_fixture.storage
        assert west.objects[f"etude/t/{run}/checkpoints/steps-7.pt"] == (
            b"trained to 3\ntrained to 7\n"
        )

        # Restore copied the latest state, but the explicit old locator still wins
        # if the old checkpoint is no longer in the producer's new bucket.
        west.objects.pop(f"etude/t/{run}/checkpoints/steps-3.pt", None)
        earlier = continue_from(
            scheduler._store.run(run), "steps=5", source=BucketObjects(east, "other"), ordinal=1
        )
        (child,) = submit(scheduler, earlier, "mini")
        (continued,) = scheduler.wait(child, every=0.05, timeout=30)
        assert (continued.outcome, authored(continued.clocks)) == ("succeeded", {"steps": 5})
        (attempt,) = scheduler.attempts(child)
        bootstrap = Bootstrap.model_validate_json(
            west.objects[f"etude/t/sessions/{attempt.session}/bootstrap.json"]
        )
        (checkpoint,) = bootstrap.fetch.inputs
        located = urlsplit(checkpoint.url)
        assert located.hostname is not None and located.hostname.startswith("other.")
        assert unquote(located.path) == "/" + old_path
        assert west.objects[f"etude/t/{child}/checkpoints/steps-5.pt"] == (
            b"trained to 3\ntrained to 5\n"
        )
        assert not any(
            method == "GET" and key.startswith(f"etude/t/{run}/checkpoints/steps-3.pt?")
            for method, key in west.asked
        )


@pytest.mark.parametrize("change", [None, b"other bytes\n", b"trained to 9\n"])
def test_a_checkpoint_gone_or_changed_in_the_bucket_ends_the_attempt_undelivered_without_retrying(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: bytes | None,
) -> None:
    postgres = fresh_database()
    c = cloud(tmp_path, postgres=postgres)
    job = Job(
        experiment="capacity",
        command=f"{sys.executable} train.py",
        repo=str(tracked_repository(tmp_path)),
        until=Until.parse("steps=3"),
        max_hours=0.05,
        max_usd=Decimal(1),
        max_attempts=3,
    )
    (first,) = submit(c.scheduler, RunRequest(job=job, seed=7), rent="l4", place=True)
    assert released(c.scheduler, first).outcome == "succeeded"
    key = f"etude/t/{first}/checkpoints/steps-3.pt"
    child = continue_from(
        c.scheduler._store.run(first), "steps=5", source=BucketObjects(c.storage, "journals")
    )
    if change is None:
        del c.storage.objects[key]
    else:
        c.storage.objects[key] = change

    with operating(postgres, monkeypatch) as origin:
        scheduler, east = joined_bucket(c, postgres, origin, tmp_path / "mini", monkeypatch)
        (run,) = submit(scheduler, child, "mini")
        (status,) = scheduler.wait(run, every=0.05, timeout=30)
        assert (status.outcome, status.cause, status.attempts) == ("lost", "input_undelivered", 1)
        assert not any(name.startswith(f"etude/e/{run}/checkpoints/") for name in east.objects)
        for _ in range(3):
            scheduler.tick()
    assert sum(m == "GET" and target.startswith(key + "?") for m, target in c.storage.asked) == 1


def test_a_lost_create_reply_finds_the_pod_by_name_and_never_asks_twice(tmp_path: Path) -> None:
    c = cloud(tmp_path)
    c.provider.lose_reply = True
    (one,) = submit(
        c.scheduler,
        Job(experiment="capacity", command="echo hi", max_hours=0.05, max_usd=Decimal(1)),
        rent="l4",
    )
    c.scheduler.tick()
    assert c.scheduler.read(one).phase == "renting"
    (status,) = c.scheduler.wait(one, every=0.05, timeout=30)
    assert status.outcome == "succeeded" and c.provider.creates == 1


@pytest.mark.parametrize(
    ("gpu", "shown"),
    [("NVIDIA L4", "NVIDIA L4 with at least 6 vCPUs, 48 GB"), (None, "cpu3g 16 vCPUs")],
)
def test_machines_and_status_show_the_hardware_rented(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], gpu: str | None, shown: str
) -> None:
    # Without a GPU, 6 vCPUs and 48 GB round up to the 16 vCPU size of a 4 GB/vCPU flavor.
    c = cloud(tmp_path, gpu=gpu)
    (one,) = submit(
        c.scheduler,
        Job(experiment="capacity", command="true", max_hours=0.05, max_usd=Decimal(1)),
        rent="l4",
        place=True,
    )
    (status,) = c.scheduler.wait(one, every=0.05, timeout=30)
    assert status.outcome == "succeeded"
    capsys.readouterr()
    show_runs([s for s in c.scheduler.standing() if s.record.id == one])
    show_machines(c.scheduler.machine_statuses(ended=True))
    run_line, machine_line = capsys.readouterr().out.splitlines()
    assert f"machine {status.machine} ({shown})" in run_line
    # `wait` returned, so the rented machine is already confirmed deleted.
    assert machine_line.startswith(f"{status.machine}  l4  deleted, {shown}, rented, ended ")


def test_runpod_spot_reports_why_it_cannot_rent(tmp_path: Path) -> None:
    account = cloud(tmp_path, spot=True)
    answer = account.scheduler.availability("l4")
    assert not answer.rentable and answer.refusal == "Etude rents no spot machines from RunPod"


def test_no_stock_leaves_work_queued_and_cancel_reaches_a_running_pod(tmp_path: Path) -> None:
    c = cloud(tmp_path)
    c.provider.available = "NONE"

    (one,) = submit(
        c.scheduler,
        Job(
            experiment="capacity",
            command="sleep 30",
            max_hours=0.05,
            max_usd=Decimal(1),
            max_attempts=2,
        ),
        rent="l4",
        place=True,
    )
    assert c.provider.creates == 0
    assert not c.scheduler.attempts(one)
    assert "no available machines" in str(c.scheduler.read(one))
    c.provider.available = "HIGH"
    clock = TestClock()
    clock.now = datetime.now(UTC)
    clock.advance(61)
    c.scheduler._clock = clock
    until(c.scheduler, one, "running")
    c.scheduler.cancel(one)
    status = until(c.scheduler, one, "done")
    assert (status.outcome, status.attempts, c.provider.creates) == ("cancelled", 1, 1)
    until_gone = time.monotonic() + 10
    while c.provider.pods and time.monotonic() < until_gone:
        c.scheduler.tick()
        time.sleep(0.05)
    assert c.provider.pods == {}


def test_r2_without_grant_keys_refuses_startup_before_renting(
    tmp_path: Path,
) -> None:
    c = cloud(tmp_path, r2=True)
    (run,) = submit(
        c.scheduler,
        Job(experiment="capacity", command="true", max_hours=0.05, max_usd=Decimal(1)),
        rent="l4",
        place=True,
    )
    assert c.provider.creates == 0
    assert "R2_API_TOKEN" in str(c.scheduler.read(run))
    # Refused, not unknown: no pod was asked for, so none is looked for later.
    (session,) = c.store.sessions()
    assert session.refused_at is not None and session.provider_id is None
    assert not any(key.endswith("packet.json") for key in c.storage.objects)


def test_a_kept_session_takes_work_through_its_inbox(tmp_path: Path) -> None:
    c = cloud(tmp_path)
    machine = c.scheduler.rent("l4", hours=0.05)
    (first,) = submit(
        c.scheduler,
        Job(experiment="capacity", command="echo one", max_hours=0.01, max_usd=Decimal(1)),
        rent="l4",
        place=True,
    )
    (status,) = c.scheduler.wait(first, every=0.05, timeout=30)
    (second,) = submit(
        c.scheduler,
        Job(experiment="capacity", command="echo two", max_hours=0.01, max_usd=Decimal(1)),
        rent="l4",
        place=True,
    )
    (again,) = c.scheduler.wait(second, every=0.05, timeout=30)
    assert (status.outcome, again.outcome) == ("succeeded", "succeeded")
    assert status.machine == again.machine == machine and c.provider.creates == 1
    assert (
        job_text(c.scheduler.logs(refresh=True, run=second)) == "two\n"
        and len(c.provider.pods) == 1
    )
    c.store.request_terminate(machine, c.scheduler.now())
    c.scheduler.tick()
    assert c.store.machine(machine).deleted_at is not None and c.provider.pods == {}


def test_the_guardian_deletes_the_pod_at_the_deadline_or_when_the_dollars_run_out() -> None:
    start = datetime(2026, 10, 11, 12, 0, tzinfo=UTC)

    def deleted_at(cost: float, max_usd: str, reply: int = 200) -> float:
        """Seconds after the pod was created at which the guardian deleted it."""
        elapsed = [0.0]
        deletes: list[float] = []
        fact = {"id": "pod1", "name": "etude-r", "cost": cost, "status": "RUNNING"}
        fact["createdAt"] = start.isoformat()

        def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
            if method == "DELETE":
                deletes.append(elapsed[0])
                if len(deletes) < 3:
                    raise OSError("the provider is unreachable")  # it keeps trying
                return HTTPReply(200, b"")
            return HTTPReply(reply, json.dumps(fact).encode())

        guard(
            GuardianAPI("pod-key", send),
            "pod1",
            start + timedelta(hours=1),
            Decimal(max_usd),
            sleep=lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds),
            now=lambda: start + timedelta(seconds=elapsed[0]),
            monotonic=lambda: elapsed[0],
        )
        assert len(deletes) == 3
        return deletes[0]

    assert deleted_at(0.59, "5") == 3600  # dollars to spare: the deadline decides
    assert 1790 <= deleted_at(1.18, "0.59") <= 1800  # dearer than quoted: half the time
    assert deleted_at(0.59, "5", reply=503) == 3600  # price unknown: the deadline still holds


def test_shared_inputs_are_prepared_once(tmp_path: Path) -> None:
    repo = repository(tmp_path)
    commit = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    storage = Storage()
    counting = Counting(open_store())
    journal = BucketJournal(
        Place(name="west", bucket="journal", prefix="test", provider="s3", region="us-west-2"),
        Bucket(
            "journal",
            "us-west-2",
            Keys(access_key="access", secret_key="secret", session_token="temporary"),
            counting.transport("bucket", storage),
        ),
    )
    work = Work(
        attempt="a",
        command="true",
        limit_seconds=30,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=str(repo),
        commit=commit,
        run="one",
    )
    packet = Packet(
        session="shared",
        deadline=None,
        work=(work, work.model_copy(update={"attempt": "b", "run": "two"})),
    )
    with counting.record():
        journal.prepare(packet)
    # Packet, one source publication/upload, inbox, bootstrap.
    assert counting.snapshot() == Counts(bucket=5, git=1)
    bootstrap = Bootstrap.model_validate_json(
        storage.objects["test/sessions/shared/bootstrap.json"]
    )
    assert len(bootstrap.fetch.sources) == 1 and not bootstrap.fetch.inputs
    source = bootstrap.fetch.sources[commit]
    archive = storage.objects[f"test/sources/{source.sha256}.tar"]  # shared by every session
    assert (source.sha256, source.size_bytes) == (hashlib.sha256(archive).hexdigest(), len(archive))
    with counting.record():
        journal.stage(str(repo), commit)  # already staged: no git, no bucket
    assert counting.snapshot() == Counts()


@pytest.mark.parametrize("seconds", [360, 30 * 3600])
def test_a_rented_sessions_grants_last_until_its_deadline(tmp_path: Path, seconds: int) -> None:
    class Federation(Storage):
        def __init__(self) -> None:
            super().__init__()
            self.durations: list[int] = []

        def __call__(
            self, method: str, url: str, body: bytes | None, headers: dict[str, str]
        ) -> HTTPReply:
            if urlsplit(url).netloc.startswith("sts."):
                self.durations.append(int(parse_qs((body or b"").decode())["DurationSeconds"][0]))
            return super().__call__(method, url, body, headers)

    storage = Federation()
    clock = TestClock()
    repo = repository(tmp_path)
    commit = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    weights = b"fixture weights"
    storage.objects["test/one/out/weights.pt"] = weights
    journal = BucketJournal(
        Place(name="west", bucket="journal", prefix="test", provider="s3", region="us-west-2"),
        Bucket(
            "journal",
            "us-west-2",
            Keys(access_key="access", secret_key="secret"),
            storage,
            clock=clock,
        ),
    )
    work = Work(
        attempt="a",
        command="true",
        limit_seconds=30 * 3600,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=str(repo),
        commit=commit,
        run="one",
        resumes=True,
        inputs=(
            Input(
                name="weights.pt",
                key="test/one/out/weights.pt",
                sha256=hashlib.sha256(weights).hexdigest(),
                size_bytes=len(weights),
            ),
        ),
    )
    deadline = clock() + timedelta(seconds=seconds)
    links = journal.prepare(Packet(session="long", deadline=deadline, work=(work,)))
    # The session's own folder and its run's, subject to the STS minimum.
    assert storage.durations == [max(900, seconds)] * 2
    bootstrap = Bootstrap.model_validate_json(storage.objects["test/sessions/long/bootstrap.json"])
    for url in (
        links.url,
        links.log_url,
        links.worker_log_url,
        bootstrap.inbox_url,
        bootstrap.fetch.sources[commit].url,
        bootstrap.fetch.inputs[0].url,
        bootstrap.restore["one/out/weights.pt"],
    ):
        assert signed_url_expiry(url) == deadline


def test_lost_start_receipt_reply_cannot_leave_unreported_running_code(tmp_path: Path) -> None:
    class LostReceipt(Storage):
        def __call__(
            self, method: str, url: str, body: bytes | None, headers: dict[str, str]
        ) -> HTTPReply:
            response = super().__call__(method, url, body, headers)
            if method in ("POST", "PUT") and "test/sessions/r/out/receipt" in self.objects:
                return HTTPReply(status=503, body=b"")
            return response

    storage = LostReceipt()
    bucket = Bucket("journal", "us-west-2", Keys(access_key="access", secret_key="secret"), storage)
    journal = BucketJournal(
        Place(name="west", bucket="journal", prefix="test", provider="s3", region="us-west-2"),
        bucket,
    )
    work = Work(
        attempt="a",
        command="echo ran",
        limit_seconds=30,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=None,
        commit=None,
        run="run-a",
    )
    packet = Packet(session="r", deadline=datetime.now(UTC) + timedelta(minutes=1), work=(work,))
    bootstrap = journal.prepare(packet)
    with pytest.raises(StorageUnavailable):
        run_in_pod(bootstrap.url, lambda: None, tmp_path, send=storage, every=0.01)
    assert "test/sessions/r/out/receipt" in storage.objects
    assert not (tmp_path / "r" / "attempts").exists()


def test_tracking_files_reach_storage_while_the_job_runs(tmp_path: Path) -> None:
    c = cloud(tmp_path)
    script = tmp_path / "train.py"
    script.write_text(
        """import time
from etude.records import Clock
from etude.train.tracking import track
run = track(clocks=[Clock(name='steps', kind='step', meaning='training steps')])
run.log({"loss": 0.5}, steps=1)
time.sleep(30)
"""
    )
    (run,) = submit(
        c.scheduler,
        Job(
            experiment="capacity",
            command=f"{sys.executable} {script}",
            max_hours=0.05,
            max_usd=Decimal(1),
        ),
        rent="l4",
        place=True,
    )
    until(c.scheduler, run, "running")
    rows = f"etude/t/{run}/metrics/"
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        sealed = [key for key in c.storage.objects if key.startswith(rows) and key.endswith(".blk")]
        if sealed:
            break
        time.sleep(0.05)
    assert sealed
    assert b'"loss"' in c.storage.objects[sealed[0]]
    assert c.scheduler.read(run).phase == "running"
    c.scheduler.cancel(run)
    assert c.scheduler.wait(run, every=0.05, timeout=10)[0].outcome == "cancelled"


def machine(tmp_path: Path, storage: Storage, *, run: str = "run1") -> tuple[Courier, Path, Path]:
    """A courier on a rented machine with one running attempt, and that run's tracking folder."""
    held = Bucket("b", "us-east-1", Keys(access_key="AKIA", secret_key="secret"), storage)
    until = datetime.now(UTC) + timedelta(hours=1)
    access = held.grant(f"etude/{run}/", until, run)
    home = tmp_path / "pod/sessions/r"
    attempt = home / "attempts/a1"
    (attempt / "outputs").mkdir(parents=True)
    (attempt / "run").write_text(run)
    tracked = tmp_path / "pod/track" / run
    (tracked / "metrics").mkdir(parents=True)
    session = held.grant("etude/sessions/r/out/", until, "r")
    courier = Courier(home, session, "unused", storage, {run: access}, home / "worker.log")
    return courier, attempt, tracked


def test_a_twelve_hour_log_is_sent_once_in_a_few_hundred_pieces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage = Storage()
    courier, attempt, _ = machine(tmp_path, storage)
    now = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    log = attempt / "log"
    log.write_bytes(b"")
    # A line a second, carried every 15 seconds (the machine's loop carries every 3).
    with log.open("ab") as job:
        for second in range(12 * 3600):
            job.write(f"step {second}\n".encode())
            if second % 15 == 0:
                job.flush()
                now[0] = float(second)
                courier.carry_out()
    (attempt / "finished.json").write_text(_finished())
    (courier._home / "session.log").touch()
    courier.carry_out(final=True)
    folder = "etude/run1/attempts/"
    pieces = sorted(k for k in storage.objects if k.startswith(folder + "a1.log/"))
    puts = [key for method, key in storage.asked if method in ("PUT", "POST")]
    # Each piece is written once, so the bytes sent are the log's bytes, once.
    assert sorted(key for key in puts if key in pieces) == pieces
    assert b"".join(storage.objects[key] for key in pieces) == log.read_bytes()
    # The record is rewritten only to name a new piece, the last with its ending,
    # plus once when the job exits, so its exit is stored before its files.
    assert (len(pieces), puts.count(folder + "a1.json")) == (197, 198)
    record = AttemptRecord.model_validate_json(storage.objects[folder + "a1.json"])
    assert ["etude/run1/" + key for key in record.log_pieces("a1")] == pieces


def test_a_delivered_attempt_record_can_have_the_same_size_and_mtime_as_its_exit_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage = Storage()
    courier, attempt, _ = machine(tmp_path, storage)

    def write_on_same_tick(path: Path, text: str) -> None:
        write(path, text)
        if path == attempt / "record.json":
            os.utime(path, (1, 1))

    monkeypatch.setattr(courier_module, "write", write_on_same_tick)
    # With a three-digit log end, null -> [100] offsets false -> true.
    body = b"x" * 99 + b"\n"
    (attempt / "log").write_bytes(body)
    (attempt / "finished.json").write_text(_finished())

    courier.carry_out()

    prefix = "etude/run1/"
    record = AttemptRecord.model_validate_json(storage.objects[prefix + "attempts/a1.json"])
    assert record.delivered
    (piece,) = record.log_pieces("a1")
    assert storage.objects[prefix + piece] == body


def test_a_growing_worker_log_is_sent_once_in_appended_pieces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Writes(Storage):
        """Counts the times each object is written, whether by PUT or by form."""

        def __init__(self) -> None:
            super().__init__()
            self.writes: Counter[str] = Counter()

        def __call__(
            self, method: str, url: str, body: bytes | None, headers: dict[str, str]
        ) -> HTTPReply:
            before = dict(self.objects)
            reply = super().__call__(method, url, body, headers)
            self.writes.update(k for k, v in self.objects.items() if before.get(k) is not v)
            return reply

    storage = Writes()
    courier, _, _ = machine(tmp_path, storage)
    now = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    log = courier._home / "worker.log"
    # A line every ten seconds for two hours, carried every fifteen.
    with log_to(log):
        for second in range(0, 2 * 3600, 5):
            if second % 10 == 0:
                write_log("inbox", f"{second} work, 0 to stop")
            if second % 15 == 0:
                now[0] = float(second)
                courier.carry_out()
        write_log("worker", CLOSED)
        courier.carry_out(final=True)
    out = "etude/sessions/r/out/"
    pieces = sorted(k for k in storage.objects if k.startswith(out + WORKER_LOG + "/"))
    # Each piece is sent once, so the bytes sent are the log's new bytes, each once,
    # where a whole upload every fifteen seconds sent the log hundreds of times over.
    assert all(storage.writes[key] == 1 for key in pieces)
    assert b"".join(storage.objects[key] for key in pieces) == log.read_bytes()
    # The record is rewritten only to name a new piece.
    assert (len(pieces), storage.writes[out + "worker-log.json"]) == (77, 77)
    record = WorkerLog.model_validate_json(storage.objects[out + "worker-log.json"])
    assert [out + key for key in record.pieces()] == pieces


def test_a_finished_rental_delivers_its_end_and_log_tail_before_it_is_deleted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ETUDE_STORAGE_TIMEOUT_SECONDS", "120")
    monkeypatch.setenv("ETUDE_STORAGE_BYTES_PER_SECOND", "524288")
    c = cloud(tmp_path)
    (run,) = submit(
        c.scheduler,
        Job(experiment="capacity", command="echo done", max_hours=0.05, max_usd=Decimal(1)),
        rent="l4",
        place=True,
    )
    c.scheduler.wait(run, every=0.05, timeout=30)
    released(c.scheduler, run)
    timeline = [(method, key.partition("?")[0]) for method, key in c.storage.asked]
    session = c.scheduler.attempts(run)[0].session
    out = f"etude/t/sessions/{session}/out/"
    sent = [i for i, (method, key) in enumerate(timeline) if method in ("PUT", "POST")]
    (terminated,) = [i for i, (method, _) in enumerate(timeline) if method == "TERMINATE"]
    (ended,) = [i for i in sent if timeline[i][1] == out + "ended"]
    tail = max(i for i in sent if timeline[i][1].startswith(out + WORKER_LOG + "/"))
    # The log's last piece, and the record naming it, arrive before the end receipt,
    # and the machine is deleted only after that.
    named = max(i for i in sent if timeline[i][1] == out + "worker-log.json")
    assert tail < named < ended < terminated
    worker = next(
        s for s in c.scheduler.logs(refresh=True, run=run).streams if s.producer == "worker"
    )
    assert worker.complete and worker.text.rstrip().endswith(CLOSED)
    assert c.provider.envs[-1]["ETUDE_STORAGE_TIMEOUT_SECONDS"] == "120"
    assert c.provider.envs[-1]["ETUDE_STORAGE_BYTES_PER_SECOND"] == "524288"


def test_output_printed_during_an_upload_waits_for_the_next_piece(tmp_path: Path) -> None:
    class Printing(Storage):
        """The job prints a line while each piece of its log is on the way."""

        def __call__(
            self, method: str, url: str, body: bytes | None, headers: dict[str, str]
        ) -> HTTPReply:
            if method == "PUT" and ".log/" in url:
                with log.open("ab") as job:
                    job.write(b"printed meanwhile\n")
            return super().__call__(method, url, body, headers)

    storage = Printing()
    courier, attempt, _ = machine(tmp_path, storage)
    log = attempt / "log"
    log.write_bytes(b"first\n")
    courier.carry_out()
    pieces = [k for k in storage.objects if ".log/" in k]
    assert [storage.objects[k] for k in pieces] == [b"first\n"]


def test_a_machine_deletes_only_uploaded_files_in_the_removal_note(tmp_path: Path) -> None:
    storage = Storage()
    courier, _, tracked = machine(tmp_path, storage)
    # Names are deliberately not tracking block names: only the job knows them.
    recent = ["metrics/first", "metrics/second"]
    for name in recent:
        (tracked / name).write_bytes(b"recent")
    courier.carry_out()
    out = "etude/run1/"
    assert {out + name for name in recent} <= set(storage.objects)
    # Tracking joins the two into one permanent block and removes them.
    joined = "metrics/joined"
    (tracked / joined).write_bytes(b"joined")
    for name in recent:
        (tracked / name).unlink()
    (tracked / "metrics/newer").write_bytes(b"newer")
    storage.objects[out + "not-ours"] = b"another uploader"
    (tracked / "metrics/w.removed").write_text(
        "\n".join([*recent, "not-ours", "../other-run/file", ""])
    )
    courier.carry_out()
    blocks = sorted(
        key.removeprefix(out)
        for key in storage.objects
        if key.startswith(out) and not key.startswith(out + "attempts/")
    )
    assert blocks == [joined, "metrics/newer", "metrics/w.removed", "not-ours"]
    assert sum(method == "DELETE" for method, _ in storage.asked) == 2
    requests = len(storage.asked)
    courier.carry_out()
    assert len(storage.asked) == requests  # successfully deleted paths are forgotten


def test_a_machine_without_keys_keeps_every_block_and_still_delivers(tmp_path: Path) -> None:
    storage = Storage()
    storage.grants = False  # AWS would not issue keys; the machine has the form alone
    courier, attempt, tracked = machine(tmp_path, storage)
    writer = "0123456789ab"
    (tracked / f"metrics/1-00000000-00000007-{writer}.blk").write_bytes(b"recent")
    courier.carry_out()
    (tracked / f"metrics/2-00000000-00000007-{writer}.blk").write_bytes(b"joined")
    (tracked / "metrics/w.removed").write_text(f"metrics/1-00000000-00000007-{writer}.blk\n")
    courier.carry_out()
    out = "etude/run1/metrics/"
    assert (
        len([key for key in storage.objects if key.startswith(out) and key.endswith(".blk")]) == 2
    )
    assert not any(method == "DELETE" for method, _ in storage.asked)


def test_courier_defers_removals_added_during_an_upload_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage = Storage()
    courier, _, tracked = machine(tmp_path, storage)
    old = tracked / "metrics/first"
    old.write_bytes(b"first")
    courier.carry_out()
    # The first pass must ignore this torn line until the writer finishes it.
    (tracked / "metrics/w.removed").write_text("metrics/first")
    (tracked / "run.json").write_bytes(b"identity")
    put = courier._put

    def compact_during_upload(path: Path, run: str, key: str) -> None:
        put(path, run, key)
        if path.name == "run.json":
            (tracked / "metrics/joined").write_bytes(b"joined")
            (tracked / "metrics/w.removed").write_text("metrics/first\n")
            old.unlink()

    monkeypatch.setattr(courier, "_put", compact_during_upload)
    courier.carry_out()
    out = "etude/run1/"
    assert storage.objects[out + "metrics/first"] == b"first"
    assert out + "metrics/joined" not in storage.objects
    assert sum(method == "DELETE" for method, _ in storage.asked) == 0
    monkeypatch.setattr(courier, "_put", put)
    courier.carry_out()
    assert out + "metrics/first" not in storage.objects
    assert storage.objects[out + "metrics/joined"] == b"joined"
    assert sum(method == "DELETE" for method, _ in storage.asked) == 1


def test_courier_keeps_old_files_when_replacement_upload_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage = Storage()
    courier, _, tracked = machine(tmp_path, storage)
    (tracked / "metrics/first").write_bytes(b"first")
    courier.carry_out()
    (tracked / "metrics/joined").write_bytes(b"joined")
    (tracked / "metrics/w.removed").write_text("metrics/first\n")
    (tracked / "metrics/first").unlink()
    put = courier._put

    def unavailable(path: Path, run: str, key: str) -> None:
        if path.name == "joined":
            raise StorageUnavailable("offline")
        put(path, run, key)

    monkeypatch.setattr(courier, "_put", unavailable)
    with pytest.raises(StorageUnavailable):
        courier.carry_out()
    out = "etude/run1/"
    assert storage.objects[out + "metrics/first"] == b"first"
    assert sum(method == "DELETE" for method, _ in storage.asked) == 0
    monkeypatch.setattr(courier, "_put", put)
    courier.carry_out()
    assert out + "metrics/first" not in storage.objects
    assert storage.objects[out + "metrics/joined"] == b"joined"
    assert sum(method == "DELETE" for method, _ in storage.asked) == 1


def test_a_large_checkpoint_goes_in_parts_and_arrives_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.s3.PART_BYTES", 4)
    storage = Storage()
    courier, _, tracked = machine(tmp_path, storage)
    (tracked / "checkpoints").mkdir()
    (tracked / "checkpoints/steps-1.pt").write_bytes(b"0123456789")
    courier.carry_out()
    assert storage.objects["etude/run1/checkpoints/steps-1.pt"] == b"0123456789"
    assert storage.uploads == {}  # the upload was finished, not left open
    sent = [what for method, what in storage.asked if method == "PUT" and "steps-1.pt" in what]
    assert len(sent) == 3  # 4 + 4 + 2 bytes


def test_a_file_that_vanishes_mid_pass_does_not_stop_the_others(tmp_path: Path) -> None:
    storage = Storage()
    courier, _, tracked = machine(tmp_path, storage)
    # Training removes its open log and joined blocks while the courier walks
    # the folder. A link to nothing stands in for a file gone since the publication.
    (tracked / "metrics/00000001-0123456789ab.gone").symlink_to(tracked / "metrics/absent")
    (tracked / "metrics/2-00000000-00000007-0123456789ab.blk").write_bytes(b"kept")
    (tracked / "state.json").write_text("{}")
    courier.carry_out()
    out = "etude/run1/"
    assert storage.objects[out + "metrics/2-00000000-00000007-0123456789ab.blk"] == b"kept"
    assert out + "state.json" in storage.objects  # sorted after the vanished file


def test_replaced_files_are_deleted_before_the_attempt_is_reported_finished(
    tmp_path: Path,
) -> None:
    storage = Storage()
    courier, attempt, tracked = machine(tmp_path, storage)
    recent = "metrics/1-00000000-00000007-0123456789ab.blk"
    (tracked / recent).write_bytes(b"recent")
    courier.carry_out()
    (tracked / "metrics/2-00000000-00000007-0123456789ab.blk").write_bytes(b"joined")
    (tracked / recent).unlink()
    (tracked / "metrics/w.removed").write_text(recent + "\n")
    (attempt / "finished.json").write_text(_finished())
    courier.carry_out()
    assert f"etude/run1/{recent}" not in storage.objects
    # The launcher may release the machine once it reads the finished note, so
    # nothing may still be owed to storage when that note goes.
    asked = [what for _, what in storage.asked]
    deleted = max(i for i, (method, _) in enumerate(storage.asked) if method == "DELETE")
    finished = max(i for i, what in enumerate(asked) if what.endswith("attempts/a1.json"))
    assert deleted < finished


def test_finished_outputs_go_under_the_attempt_and_checkpoints_under_the_run(
    tmp_path: Path,
) -> None:
    storage = Storage()
    courier, attempt, tracked = machine(tmp_path, storage)
    outputs = attempt / "outputs"
    (outputs / "weights.pt").write_bytes(b"weights")
    (tracked / "checkpoints").mkdir()
    (tracked / "checkpoints/steps-10.pt").write_bytes(b"weights")
    (outputs / "etude-result.json").write_text(json.dumps({"clocks": {"steps": 10}}))
    (attempt / "finished.json").write_text(_finished())
    courier.carry_out()
    stored = sorted(key.removeprefix("etude/run1/") for key in storage.objects)
    assert stored == ["attempts/a1.json", "attempts/a1/weights.pt", "checkpoints/steps-10.pt"]
    recorded = json.loads(storage.objects["etude/run1/attempts/a1.json"])
    assert recorded["result"] == {"clocks": {"steps": 10.0}, "tally": None, "writers": []}
    courier.carry_out()
    assert storage.asked.count(("PUT", "etude/run1/checkpoints/steps-10.pt")) == 1


def _tracked(root: Path, run: str = "run1") -> TrackedRun:
    """A tracked run writing into a machine's track folder, as a launched job's would."""
    with patch.dict(
        os.environ,
        {
            "ETUDE_RUN": run,
            "ETUDE_ATTEMPT": "fixture",
            "ETUDE_OUT": str(root / run / "out"),
        },
    ):
        return open_run(
            experiment="capacity",
            clocks=[Clock(name="steps", kind="step", meaning="training steps")],
            run=run,
            directory=root,
            segment_seconds=0.05,
        )


def _kept(folder: Path, records: int) -> None:
    """Wait for the tracker's writer to have kept this many checkpoint records."""
    deadline = time.monotonic() + 10
    while len(list((folder / "checkpoints").glob("*.json"))) < records:
        assert time.monotonic() < deadline, "the tracker never kept its record"
        time.sleep(0.01)


def _sent(storage: Storage, part: str) -> list[str]:
    """Keys written under the run's checkpoints, in the order they were sent."""
    return [
        what.removeprefix("etude/run1/")
        for method, what in storage.asked
        if method in ("PUT", "POST") and part in what
    ]


class Observed(Storage):
    """The bucket, reporting each request as the real transport does, so usage sees it."""

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        reply = super().__call__(method, url, body, headers)
        emit(method, url, supplied=len(body or b""), status=reply.status, completed=True)
        return reply


def test_each_checkpoint_reaches_storage_while_the_attempt_runs(tmp_path: Path) -> None:
    storage = Observed()
    courier, attempt, folder = machine(tmp_path, storage)
    run = _tracked(folder.parent)
    weights = tmp_path / "weights.pt"
    for step in (1, 2, 3):
        weights.write_bytes(f"weights at {step}".encode())
        run.checkpoint(weights, steps=step)
        _kept(folder, step)
        courier.carry_out()
        assert storage.objects[f"etude/run1/checkpoints/steps-{step}.pt"] == weights.read_bytes()
    assert not (attempt / "finished.json").exists()
    # One upload per file and per record, each file before its record.
    assert _sent(storage, "/checkpoints/") == [
        name
        for step in (1, 2, 3)
        for name in (f"checkpoints/steps-{step}.pt", f"checkpoints/steps-{step}.json")
    ]
    journal = (courier._home / "usage.jsonl").read_text().splitlines()
    usage = [json.loads(line) for line in journal]
    purposes = {
        u["key"].rpartition("/")[2]: u["purpose"] for u in usage if "/checkpoints/" in u["key"]
    }
    assert purposes == {
        **{f"steps-{step}.pt": "checkpoint" for step in (1, 2, 3)},
        **{f"steps-{step}.json": "report" for step in (1, 2, 3)},
    }

    # The same model again changes nothing; another at a recorded coordinate is a new version.
    first = storage.objects["etude/run1/checkpoints/steps-3.json"]
    again = run.checkpoint(weights, steps=3)
    courier.carry_out()
    assert len(_sent(storage, "/checkpoints/")) == 6
    latest = (
        run._checkpoint_here(_saved_checkpoint)
        if (_saved_checkpoint := run._latest_record()) is not None
        else None
    )
    assert latest == again and latest is not None and latest.ordinal == 3
    weights.write_bytes(b"retrained")
    run.checkpoint(weights, steps=3)
    _kept(folder, 4)
    courier.carry_out()
    assert _sent(storage, "/checkpoints/")[6:] == [
        "checkpoints/steps-3.ordinal-4.pt",
        "checkpoints/steps-3.ordinal-4.json",
    ]
    assert storage.objects["etude/run1/checkpoints/steps-3.pt"] == b"weights at 3"
    assert storage.objects["etude/run1/checkpoints/steps-3.json"] == first
    assert storage.objects["etude/run1/checkpoints/steps-3.ordinal-4.pt"] == b"retrained"

    # Interrupted: the job never finishes, and storage already holds every checkpoint.
    (courier._home / "session.log").touch()
    courier.carry_out(final=True)
    kept = [k for k in storage.objects if k.startswith("etude/run1/checkpoints/")]
    assert len(kept) == 8
    run.finish()


def test_a_retry_on_a_fresh_machine_resumes_from_the_runs_latest_checkpoint(
    tmp_path: Path,
) -> None:
    storage = Storage()
    courier, _, folder = machine(tmp_path / "one", storage)
    run = _tracked(folder.parent)
    weights = tmp_path / "weights.pt"
    for step in (1, 2, 3):
        weights.write_bytes(f"weights at {step}".encode() * 100)
        run.checkpoint(weights, steps=step)
    _kept(folder, 3)
    run.finish()
    courier.carry_out()
    written = sum(len(body) for key, body in storage.objects.items() if "/checkpoints/" in key)

    journal = BucketJournal(
        Place(name="east", bucket="b", prefix="etude", provider="s3", region="us-east-1"),
        Bucket("b", "us-east-1", Keys(access_key="AKIA", secret_key="secret"), storage),
    )
    retry = Work(
        attempt="a2",
        command="true",
        limit_seconds=30,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=None,
        commit=None,
        run="run1",
        resumes=True,
    )
    asked = len(storage.asked)
    journal.prepare(Packet(session="r2", deadline=None, work=(retry,)))
    listed = [what for _, what in storage.asked[asked:] if "list-type" in what]
    assert len(listed) == 1  # links are made, not read
    bootstrap = Bootstrap.model_validate_json(storage.objects["etude/sessions/r2/bootstrap.json"])

    fresh, _, there = machine(tmp_path / "two", storage)
    asked = len(storage.asked)
    fresh.restore(bootstrap.restore, [retry])
    reads = [what.partition("?")[0] for method, what in storage.asked[asked:] if method == "GET"]
    # The declaration and every record, then only the file the latest record names.
    assert reads == [
        "etude/run1/out.json",
        "etude/run1/checkpoints/steps-1.json",
        "etude/run1/checkpoints/steps-2.json",
        "etude/run1/checkpoints/steps-3.json",
        "etude/run1/run.json",
        "etude/run1/checkpoints/steps-3.pt",
    ]
    assert sum(len(storage.objects[key]) for key in reads) <= 2 * written

    resumed = _tracked(there.parent)
    latest = (
        resumed._checkpoint_here(_saved_checkpoint)
        if (_saved_checkpoint := resumed._latest_record()) is not None
        else None
    )
    assert latest is not None and latest.ordinal == 3
    assert latest.path.read_bytes() == b"weights at 3" * 100
    weights.write_bytes(b"weights at 4")
    resumed.checkpoint(weights, steps=4)
    _kept(there, 4)
    resumed.finish()
    asked = len(storage.asked)
    fresh.carry_out()
    sent = [
        what
        for method, what in storage.asked[asked:]
        if method == "PUT" and "/checkpoints/" in what
    ]
    # Nothing restored goes back, and ordinals continue.
    assert sent == ["etude/run1/checkpoints/steps-4.pt", "etude/run1/checkpoints/steps-4.json"]
    assert json.loads(storage.objects["etude/run1/checkpoints/steps-4.json"])["ordinal"] == 4


def _orphaned(tmp_path: Path, storage: Storage) -> tuple[Courier, Path, Path]:
    """Two checkpoints recorded, then a writer that died after keeping steps-3.pt, before its record."""
    courier, _, folder = machine(tmp_path, storage)
    run = _tracked(folder.parent)
    weights = tmp_path / "weights.pt"
    for step in (1, 2):
        weights.write_bytes(f"weights at {step}".encode())
        run.checkpoint(weights, steps=step)
    _kept(folder, 2)
    run.finish()
    (folder / "checkpoints/steps-3.pt").write_bytes(b"orphan")
    courier.carry_out()
    assert storage.objects["etude/run1/checkpoints/steps-3.pt"] == b"orphan"
    return courier, folder, weights


def _retrained(courier: Courier, folder: Path, weights: Path) -> ArtifactRef:
    """The next attempt resumes from steps 2 and reaches steps 3 with different bytes."""
    resumed = _tracked(folder.parent)
    latest = (
        resumed._checkpoint_here(_saved_checkpoint)
        if (_saved_checkpoint := resumed._latest_record()) is not None
        else None
    )
    assert latest is not None and latest.ordinal == 2
    weights.write_bytes(b"weights at 3")
    reference = resumed.checkpoint(weights, steps=3)
    _kept(folder, 3)
    resumed.finish()
    courier.carry_out()
    assert reference is not None
    return reference.artifact


def _intact(storage: Storage) -> None:
    """The orphan's key holds its one upload, and the new record names bytes storage holds."""
    assert storage.asked.count(("PUT", "etude/run1/checkpoints/steps-3.pt")) == 1
    assert storage.objects["etude/run1/checkpoints/steps-3.pt"] == b"orphan"
    record = json.loads(storage.objects["etude/run1/checkpoints/steps-3.ordinal-3.json"])
    kept = storage.objects["etude/run1/checkpoints/steps-3.ordinal-3.pt"]
    assert (record["ordinal"], record["artifact"]["sha256"]) == (
        3,
        hashlib.sha256(kept).hexdigest(),
    )


def test_a_retry_on_the_same_host_never_reuses_a_file_left_without_its_record(
    tmp_path: Path,
) -> None:
    storage = Storage()
    courier, folder, weights = _orphaned(tmp_path, storage)
    reference = _retrained(courier, folder, weights)
    assert reference.uri.endswith("/steps-3.ordinal-3.pt")
    assert (folder / "checkpoints/steps-3.pt").read_bytes() == b"orphan"
    _intact(storage)


def test_a_retry_on_a_fresh_machine_never_reuses_a_name_storage_holds(tmp_path: Path) -> None:
    storage = Storage()
    _orphaned(tmp_path / "one", storage)
    journal = BucketJournal(
        Place(name="east", bucket="b", prefix="etude", provider="s3", region="us-east-1"),
        Bucket("b", "us-east-1", Keys(access_key="AKIA", secret_key="secret"), storage),
    )
    retry = Work(
        attempt="a2",
        command="true",
        limit_seconds=30,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=None,
        commit=None,
        run="run1",
        resumes=True,
    )
    journal.prepare(Packet(session="r2", deadline=None, work=(retry,)))
    bootstrap = Bootstrap.model_validate_json(storage.objects["etude/sessions/r2/bootstrap.json"])
    fresh, _, there = machine(tmp_path / "two", storage)
    fresh.restore(bootstrap.restore, [retry])
    assert not (there / "checkpoints/steps-3.pt").exists()  # listed, never read
    _retrained(fresh, there, tmp_path / "one" / "weights.pt")
    _intact(storage)


def _finished() -> str:
    """`finished.json` as a worker writes it for a job that succeeded with no outputs."""
    return Finished(
        finished_at=datetime.now(UTC),
        outcome="succeeded",
        cause=None,
        clocks={},
        outputs=(),
        exit_code=0,
    ).model_dump_json()


def test_create_400_releases_capacity_and_pauses_across_scheduler_starts(
    tmp_path: Path,
) -> None:
    c = cloud(tmp_path)
    c.provider.refusal = "There are no longer any instances available"
    wanted = Job(experiment="refused", command="true", max_hours=0.05, max_usd=Decimal(1))
    (run,) = submit(c.scheduler, wanted, rent="l4", place=True)
    assert "There are no longer any instances available" in str(c.scheduler.read(run))
    assert not c.store.unsettled_sessions()
    assert c.store.sessions()[-1].refused_at is not None
    assert c.provider.creates == 1
    clock = TestClock()
    clock.now = datetime.now(UTC)
    scheduler = Scheduler(
        c.store, {"runpod": lambda held: c.service}, clock=clock, sleep=clock.advance
    )
    scheduler.tick()
    assert c.provider.creates == 1
    clock.advance(60)
    scheduler.tick()
    assert c.provider.creates == 2
    assert "There are no longer any instances available" in str(scheduler.read(run))
    assert not c.provider.pods and not c.store.unsettled_sessions()
