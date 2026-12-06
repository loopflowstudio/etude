"""RunPod's REST API, reduced to the facts the launcher needs.

The account key stays with this client on the launching pool. Nothing a
provider returns is logged or stored whole: each reply is narrowed to a few
checked fields. A create is sent once and never retried here.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import Field

from etude.errors import LauncherError
from etude.launch.errors import ProviderRejected, ProviderUnavailable, Refused
from etude.launch.provisioner.providers.runpod.http import _ID, PodHTTP
from etude.launch.records import CPU, GPU, Hardware, Offer
from etude.spec import Record


class PodIdentity(Record):
    id: str = Field(pattern=f"^{_ID.pattern}$")
    name: str  # the session's identity, set by us at create


class PodFact(PodIdentity):
    usd_per_hour: Decimal
    created_at: datetime
    status: str
    address: str | None = None  # retained for historical SSH receipts
    hardware: Hardware | None = None  # what create asked for; a pod found by name omits it


class HourBill(Record):
    hour: datetime
    usd: Decimal


class RunPodAPI(PodHTTP):
    @staticmethod
    def _pod(raw: Any) -> PodFact:
        try:
            fact = PodFact(
                id=str(raw["id"]),
                name=str(raw["name"]),
                usd_per_hour=Decimal(str(raw["cost"])),
                created_at=datetime.fromisoformat(str(raw["createdAt"])),
                status=str(raw["status"]),
            )
        except (KeyError, TypeError, ValueError, InvalidOperation):
            raise ProviderUnavailable("a pod record was missing its expected fields") from None
        if fact.created_at.tzinfo is None:
            raise ProviderUnavailable("a pod record was missing its expected fields")
        return fact

    def quote(
        self,
        *,
        gpu: str | None,
        vcpus: int,
        memory_gb: int,
        data_center: str | None = None,
        gpu_count: int = 1,
    ) -> Offer:
        """The secure-cloud hourly price for one machine, and whether any can be had.

        With a GPU named, `gpu_count` of that type with at least `vcpus` and
        `memory_gb`. Without, the cheapest CPU pod with at least both, preferring
        flavors in stock. With a data center named, only stock there counts.
        """
        if gpu is None:
            return self._cpu_quote(vcpus, memory_gb, data_center)
        catalog = self._ask(
            "GET",
            "catalog/gpus",
            params={"include": "AVAILABILITY", "product": "POD", "cloud": "SECURE"},
        )
        try:
            row = next(row for row in catalog["gpus"] if row["id"] == gpu)
            price = Decimal(str(row["price"]["secure"]))
            available = _available(row, data_center)
        except (KeyError, TypeError, StopIteration, InvalidOperation):
            raise ProviderUnavailable(f"no price for {gpu}") from None
        if price <= 0:
            raise ProviderUnavailable(f"no price for {gpu}")
        try:
            # The catalog advertises decimal GB, not the runner's measured GiB.
            vram_gib = float(row.get("memoryInGb") or 0) * (10**9 / 2**30)
        except (TypeError, ValueError):
            vram_gib = 0
        hardware = GPU(
            id=gpu,
            count=gpu_count,
            min_vcpus=vcpus,
            min_memory_gb=memory_gb,
            vram_gb=vram_gib if 0 < vram_gib < float("inf") else None,
        )
        return Offer(hardware=hardware, usd_per_hour=price * gpu_count, available=available)

    def _cpu_quote(self, vcpus: int, memory_gb: int, data_center: str | None) -> Offer:
        # RunPod rents CPU pods in power-of-two vCPU counts, with memory a fixed
        # multiple of them per flavor, and prices them per vCPU.
        smallest = 2
        while smallest < vcpus:
            smallest *= 2
        catalog = self._ask(
            "GET",
            "catalog/cpus",
            params={"include": "AVAILABILITY", "product": "POD", "vcpuCount": str(smallest)},
        )
        quotes: list[Offer] = []
        try:
            for row in catalog["cpus"]:
                size = max(smallest, int(row["vcpu"]["min"]))
                while size * Decimal(str(row["ramGbPerVcpu"])) < memory_gb:
                    size *= 2
                price = Decimal(str(row["price"]["securePerVcpu"])) * size
                if size > int(row["vcpu"]["max"]) or price <= 0:
                    continue
                quotes.append(
                    Offer(
                        hardware=CPU(flavor=str(row["id"]), vcpus=size),
                        usd_per_hour=price,
                        available=_available(row, data_center),
                    )
                )
        except (KeyError, TypeError, ValueError, InvalidOperation):
            raise ProviderUnavailable("the CPU catalog was unreadable") from None
        if not quotes:
            raise LauncherError(f"no RunPod CPU pod has {vcpus} vCPUs and {memory_gb} GB")
        return min(quotes, key=lambda quote: (not quote.available, quote.usd_per_hour))

    def pod(self, id: str) -> PodFact | None:
        """One pod by the provider's id, or None when the provider says it does not exist."""
        if not _ID.fullmatch(id):
            raise ValueError("not a provider id")
        raw = self._ask("GET", f"pods/{id}", absent_ok=True)
        return None if raw is None else self._pod(raw)

    def named(self, name: str) -> PodIdentity | None:
        """The pod carrying one session's identity, from the whole inventory.

        None means every page was read and no pod has that name.
        """
        params = {"limit": "1000"}
        seen: set[str] = set()
        for _ in range(100):
            page = self._ask("GET", "pods", params=params)
            try:
                pods = [PodIdentity.model_validate(raw) for raw in page["pods"]]
                more, cursor = page["pagination"]["hasNextPage"], page["pagination"]["nextCursor"]
            except (KeyError, TypeError, ValueError):
                raise ProviderUnavailable("the pod inventory was unreadable") from None
            found = next((pod for pod in pods if pod.name == name), None)
            if found is not None or not more:
                return found
            if not cursor or cursor in seen:
                break
            seen.add(cursor)
            params["cursor"] = cursor
        raise ProviderUnavailable("the pod inventory did not end")

    def create(
        self,
        *,
        name: str,
        hardware: Hardware,
        image: str,
        registry: str,
        env: dict[str, str],
        disk_gb: int,
        data_center: str | None = None,
        entrypoint: tuple[str, ...],
    ) -> PodFact:
        """Ask once; a 4xx other than 408 confirms refusal, other failures stay unknown."""
        if "@sha256:" not in image or "RUNPOD_API_KEY" in env:
            raise ValueError("the image must be pinned by digest and the account key kept out")
        payload: dict[str, Any] = {
            "name": name,
            "image": image,
            "registry": registry,
            "cloud": "SECURE",
            "disk": disk_gb,
            "startSsh": True,
            "ports": ["22/tcp"],
            "mounts": {},
            "entrypoint": list(entrypoint),
            "env": env,
        }
        if isinstance(hardware, GPU):
            assert hardware.min_memory_gb is not None and hardware.min_vcpus is not None
            payload["gpu"] = {
                "id": hardware.id,
                "count": hardware.count,
                "minRamPerGpu": (hardware.min_memory_gb + hardware.count - 1) // hardware.count,
                "minVcpuCountPerGpu": (hardware.min_vcpus + hardware.count - 1) // hardware.count,
            }
        else:
            payload["cpu"] = {"id": hardware.flavor, "vcpuCount": hardware.vcpus}
        if data_center is not None:
            payload["dataCenterIds"] = [data_center]
        try:
            pod = self._pod(self._ask("POST", "pods", payload=payload))
        except ProviderRejected as error:
            if error.status == 408:
                raise
            raise Refused(error.detail) from None
        if pod.name != name or pod.usd_per_hour <= 0 or pod.status in {"EXITED", "TERMINATED"}:
            raise ProviderUnavailable("the created pod is not the one asked for")
        return pod.model_copy(update={"hardware": hardware})

    def delete(self, pod: PodIdentity) -> datetime:
        """Date confirmed absence or delete after checking the retained identity."""
        raw = self._ask("GET", f"pods/{pod.id}", absent_ok=True)
        if raw is not None:
            try:
                current = PodIdentity.model_validate(raw)
                same = current.id == pod.id and current.name == pod.name
                if isinstance(pod, PodFact):
                    same = same and datetime.fromisoformat(raw["createdAt"]) == pod.created_at
            except (ValueError, KeyError, TypeError):
                raise ProviderUnavailable("the pod identity was unreadable") from None
            if not same:
                raise ProviderUnavailable("the pod id now names a different pod")
            self._ask("DELETE", f"pods/{pod.id}")
        return datetime.now(UTC)

    def bills(self, pod_id: str, start: datetime, now: datetime) -> tuple[HourBill, ...]:
        """Whole clock hours RunPod has billed for one pod, oldest first."""
        first = start.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        end = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        if end <= first:
            return ()
        raw = self._ask(
            "GET",
            "billing/pods",
            params={
                "podId": pod_id,
                "bucketSize": "hour",
                "startTime": first.isoformat(),
                "endTime": end.isoformat(),
            },
        )
        bills: dict[datetime, Decimal] = {}
        try:
            for row in raw["records"]:
                hour = datetime.fromisoformat(str(row["startTime"]))
                ends = datetime.fromisoformat(str(row["endTime"]))
                if (
                    str(row["podId"]) != pod_id
                    or hour in bills
                    or not first <= hour < end
                    or ends != hour + timedelta(hours=1)
                ):
                    raise ValueError
                bills[hour] = Decimal(str(row["totalAmount"]))
        except (KeyError, TypeError, ValueError, InvalidOperation):
            raise ProviderUnavailable("the billing records were incomplete") from None
        return tuple(HourBill(hour=hour, usd=usd) for hour, usd in sorted(bills.items()))


def _available(row: Any, data_center: str | None) -> bool:
    """False only when a catalog row positively reports none, there or anywhere."""
    if data_center is None:
        return bool(row.get("availability") != "NONE")
    # A place the catalog does not list has none.
    places = {place["id"]: place.get("availability") for place in row["dataCenters"]}
    return bool(places.get(data_center, "NONE") != "NONE")
