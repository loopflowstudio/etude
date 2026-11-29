"""Resolve one experiment's automatic rental and keep its target across passes.

Observation uses the delivery bucket and retained launcher facts. Only a pass
with new work probes providers, and only the chosen target can be recorded.
"""

import os
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from typing import Literal

from etude.deadline import remaining
from etude.errors import LauncherError, sanitize
from etude.launch import client
from etude.launch.commands import ProviderKind
from etude.launch.provisioner.gpus import canonical_gpu, gpu_for
from etude.launch.records import (
    ExperimentLimit,
    MachineTemplate,
    Offer,
    OnDemand,
    Provider,
    Quote,
    Standing,
    Storage,
    initial_ceiling,
    refusal,
)
from etude.launch.scheduler.placement import quote_new_rental
from etude.launch.server import retained_scheduler
from etude.launch.storage.s3 import _send, longest_grant, open_bucket
from etude.spec import RunRequest
from etude.storage_timeout import StorageUnavailable


@dataclass(frozen=True)
class _RentalSetup:
    account: Provider
    ondemand: OnDemand
    stored: bool


@dataclass(frozen=True)
class Candidate:
    kind: ProviderKind
    gpu: str | None
    rental: _RentalSetup | None = None
    offer: Offer | None = None
    reason: str | None = None

    def show(self) -> None:
        rate = self.offer.usd_per_hour if self.offer is not None else None
        reason = " ".join(sanitize(self.reason or "rentable now").split())
        if rate is not None:
            print(f"  {self.kind}  {self.gpu}  ${rate:f}/hour  {reason}", flush=True)
        else:
            print(f"  {self.kind}  {reason}", flush=True)

    @property
    def price(self) -> Decimal | None:
        return self.offer.usd_per_hour if self.offer is not None and self.reason is None else None


class AutomaticRental:
    def __init__(
        self,
        gpu: str,
        *,
        provider: ProviderKind | None,
        spot: bool,
        source: str | None,
        max_usd: Decimal | None,
        seen: Sequence[Standing],
    ) -> None:
        self.gpu = canonical_gpu(gpu)
        self.provider, self.spot, self.max_usd = provider, spot, max_usd
        with retained_scheduler() as reader:
            self.storage = _storage(source, reader.storages() if reader else ())
            self._accounts = {item.name: item for item in reader.providers()} if reader else {}
            self._ondemands = reader.ondemands() if reader else ()
            pools = reader.pools() if reader else ()
        self._supply_names = {item.name for item in pools} | {item.name for item in self._ondemands}
        self._bound: _RentalSetup | None = None
        by_name = {item.name: item for item in self._ondemands}
        # Re-attaching to a run should use its target, including for the evals
        # that land after training. Prefer the most recently submitted work.
        for standing in reversed(seen):
            name = standing.record.launch.rent
            if name is None or name not in by_name:
                continue
            ondemand = by_name[name]
            account = self._accounts.get(ondemand.template.provider)
            if (
                account is not None
                and account.kind != "colab"
                and (provider is None or account.kind == provider)
                and self._matches(ondemand, account, account.kind)
            ):
                self._bound = _RentalSetup(account, ondemand, stored=True)
                break

    @property
    def rent(self) -> str | None:
        return None if self._bound is None else self._bound.ondemand.name

    def limit(self, experiment: str) -> ExperimentLimit | None:
        with retained_scheduler() as reader:
            stored = reader.limit(experiment, initial=self.max_usd) if reader else None
        if stored is not None:
            initial_ceiling(experiment, self.max_usd, stored)
        elif self.max_usd is not None:
            stored = ExperimentLimit(
                experiment=experiment,
                max_usd=self.max_usd,
                set_at=datetime.now(UTC),
                committed_usd=Decimal(0),
                reserved_usd=Decimal(0),
                estimated=False,
            )
        return stored

    def preview(self, runs: Sequence[RunRequest]) -> Quote:
        if self._bound is not None:
            return client.default().quote(runs, rent=self.rent, refresh=False)
        chosen = self._choose()
        return self._quote(runs, chosen)

    def submit(
        self,
        runs: Sequence[RunRequest],
        experiment: str,
        *,
        queued: bool,
    ) -> tuple[str, ...]:
        remaining()
        stored_limit = client.limit(experiment)
        ceiling = initial_ceiling(experiment, self.max_usd, stored_limit)
        if self._bound is not None:
            rental = self._bound
            offer = None
        else:
            chosen = self._choose()
            assert chosen.rental is not None and chosen.offer is not None
            self._quote(runs, chosen)
            rental, offer = chosen.rental, chosen.offer
        remaining()
        scheduler = client.writable()
        if offer is not None:
            print(
                f"renting from {rental.account.kind} at ${offer.usd_per_hour}/hour; "
                f"records in {self.storage.uri}",
                flush=True,
            )
        if offer is not None or stored_limit is None:
            submitted = scheduler.submit_rental(
                runs,
                self.storage,
                rental.account,
                rental.ondemand,
                experiment,
                ceiling,
                queued=queued,
            )
        else:
            submit = scheduler.queue if queued else scheduler.launch
            submitted = submit(runs, rent=rental.ondemand.name)
        self._bound = _RentalSetup(rental.account, rental.ondemand, stored=True)
        return submitted

    def _matches(self, ondemand: OnDemand, account: Provider, kind: ProviderKind) -> bool:
        template = ondemand.template
        gpu = gpu_for(self.gpu, kind)
        return (
            gpu is not None
            and account.kind == kind
            and template.gpu == gpu
            and template.spot == self.spot
            and ondemand.storage == self.storage.name
        )

    def _rental(self, kind: ProviderKind, gpu: str) -> _RentalSetup:
        stem = f"{kind}-{self.gpu.lower()}" + ("-spot" if self.spot else "")
        accounts = self._accounts
        for ondemand in sorted(self._ondemands, key=lambda item: (item.name != stem, item.name)):
            account = accounts.get(ondemand.template.provider)
            if account is not None and self._matches(ondemand, account, kind):
                return _RentalSetup(account, ondemand, stored=True)
        account = accounts.get(kind)
        if account is None:
            account = Provider(name=kind, kind=kind, registry="", storage=self.storage.name)
        if account.kind != kind:
            raise LauncherError(f"provider name {kind!r} already belongs to {account.kind}")
        name = f"{stem}-{self.storage.name}" if stem in self._supply_names else stem
        if name in self._supply_names:
            raise LauncherError(f"on-demand name {name!r} is taken; use --rent NAME")
        return _RentalSetup(
            account,
            OnDemand(
                name=name,
                template=MachineTemplate(
                    provider=account.name,
                    gpu=gpu,
                    spot=self.spot,
                    data_center=_aws_region()
                    if kind == "ec2" and self.storage.region is None
                    else None,
                ),
                storage=self.storage.name,
            ),
            stored=False,
        )

    def _choose(self) -> Candidate:
        candidates = self._probe()
        print(f"gpu {self.gpu}", flush=True)
        for candidate in candidates:
            candidate.show()
        priced = [(price, row) for row in candidates if (price := row.price) is not None]
        if not priced:
            raise LauncherError(f"no provider can rent {self.gpu} now")
        return min(priced, key=lambda entry: entry[0])[1]

    def _probe(self) -> tuple[Candidate, ...]:
        choices: list[Candidate] = []
        # Read occupancy before any remote call so a slow catalogue cannot hold a
        # database snapshot open, and admission can recheck the count under its lock.
        with retained_scheduler() as reader:
            occupied = reader.rental_counts() if reader else {}
        for kind, service in client.RENTAL_PROVIDERS.items():
            if kind == "colab" or (self.provider is not None and kind != self.provider):
                continue
            remaining()
            gpu = gpu_for(self.gpu, kind)
            if gpu is None:
                choices.append(Candidate(kind, gpu, reason="no known model"))
                continue
            if self.spot and not service.spot:
                choices.append(Candidate(kind, gpu, reason="spot unavailable"))
                continue
            if name := service.missing():
                choices.append(Candidate(kind, gpu, reason=f"no key: {name} is not set"))
                continue
            try:
                rental = self._rental(kind, gpu)
                ondemand = rental.ondemand
                count = occupied.get(ondemand.name, 0)
                reason = refusal(ondemand, count, None)
                if reason:
                    choices.append(Candidate(kind, gpu, rental=rental, reason=reason))
                    continue
                bucket = open_bucket(self.storage)
                offer = service.machines(
                    rental.account,
                    ondemand.template,
                    bucket,
                    self.storage,
                    _send,
                ).offer()
                remaining()
                choices.append(Candidate(kind, gpu, rental, offer, refusal(ondemand, count, offer)))
            except TimeoutError:
                raise
            except (OSError, LauncherError, StorageUnavailable, ValueError) as failure:
                remaining()
                choices.append(
                    Candidate(kind, gpu, reason=sanitize(str(failure) or type(failure).__name__))
                )
        return tuple(choices)

    def _quote(self, runs: Sequence[RunRequest], chosen: Candidate) -> Quote:
        assert chosen.rental is not None and chosen.offer is not None
        ondemand = chosen.rental.ondemand
        if chosen.rental.stored:
            return client.default().quote(
                runs, rent=ondemand.name, refresh=False, offer=chosen.offer
            )
        return quote_new_rental(
            runs,
            ondemand,
            chosen.offer,
            datetime.now(UTC),
            longest=longest_grant(self.storage),
            reservation_hours=client.RENTAL_PROVIDERS[chosen.kind].safeguards.reservation_hours,
        )


def _storage(source: str | None, known: Sequence[Storage]) -> Storage:
    fix = "fix: export ETUDE_SOURCE=s3://YOUR_BUCKET/prefix or use --source NAME"
    if source is None:
        if len(known) == 1:
            return known[0]
        raise LauncherError(f"--gpu needs one delivery source\n{fix}")
    for item in known:
        if item.name == source:
            return item
    service, _, address = source.partition("://")
    bucket, _, prefix = address.partition("/")
    prefix = prefix.strip("/")
    if service not in ("s3", "r2") or not bucket or not prefix:
        raise LauncherError(
            f"--source needs a stored name or s3://bucket/prefix or r2://bucket/prefix\n{fix}"
        )
    provider: Literal["s3", "r2"] = "s3" if service == "s3" else "r2"
    matching = sorted(
        (
            item
            for item in known
            if item.provider == provider
            and item.bucket == bucket
            and item.prefix.strip("/") == prefix
        ),
        key=lambda item: item.name,
    )
    region = _aws_region() if provider == "s3" else None
    if matching:
        return next((item for item in matching if item.region == region), matching[0])
    if provider == "s3" and not region:
        raise LauncherError("an S3 delivery source needs AWS_REGION or AWS_DEFAULT_REGION")
    stem = re.sub(r"[^a-z0-9_-]+", "-", f"{bucket}-{prefix}".lower()).strip("-")
    names = {item.name for item in known}
    name = stem
    if name in names:
        suffix = sha256(source.encode()).hexdigest()[:8]
        name = f"{stem}-{suffix}"
    return Storage(name=name, bucket=bucket, prefix=prefix, provider=provider, region=region)


def _aws_region() -> str | None:
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
