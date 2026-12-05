"""Select an automatic rental from Etude Server's on-demands or follow a live submission.

One `GET /api/status` answers which stored on-demands can rent the GPU and at
what cached price; nothing is added or probed from here, and a launch names the
chosen on-demand with `rent=`.
"""

import os
import re
import shlex
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from typing import Literal, get_args

from etude.deadline import remaining
from etude.errors import LauncherError, sanitize
from etude.launch import client
from etude.launch.commands import ProviderKind
from etude.launch.provisioner.gpus import canonical_gpu, gpu_for
from etude.launch.records import (
    ExperimentLimit,
    Offer,
    OnDemand,
    Provider,
    Quote,
    Standing,
    Storage,
    refusal,
)
from etude.launch.schemas import ControlStatus
from etude.push import ExperimentCapture
from etude.spec import RunRequest


@dataclass(frozen=True)
class _RentalSetup:
    account: Provider
    ondemand: OnDemand


_KIND_WIDTH = max(len(kind) for kind in get_args(ProviderKind))


@dataclass(frozen=True)
class Candidate:
    kind: ProviderKind
    gpu: str | None
    rental: _RentalSetup | None = None
    offer: Offer | None = None
    reason: str | None = None

    def show(self, gpu_width: int) -> None:
        rate = self.offer.usd_per_hour if self.offer is not None else None
        reason = " ".join(sanitize(self.reason or "rentable now").split())
        kind = f"{self.kind:<{_KIND_WIDTH}}"
        if rate is not None:
            gpu = f"{self.gpu or '':<{gpu_width}}"
            print(f"  {kind}  {gpu}  ${rate:f}/hour  {reason}", flush=True)
        else:
            print(f"  {kind}  {reason}", flush=True)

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
    ) -> None:
        self.gpu = canonical_gpu(gpu)
        self.provider, self.spot = provider, spot
        # One snapshot of Etude Server's configuration and cached offers serves the whole command.
        self._overview = client.server().overview()
        self.storage = _storage(source, self._overview.storages)
        self._bound: _RentalSetup | None = None

    def follow(self, seen: Sequence[Standing]) -> bool:
        """Bind to the latest matching live rental, returning whether one was found."""
        self._bound = None
        rents = [
            rent for item in seen if not item.status.done and (rent := item.record.launch.rent)
        ]
        if not rents:
            return False
        accounts = {item.name: item for item in self._overview.providers}
        ondemands = {item.name: item for item in self._overview.ondemands}
        for name in reversed(rents):
            ondemand = ondemands.get(name)
            if ondemand is None:
                continue
            account = accounts.get(ondemand.template.provider)
            if account is None or (self.provider is not None and account.kind != self.provider):
                continue
            if self._matches(ondemand, account, gpu_for(self.gpu, account.kind)):
                self._bound = _RentalSetup(account, ondemand)
                return True
        return False

    def limit(self, experiment: str) -> ExperimentLimit | None:
        return client.limit(experiment)

    def preview(self, runs: list[RunRequest]) -> Quote:
        if self._bound is not None:
            return client.quote(runs, rent=self._bound.ondemand.name, refresh=False)
        chosen = self._choose()
        assert chosen.rental is not None
        return client.quote(runs, rent=chosen.rental.ondemand.name, refresh=False)

    def submit(
        self,
        runs: list[RunRequest],
        experiment: str,
        *,
        queued: bool,
        declaration: ExperimentCapture | None = None,
    ) -> tuple[str, ...]:
        remaining()
        # Etude Server checks the spending limit and signs the grants as it admits them.
        setup = self._bound or self._choose().rental
        assert setup is not None
        return client.server().launch(
            runs, rent=setup.ondemand.name, declaration=declaration, require_ceiling=True
        )

    def _matches(self, ondemand: OnDemand, account: Provider, gpu: str | None) -> bool:
        """Whether the on-demand rents one of this GPU, spot as asked, into this storage.

        Its own image, ceiling, slots and allowances are its owner's choice.
        """
        template = ondemand.template
        return (
            gpu is not None
            and ondemand.max_machines > 0
            and ondemand.storage == self.storage.name
            and template.provider == account.name
            and template.gpu == gpu
            and template.gpu_count == 1
            and template.spot == self.spot
        )

    def _stem(self, kind: ProviderKind) -> str:
        return f"{kind}-{self.gpu.lower()}" + ("-spot" if self.spot else "")

    def _choose(self) -> Candidate:
        candidates = self._stored(self._overview)
        print(f"gpu {self.gpu}", flush=True)
        gpu_width = max(
            (len(row.gpu or "") for row in candidates if row.offer is not None), default=0
        )
        for candidate in candidates:
            candidate.show(gpu_width)
        priced = [(price, row) for row in candidates if (price := row.price) is not None]
        if not priced:
            raise LauncherError(f"no provider can rent {self.gpu} now")
        return min(priced, key=lambda entry: entry[0])[1]

    def _stored(self, overview: ControlStatus) -> tuple[Candidate, ...]:
        """Etude Server's on-demands for this GPU, priced from its provisioner's cached offers."""
        accounts = {item.name: item for item in overview.providers}
        choices = []
        for ondemand in overview.ondemands:
            account = accounts.get(ondemand.template.provider)
            if account is None or account.kind == "colab":
                continue
            if self.provider is not None and account.kind != self.provider:
                continue
            gpu = gpu_for(self.gpu, account.kind)
            if not self._matches(ondemand, account, gpu):
                continue
            in_use = sum(rental.ondemand == ondemand.name for rental in overview.rentals)
            problem = refusal(ondemand, in_use, ondemand.offer)
            reason = problem.message if problem is not None else None
            if reason is None and ondemand.offer is None:
                reason = (
                    f"{ondemand.name} has no offer yet; etude server provisioner asks next pass"
                )
            setup = _RentalSetup(account, ondemand)
            choices.append(Candidate(account.kind, gpu, setup, ondemand.offer, reason))
        if not choices:
            raise LauncherError(
                f"Etude Server has no on-demand renting {self.gpu} into {self.storage.uri}",
                fix=self._add_ondemand(overview),
            )
        return tuple(choices)

    def _add_ondemand(self, overview: ControlStatus) -> str:
        """The commands that would give Etude Server an on-demand for this GPU."""
        steps = []
        if all(item.name != self.storage.name for item in overview.storages):
            storage = self.storage
            steps.append(
                [
                    *("etude", "storage", "add", storage.name, "--bucket", storage.bucket),
                    *("--prefix", storage.prefix, "--provider", storage.provider),
                    *(("--region", storage.region) if storage.region else ()),
                ]
            )
        kinds = (self.provider,) if self.provider is not None else get_args(ProviderKind)
        account = next(
            (
                item
                for item in overview.providers
                if item.kind in kinds and item.kind != "colab" and gpu_for(self.gpu, item.kind)
            ),
            None,
        )
        if account is None:
            kind = self.provider or "runpod"
            steps.append(
                ["etude", "provider", "set", kind, "--kind", kind, "--storage", self.storage.name]
            )
            account = Provider(name=kind, kind=kind, registry="", storage=self.storage.name)
        gpu = gpu_for(self.gpu, account.kind) or self.gpu
        steps.append(
            [
                *("etude", "ondemand", "add", self._stem(account.kind)),
                *("--provider", account.name, "--gpu", gpu),
                *(("--spot",) if self.spot else ()),
                *("--storage", self.storage.name),
            ]
        )
        return "; ".join(shlex.join(step) for step in steps)


def _storage(source: str | None, known: Sequence[Storage]) -> Storage:
    fix = "fix: export ETUDE_STORAGE=s3://YOUR_BUCKET/prefix or use --source NAME"
    if source is None:
        if len(known) == 1:
            return known[0]
        raise LauncherError(f"--gpu needs one delivery source\n{fix}")
    if "/" not in source:
        for item in known:
            if item.name == source:
                item.require_unambiguous_source()
                return item
        raise LauncherError(
            f"--source {source!r} names no storage",
            fix="use a name from etude storages or pass --source s3://YOUR_BUCKET/prefix",
        )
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
        raise LauncherError(
            "an S3 delivery source needs AWS_REGION or AWS_DEFAULT_REGION",
            fix="set AWS_REGION to the bucket's region or use --source with a configured storage",
        )
    stem = re.sub(r"[^a-z0-9_-]+", "-", f"{bucket}-{prefix}".lower()).strip("-")
    names = {item.name for item in known}
    name = stem
    if name in names:
        suffix = sha256(source.encode()).hexdigest()[:8]
        name = f"{stem}-{suffix}"
    return Storage(name=name, bucket=bucket, prefix=prefix, provider=provider, region=region)


def _aws_region() -> str | None:
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
