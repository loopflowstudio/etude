"""Select an automatic rental from current offers or follow a live submission.

With Etude Server configured, one `GET /api/status` answers which stored
on-demands can rent the GPU and at what cached price; nothing is added or
probed from here, and a launch names the chosen on-demand with `rent=`.
Otherwise this computer's launcher probes providers, and only the chosen
target can be recorded.
"""

import os
import re
import shlex
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from typing import Literal, get_args

from etude.deadline import remaining
from etude.errors import EtudeError, LauncherError, sanitize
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
    refusal,
    require_spending_limit,
)
from etude.launch.remote_controller import retained_scheduler
from etude.launch.scheduler.placement import quote_new_rental
from etude.launch.schemas import ControlStatus
from etude.launch.source import freeze
from etude.launch.storage.bucket import longest_grant
from etude.push import ExperimentCapture
from etude.s3 import open_bucket, require_grant_credentials
from etude.spec import RunRequest
from etude.storage_timeout import StorageUnavailable
from etude.transport import send_http


@dataclass(frozen=True)
class _RentalSetup:
    account: Provider
    ondemand: OnDemand
    stored: bool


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
        server = client.ServerClient.configured()
        # One snapshot of Etude Server's configuration and cached offers serves the whole command.
        self._overview: ControlStatus | None = server.overview() if server else None
        if self._overview is not None:
            self.storage = _storage(source, self._overview.storages)
        else:
            with retained_scheduler() as reader:
                self.storage = _storage(source, reader.storages() if reader else ())
        self._bound: _RentalSetup | None = None

    def follow(self, seen: Sequence[Standing]) -> bool:
        """Bind to the latest matching live rental, returning whether one was found."""
        self._bound = None
        rents = [
            rent for item in seen if not item.status.done and (rent := item.record.launch.rent)
        ]
        if not rents:
            return False
        if self._overview is not None:
            accounts = {item.name: item for item in self._overview.providers}
            ondemands: dict[str, OnDemand] = {item.name: item for item in self._overview.ondemands}
        else:
            with retained_scheduler() as reader:
                if reader is None:
                    return False
                accounts = {item.name: item for item in reader.providers()}
                ondemands = {item.name: item for item in reader.ondemands()}
        for name in reversed(rents):
            ondemand = ondemands.get(name)
            if ondemand is None:
                continue
            account = accounts.get(ondemand.template.provider)
            if account is None or (self.provider is not None and account.kind != self.provider):
                continue
            if self._matches(ondemand, account, gpu_for(self.gpu, account.kind)):
                self._bound = _RentalSetup(account, ondemand, stored=True)
                return True
        return False

    def limit(self, experiment: str) -> ExperimentLimit | None:
        return client.limit(experiment)

    def preview(self, runs: list[RunRequest]) -> Quote:
        if self._bound is not None:
            return client.quote(runs, rent=self._bound.ondemand.name, refresh=False)
        chosen = self._choose()
        return self._quote(runs, chosen)

    def submit(
        self,
        runs: list[RunRequest],
        experiment: str,
        *,
        queued: bool,
        declaration: ExperimentCapture | None = None,
    ) -> tuple[str, ...]:
        remaining()
        if self._overview is not None:
            # Etude Server checks the spending limit and signs the grants as it admits them.
            setup = self._bound or self._choose().rental
            assert setup is not None
            submit = client.queue if queued else client.launch
            return submit(runs, rent=setup.ondemand.name, declaration=declaration)
        require_spending_limit(experiment, client.limit(experiment))
        require_grant_credentials(self.storage.provider)
        if self._bound is not None:
            rental = self._bound
            offer = None
        else:
            chosen = self._choose()
            assert chosen.rental is not None and chosen.offer is not None
            self._quote(runs, chosen)
            rental, offer = chosen.rental, chosen.offer
        prepared = tuple(freeze(run) for run in runs)
        remaining()
        scheduler = client.writable()
        if offer is not None:
            print(
                f"renting from {rental.account.kind} at ${offer.usd_per_hour}/hour; "
                f"records in {self.storage.uri}",
                flush=True,
            )
        return scheduler.submit_rental(
            prepared,
            self.storage,
            rental.account,
            rental.ondemand,
            queued=queued,
            declaration=declaration,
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

    def _template(self, account: Provider, gpu: str) -> MachineTemplate:
        return MachineTemplate(
            provider=account.name,
            gpu=gpu,
            spot=self.spot,
            data_center=_aws_region()
            if account.kind == "ec2" and self.storage.region is None
            else None,
        )

    def _rental(
        self,
        kind: ProviderKind,
        gpu: str,
        accounts: dict[str, Provider],
        ondemands: Sequence[OnDemand],
        names: set[str],
    ) -> _RentalSetup:
        stem = self._stem(kind)
        for ondemand in sorted(ondemands, key=lambda item: (item.name != stem, item.name)):
            account = accounts.get(ondemand.template.provider)
            if (
                account is not None
                and account.kind == kind
                and self._matches(ondemand, account, gpu)
            ):
                return _RentalSetup(account, ondemand, stored=True)
        account = accounts.get(kind)
        if account is None:
            account = Provider(name=kind, kind=kind, registry="", storage=self.storage.name)
        if account.kind != kind:
            raise LauncherError(f"provider name {kind!r} already belongs to {account.kind}")
        name = f"{stem}-{self.storage.name}" if stem in names else stem
        if name in names:
            raise LauncherError(f"on-demand name {name!r} is taken; use --rent NAME")
        return _RentalSetup(
            account,
            OnDemand(
                name=name,
                template=self._template(account, gpu),
                storage=self.storage.name,
            ),
            stored=False,
        )

    def _choose(self) -> Candidate:
        candidates = self._probe() if self._overview is None else self._stored(self._overview)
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
            setup = _RentalSetup(account, ondemand, stored=True)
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

    def _probe(self) -> tuple[Candidate, ...]:
        choices: list[Candidate] = []
        # Read occupancy before any remote call so a slow catalogue cannot hold a
        # database snapshot open, and admission can recheck the count under its lock.
        with retained_scheduler() as reader:
            accounts = {item.name: item for item in reader.providers()} if reader else {}
            ondemands = reader.ondemands() if reader else ()
            pools = reader.pools() if reader else ()
            occupied = reader.rental_counts() if reader else {}
        names = {item.name for item in pools} | {item.name for item in ondemands}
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
                rental = self._rental(kind, gpu, accounts, ondemands, names)
                ondemand = rental.ondemand
                count = occupied.get(ondemand.name, 0)
                problem = refusal(ondemand, count, None)
                if problem is not None:
                    reason = problem.message
                    if reason == "at its machine limit":
                        reason += (
                            f" ({ondemand.name}, {count}/{ondemand.max_machines} in use); "
                            "see etude ondemand --help"
                        )
                    choices.append(Candidate(kind, gpu, rental=rental, reason=reason))
                    continue
                bucket = open_bucket(
                    self.storage.bucket, self.storage.provider, region=self.storage.region
                )
                offer = service.machines(
                    rental.account,
                    ondemand.template,
                    bucket,
                    self.storage,
                    send_http,
                    os.environ.get,
                ).offer()
                remaining()
                problem = refusal(ondemand, count, offer)
                choices.append(
                    Candidate(kind, gpu, rental, offer, problem.message if problem else None)
                )
            except TimeoutError:
                raise
            except (EtudeError, OSError, LauncherError, StorageUnavailable, ValueError) as failure:
                remaining()
                choices.append(
                    Candidate(kind, gpu, reason=sanitize(str(failure) or type(failure).__name__))
                )
        return tuple(choices)

    def _quote(self, runs: Sequence[RunRequest], chosen: Candidate) -> Quote:
        assert chosen.rental is not None and chosen.offer is not None
        ondemand = chosen.rental.ondemand
        if self._overview is not None:
            return client.quote(list(runs), rent=ondemand.name, refresh=False)
        if chosen.rental.stored:
            return client.default().quote(
                runs, rent=ondemand.name, refresh=False, offer=chosen.offer
            )
        provider = client.RENTAL_PROVIDERS[chosen.kind]
        return quote_new_rental(
            runs,
            ondemand,
            chosen.offer,
            datetime.now(UTC),
            longest=longest_grant(self.storage),
            startup_reserve=ondemand.startup_reserve(provider.startup_seconds),
            reservation_hours=provider.safeguards.reservation_hours,
        )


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
