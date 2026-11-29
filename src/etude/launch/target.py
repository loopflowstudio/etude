"""Submission operations shared by configured targets and automatic rentals."""

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Protocol

from etude.deadline import remaining
from etude.errors import LauncherError
from etude.home import home
from etude.launch import client
from etude.launch.database import launcher_file
from etude.launch.records import ExperimentLimit, OnDemand, Quote, check_ceiling
from etude.launch.scheduler.loop import Scheduler
from etude.launch.server import read_limit, retained_scheduler, selected
from etude.launch.source import freeze
from etude.launch.storage.s3 import require_grant_credentials
from etude.spec import RunRequest
from etude.storage import default_root


class LaunchTarget(Protocol):
    def limit(self, experiment: str) -> ExperimentLimit | None: ...

    def preview(self, runs: list[RunRequest]) -> Quote: ...

    def submit(
        self, runs: list[RunRequest], experiment: str, *, queued: bool
    ) -> tuple[str, ...]: ...


@dataclass(frozen=True)
class ConfiguredTarget:
    pool: str | None = None
    rent: str | None = None
    refresh_quote: bool = True
    max_usd: Decimal | None = None

    def limit(self, experiment: str) -> ExperimentLimit | None:
        owned = self.rent is None and self.pool is not None
        if owned and self.max_usd is None:
            return None
        limit = read_limit(
            experiment, for_default_target=self.rent is None and not owned, initial=self.max_usd
        )
        check_ceiling(experiment, self.max_usd, limit)
        return None if owned else limit

    def preview(self, runs: list[RunRequest]) -> Quote:
        return client.quote(runs, self.pool, rent=self.rent, refresh=self.refresh_quote)

    def submit(self, runs: list[RunRequest], experiment: str, *, queued: bool) -> tuple[str, ...]:
        prepared = runs
        if not selected():
            if not queued:
                self._require_grant()
            prepared = [freeze(run) for run in runs]
            remaining()
            if not launcher_file(home()).exists():
                client.writable()
        return client.submit_configured(
            prepared, self.pool, self.rent, queued=queued, max_usd=self.max_usd
        )

    def _require_grant(self) -> None:
        if self.pool is not None and self.rent is None:
            return
        with retained_scheduler() as scheduler:
            if scheduler is None:
                return
            rent = self.rent
            if rent is None:
                rent = scheduler.default_target().rent
            if rent is None:
                return
            for ondemand in scheduler.ondemands():
                if ondemand.name == rent and ondemand.storage is not None:
                    storage = next(s for s in scheduler.storages() if s.name == ondemand.storage)
                    require_grant_credentials(storage)
                    return


def source_for(target: ConfiguredTarget, source: str | None) -> str | Path:
    """Find the target's delivery storage unless a source is supplied."""
    if selected():
        if source is None:
            raise LauncherError("a server launch needs --source")
        return source
    if not launcher_file(home()).exists():
        if target.rent is not None:
            raise LauncherError(f"no on-demand {target.rent!r}")
        if target.pool not in (None, "local"):
            raise LauncherError(f"no pool {target.pool!r}")
        return source if source is not None else default_root()
    if source is not None and target.rent is None:
        return source
    scheduler = client.default()
    pool, rent = target.pool, target.rent
    if pool is None and rent is None:
        default = scheduler.default_target()
        pool, rent = default.pool, default.rent
    names: set[str | None] = set()
    if rent is not None:
        names.add(_ondemand(scheduler, rent).storage)
    if source is not None:
        return source
    if pool is not None:
        names.update(machine.storage for machine in scheduler.machines(pool))
    storages = {storage.name: storage.uri for storage in scheduler.storages()}
    uris = {default_root() if name is None else storages[name] for name in names}
    if len(uris) > 1:
        raise LauncherError("target has several storages; give --source")
    return next(iter(uris), default_root())


def _ondemand(scheduler: Scheduler, name: str) -> OnDemand:
    for ondemand in scheduler.ondemands():
        if ondemand.name == name:
            return ondemand
    raise LauncherError(f"no on-demand {name!r}")
