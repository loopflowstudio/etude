"""Submission operations shared by configured targets and automatic rentals."""

from dataclasses import dataclass
from typing import Protocol

from etude.deadline import remaining
from etude.errors import LauncherError
from etude.home import home
from etude.launch import client
from etude.launch.database import launcher_file
from etude.launch.records import ExperimentLimit, OnDemand, Quote
from etude.launch.records import Storage as BucketLocation
from etude.launch.remote_controller import read_limit, retained_scheduler, selected
from etude.launch.scheduler.loop import Scheduler
from etude.launch.source import freeze
from etude.launch.storage.bucket import require_grant_credentials
from etude.push import ExperimentCapture
from etude.spec import RunRequest


class LaunchTarget(Protocol):
    def limit(self, experiment: str) -> ExperimentLimit | None: ...

    def preview(self, runs: list[RunRequest]) -> Quote: ...

    def submit(
        self,
        runs: list[RunRequest],
        experiment: str,
        *,
        queued: bool,
        declaration: ExperimentCapture | None = None,
    ) -> tuple[str, ...]: ...


@dataclass(frozen=True)
class ConfiguredTarget:
    pool: str | None = None
    rent: str | None = None
    refresh_quote: bool = True

    def limit(self, experiment: str) -> ExperimentLimit | None:
        if self.rent is None and self.pool is not None:
            return None
        return read_limit(experiment, for_default_target=self.rent is None)

    def preview(self, runs: list[RunRequest]) -> Quote:
        return client.quote(runs, self.pool, rent=self.rent, refresh=self.refresh_quote)

    def delivery_storage(self, *, explicit: bool) -> BucketLocation | None:
        """Find the local target's delivery bucket when no explicit source is given."""
        if selected():
            if not explicit:
                raise LauncherError("a server launch needs --source")
            return None
        if not launcher_file(home()).exists():
            if self.rent is not None:
                raise LauncherError(f"no on-demand {self.rent!r}")
            if self.pool not in (None, "local"):
                raise LauncherError(f"no pool {self.pool!r}")
            return None
        if explicit and self.rent is None:
            return None
        scheduler = client.default()
        pool, rent = self.pool, self.rent
        if pool is None and rent is None:
            default = scheduler.default_target()
            pool, rent = default.pool, default.rent
        names: set[str | None] = set()
        if rent is not None:
            names.add(_ondemand(scheduler, rent).storage)
        if explicit:
            return None
        if pool is not None:
            names.update(machine.storage for machine in scheduler.machines(pool))
        storages = {storage.name: storage for storage in scheduler.storages()}
        by_uri = {storages[name].uri: storages[name] for name in sorted(n for n in names if n)}
        if len(by_uri) + (None in names) > 1:
            raise LauncherError("target has several storages; give --source")
        return next(iter(by_uri.values()), None)

    def submit(
        self,
        runs: list[RunRequest],
        experiment: str,
        *,
        queued: bool,
        declaration: ExperimentCapture | None = None,
    ) -> tuple[str, ...]:
        prepared = runs
        if not selected():
            if not queued:
                self._require_grant()
            if not launcher_file(home()).exists():
                prepared = [freeze(run) for run in runs]
                remaining()
                client.writable()
        submit = client.queue if queued else client.launch
        return submit(prepared, self.pool, rent=self.rent, declaration=declaration)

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


def _ondemand(scheduler: Scheduler, name: str) -> OnDemand:
    for ondemand in scheduler.ondemands():
        if ondemand.name == name:
            return ondemand
    raise LauncherError(f"no on-demand {name!r}")
