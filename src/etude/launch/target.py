"""Submission operations shared by configured targets and automatic rentals."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from etude.errors import LauncherError
from etude.launch import client
from etude.launch.records import ExperimentLimit, OnDemand, Quote
from etude.launch.records import Storage as BucketLocation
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
        limit = client.limit(experiment)
        if limit is not None and self.pool is None and self.rent is None:
            # A ceiling applies to the default target only if it rents.
            if client.server().overview().default_target.rent is None:
                return None
        return limit

    def preview(self, runs: list[RunRequest]) -> Quote:
        return client.quote(runs, self.pool, rent=self.rent, refresh=self.refresh_quote)

    def delivery_storage(self, *, explicit: bool) -> BucketLocation | None:
        """The target's storage as Etude Server holds it; a pool keeps one for its machines.

        Without a configured server nothing is known yet: submission says how to set one up,
        after the declaration's own errors.
        """
        server = client.ServerClient.configured()
        if server is None:
            return None
        overview = server.overview()
        default = overview.default_target
        pool, rent = (
            (self.pool, self.rent) if self.pool or self.rent else (default.pool, default.rent)
        )
        names: set[str | None] = set()
        if rent is not None:
            names.add(_ondemand(overview.ondemands, rent).storage)
        if pool is not None:
            found = [item for item in overview.pools if item.name == pool]
            if not found:
                raise LauncherError(f"no pool {pool!r}")
            names.add(found[0].storage)
        return None if explicit else _one_storage(names, overview.storages)

    def submit(
        self,
        runs: list[RunRequest],
        experiment: str,
        *,
        queued: bool,
        declaration: ExperimentCapture | None = None,
    ) -> tuple[str, ...]:
        submit = client.queue if queued else client.launch
        return submit(runs, self.pool, rent=self.rent, declaration=declaration)


def _ondemand(ondemands: Sequence[OnDemand], name: str) -> OnDemand:
    for ondemand in ondemands:
        if ondemand.name == name:
            return ondemand
    raise LauncherError(f"no on-demand {name!r}")


def _one_storage(
    names: set[str | None], storages: Sequence[BucketLocation]
) -> BucketLocation | None:
    """The one bucket these storage names reach; None where records stay on the machine."""
    known = {storage.name: storage for storage in storages}
    by_uri = {known[name].uri: known[name] for name in sorted(n for n in names if n)}
    if len(by_uri) + (None in names) > 1:
        raise LauncherError("target has several storages; give --source")
    return next(iter(by_uri.values()), None)
