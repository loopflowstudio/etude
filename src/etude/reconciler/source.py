"""Open experiment records from a path, bucket URI or the launcher's storage name."""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING

import etude.storage
from etude.errors import LauncherError
from etude.home import CONTROLLER_FILE, LAUNCHER_DATABASE, home
from etude.storage import DirectoryStorage, Storage, default_root

if TYPE_CHECKING:
    from etude.launch.records import Storage as BucketLocation
    from etude.launch.target import ConfiguredTarget

type Source = str | Path | BucketLocation | None


def _resolve_source(source: Source, *, launching: bool) -> Source:
    """Resolve bare names on the selected launcher before they can be used as paths."""
    if not isinstance(source, str) or "/" in source or source in (".", ".."):
        return source
    root = home()
    named: BucketLocation | None = None
    if os.environ.get("ETUDE_SERVER_URL"):
        # The launcher is optional for tracking commands; only a name needs its records.
        from etude.launch.client import server  # noqa: PLC0415

        found = [item for item in server().overview().storages if item.name == source]
        named = found[0] if found else None
    elif (root / CONTROLLER_FILE).is_file() or (root / LAUNCHER_DATABASE).is_file():
        from etude.launch.remote_controller import StorageRequest  # noqa: PLC0415

        named = StorageRequest(name=source).read()
    if named is not None:
        named.require_unambiguous_source()
        return named
    if launching and not Path(source).is_dir():
        raise LauncherError(
            f"--source {source!r} names no storage or existing runs directory",
            fix="use a name from etude storages, a bucket URI or an explicit path such as ./runs",
        )
    return source


def open_source(source: Source, *, target: ConfiguredTarget | None = None) -> Storage:
    """Open the explicit source, the target's delivery bucket or the local run directory."""
    source = _resolve_source(source, launching=target is not None)
    if target is not None:
        # Validate the named target even when the caller supplies its own records source.
        delivery = target.delivery_storage(explicit=source is not None)
        if source is None:
            source = delivery
    if source is None:
        source = default_root()
    if isinstance(source, (str, Path)):
        return etude.storage.storage_from_uri(source)
    return etude.storage.storage_from_uri(source.uri, region=source.region)


def open_directory(source: str | None) -> DirectoryStorage | None:
    """Open only local sources without constructing a bucket client."""
    if source is not None and source.startswith(("s3://", "r2://")):
        return None
    storage = etude.storage.storage_from_uri(source if source is not None else default_root())
    assert isinstance(storage, DirectoryStorage)
    return storage
