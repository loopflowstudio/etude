"""Open experiment records from a path, bucket URI or the launcher's storage name."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import etude.storage
from etude.errors import LauncherError
from etude.home import LAUNCHER_DATABASE, SERVER_FILE, home
from etude.storage import DirectoryStorage, Storage, default_root

if TYPE_CHECKING:
    from etude.launch.records import Storage as BucketLocation
    from etude.launch.target import ConfiguredTarget

type Source = str | Path | BucketLocation | None


def resolve_source(source: str | Path | None, *, launching: bool = False) -> Source:
    """Resolve bare names on the selected launcher before they can be used as paths."""
    if not isinstance(source, str) or "/" in source:
        return source
    root = home()
    if (root / SERVER_FILE).is_file() or (root / LAUNCHER_DATABASE).is_file():
        # The launcher is optional for tracking commands; only a name needs its records.
        from etude.launch.server import StorageRequest  # noqa: PLC0415

        if (named := StorageRequest(name=source).read()) is not None:
            named.require_unambiguous_source()
            return named
    if launching and not Path(source).is_dir():
        raise LauncherError(
            f"--source {source!r} names no storage or existing runs directory",
            fix="use a name from etude storages, a bucket URI or an explicit path such as ./runs",
        )
    return source


def source_for(target: ConfiguredTarget, source: str | None) -> Source:
    """Find the target's delivery storage unless a source is supplied."""
    explicit = resolve_source(source, launching=True)
    delivery = target.delivery_storage(explicit=source is not None)
    return explicit if explicit is not None else delivery


def open_source(source: Source) -> Storage:
    """Open a resolved records source, defaulting to this computer's run directory."""
    if source is None:
        source = default_root()
    if isinstance(source, (str, Path)):
        return etude.storage.storage_from_uri(source)
    return etude.storage.storage_from_uri(source.uri, region=source.region)


def open_directory(source: Source) -> DirectoryStorage | None:
    """Open only local sources without constructing a bucket client."""
    if source is not None and (
        not isinstance(source, (str, Path)) or str(source).startswith(("s3://", "r2://"))
    ):
        return None
    storage = open_source(source)
    assert isinstance(storage, DirectoryStorage)
    return storage
