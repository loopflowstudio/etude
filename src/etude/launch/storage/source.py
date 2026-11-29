"""Resolve the CLI's records source against this computer's launcher."""

from contextlib import closing
from pathlib import Path

import etude.storage
from etude.errors import LauncherError
from etude.home import home
from etude.launch.database import launcher_file, open_home
from etude.launch.records import Storage as BucketLocation
from etude.storage import DirectoryStorage, Storage, default_root

type Source = str | Path | BucketLocation


def resolve_source(source: str | Path | None) -> Source:
    """Pass through URIs and paths, or read a named bucket with its region."""
    if source is None:
        return default_root()
    if isinstance(source, Path) or "://" in source:
        return source
    root = home()
    if not launcher_file(root).is_file():
        return source
    with closing(open_home(root)) as store:
        named = store.find_storage(source)
    if named is None:
        return source
    if Path(source).exists():
        raise LauncherError(
            f"--source {source!r} names both the stored storage {named.uri} and "
            f"the local path {str(Path(source).absolute())}; use the URI or an explicit path"
        )
    return named


def open_source(source: Source) -> Storage:
    """Open a resolved source for tracking reads."""
    if isinstance(source, BucketLocation):
        return etude.storage.storage_from_uri(source.uri, region=source.region)
    return etude.storage.storage_from_uri(source)


def open_directory(source: Source) -> DirectoryStorage | None:
    """Open only local sources without constructing a bucket client."""
    if isinstance(source, BucketLocation) or str(source).startswith(("s3://", "r2://")):
        return None
    storage = open_source(source)
    assert isinstance(storage, DirectoryStorage)
    return storage
