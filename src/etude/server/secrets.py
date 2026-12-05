"""Resolve provisioner credentials from mounted files or the process environment."""

from os import environ
from pathlib import Path

from etude.errors import LauncherError


def _read(path: Path, name: str, *, required: bool) -> str | None:
    try:
        value = path.read_text().strip()
    except FileNotFoundError:
        if not required:
            return None
        raise LauncherError(f"{name}_FILE does not point to a secret file") from None
    except (OSError, UnicodeError):
        raise LauncherError(f"cannot read the secret file for {name}") from None
    if not value:
        raise LauncherError(f"the secret file for {name} is empty")
    return value


def read_secret(name: str) -> str | None:
    """Resolve one name fresh, including symlink swaps in a mounted directory."""
    if filename := environ.get(f"{name}_FILE"):
        return _read(Path(filename).expanduser(), name, required=True)
    if directory := environ.get("ETUDE_SECRETS_DIR"):
        for filename in (name, name.lower()):
            if value := _read(Path(directory).expanduser() / filename, name, required=False):
                return value
    return environ.get(name) or None
