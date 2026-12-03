"""Immutable client archives and the standard-library boot subset."""

from __future__ import annotations

import io
import zipfile
from itertools import chain
from pathlib import Path
from typing import Literal

from etude.launch.provenance import frontier

type GuardianModule = Literal["watchdog", "runpod.pod", "vast.instance"]

_GUARDIAN_FILES = {
    "__init__.py",
    "errors.py",
    "launch/__init__.py",
    "launch/errors.py",
    "launch/provisioner/__init__.py",
    "launch/provisioner/providers/__init__.py",
    "launch/provisioner/providers/bootstrap.py",
    "launch/provisioner/providers/http.py",
    "launch/environment.py",
    "launch/logging.py",
    "launch/tls.py",
    "deadline.py",
    "storage_timeout.py",
    "launch/storage/__init__.py",
    "launch/storage/transport.py",
}
_ENTRIES: dict[GuardianModule, tuple[str, ...]] = {
    "watchdog": ("watchdog.py",),
    "runpod.pod": ("runpod/__init__.py", "runpod/http.py", "runpod/pod.py"),
    "vast.instance": ("vast/__init__.py", "vast/http.py", "vast/instance.py"),
}


def guardian_archive(module: GuardianModule) -> bytes:
    """Vast limits its startup environment, so ship only the selected guardian."""
    root = Path(__file__).resolve().parents[3]
    entries = {f"launch/provisioner/providers/{name}" for name in _ENTRIES[module]}
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        for name in sorted(_GUARDIAN_FILES | entries):
            _write(archive, "etude/" + name, (root / name).read_bytes())
    return out.getvalue()


def program_archive() -> bytes:
    """Stable ZIP bytes, including when an installed client forwards itself."""
    out = io.BytesIO()
    root = Path(__file__).resolve().parents[3]
    migrations = root / "launch" / "migrations"
    paths = chain(root.rglob("*.py"), migrations.glob("*.sql"), (migrations / "released.json",))
    with zipfile.ZipFile(out, "w") as archive:
        for path in sorted(paths):
            _write(archive, "etude/" + path.relative_to(root).as_posix(), path.read_bytes())
        _write(archive, "etude/launch/migrations/merged.json", frontier(root))
        package = root / "_package"
        if not package.exists():
            package = root.parents[1]
        project = (package / "pyproject.toml").read_text()
        project = project.split("[tool.hatch.build.targets.wheel.force-include]")[0].rstrip()
        project = project.replace('packages = ["src/etude"]', 'packages = ["etude"]')
        # The archive carries code, not the project page the README makes.
        project = project.replace('readme = "README.md"\n', "")
        project += """
[tool.hatch.build.targets.wheel.force-include]
"pyproject.toml" = "etude/_package/pyproject.toml"
"uv.lock" = "etude/_package/uv.lock"
"""
        _write(archive, "pyproject.toml", project)
        _write(archive, "uv.lock", (package / "uv.lock").read_text())
    return out.getvalue()


def _write(archive: zipfile.ZipFile, name: str, body: bytes | str) -> None:
    # ZipInfo's fixed timestamp keeps digests independent of file mtimes.
    entry = zipfile.ZipInfo(name)
    entry.compress_type = zipfile.ZIP_DEFLATED
    archive.writestr(entry, body)
