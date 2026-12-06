"""Inspect and select a job's preinstalled Python without modifying dependencies.

The worker executes the stdlib probe with the requested interpreter, validates its
response once, then retains RuntimeInfo and exports ETUDE_PYTHON to the job.
"""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from etude.spec import Record, Runtime

PROBE = """import importlib.metadata,json,sys
names=json.loads(sys.argv[1])
versions={}
for name in names:
    try:
        versions[name]=importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        pass
cuda=None
if sys.argv[2]=='cuda' and len(versions)==len(names):
    import torch
    cuda=torch.version.cuda
print(json.dumps(dict(python=sys.executable,version=sys.version.split()[0],prefix=sys.prefix,
                     base_prefix=sys.base_prefix,packages=versions,cuda=cuda)))
"""


class RuntimeInfo(Record):
    python: str
    version: str
    prefix: str
    base_prefix: str
    packages: dict[str, str]
    cuda: str | None


def find_python(python: str, environment: dict[str, str]) -> str:
    """The interpreter's absolute path, found on the job's PATH when not a path itself."""
    executable = shutil.which(python, path=environment.get("PATH", os.defpath))
    if executable is None:
        raise ValueError(f"job interpreter {python!r} is unavailable")
    return str(Path(executable).absolute())


def select_runtime(runtime: Runtime, body: bytes, environment: dict[str, str]) -> RuntimeInfo:
    """Check exact package/CUDA versions and select the probed interpreter for the job."""
    try:
        info = RuntimeInfo.model_validate_json(body)
    except ValueError:
        raise ValueError("job interpreter returned invalid runtime metadata") from None
    if Path(info.prefix) == Path(sys.prefix):
        raise ValueError("job runtime must be separate from Etude's client environment")
    if runtime.python_version and not (
        info.version == runtime.python_version
        or info.version.startswith(runtime.python_version + ".")
    ):
        raise ValueError(
            f"Python mismatch: expected {runtime.python_version}, found {info.version}"
        )
    for name, version in runtime.packages.items():
        installed = info.packages.get(name)
        if installed is None:
            raise ValueError(f"{name} is not installed (expected {version})")
        if installed != version:
            raise ValueError(f"{name} mismatch: expected {version}, found {installed}")
    if runtime.cuda is not None and info.cuda != runtime.cuda:
        raise ValueError(f"CUDA build mismatch: expected {runtime.cuda}, found {info.cuda}")
    environment["ETUDE_PYTHON"] = info.python
    environment["PATH"] = (
        str(Path(info.python).parent) + os.pathsep + environment.get("PATH", os.defpath)
    )
    if info.prefix != info.base_prefix:
        environment["VIRTUAL_ENV"] = info.prefix
    return info
