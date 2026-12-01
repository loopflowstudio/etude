"""Journal writes, file fingerprints and output selection.

Both readers and workers use these file operations; reading a journal never
loads the process that executes attempts.
"""

import contextlib
import hashlib
import os
import secrets
from collections.abc import Callable, Sequence
from pathlib import Path

from etude.errors import LauncherError
from etude.launch.records import Output
from etude.launch.usage import Transfer
from etude.out import OutFile, OutFiles


def write_bytes(path: Path, data: bytes) -> None:
    """Whole file or no file: readers never see half of it."""
    partial = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.partial")
    fd = -1
    try:
        fd = os.open(str(partial), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view) :]
        os.close(fd)
        fd = -1
        partial.replace(path)
    except BaseException:
        if fd >= 0:
            with contextlib.suppress(OSError):
                os.close(fd)
        with contextlib.suppress(OSError):
            partial.unlink(missing_ok=True)
        raise


def write(path: Path, text: str) -> None:
    """Whole file or no file: readers never see half of it."""
    write_bytes(path, text.encode())


def append_usage(session: Path, raw: str) -> None:
    """Keep one transfer in the session's usage journal, which its courier delivers.

    The courier and the session's attempts both append; each line is written whole.
    """
    with (session / "usage.jsonl").open("a") as stream:
        stream.write(raw + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def digest(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def parse_transfers(raw: str | None) -> tuple[Transfer, ...]:
    """Decode complete lines of a session's `usage.jsonl`, skipping lines still being written."""
    if raw is None:
        return ()
    events: list[Transfer] = []
    for line in raw.splitlines():
        try:
            events.append(Transfer.model_validate_json(line))
        except ValueError:
            continue
    return tuple(events)


def select_output(
    run: str, name: str, outputs: Sequence[Output], read_out: Callable[[], OutFiles | None]
) -> Output | OutFile:
    """Prefer attempt outputs; read out membership only when needed, and list names on absence."""
    for output in outputs:
        if output.name == name:
            return output
    membership = read_out()
    members = () if membership is None else membership.files
    for member in members:
        if member.key == f"out/{name}":
            return member
    names = list(
        dict.fromkeys([o.name for o in outputs] + [m.key.removeprefix("out/") for m in members])
    )
    available = ", ".join(names[:20]) or "(none)"
    if len(names) > 20:
        available += f", and {len(names) - 20} more"
    raise LauncherError(f"run {run} has no output {name!r}; it has: {available}")
