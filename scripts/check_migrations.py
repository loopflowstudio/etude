"""Refuse a change to an Etude Server Alembic revision already merged to origin/main."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

VERSIONS = "src/etude/server/migrations/versions/"


def _git(*args: str) -> bytes:
    return subprocess.run(["git", *args], check=True, capture_output=True).stdout


def main() -> int:
    merged = _git("ls-tree", "-r", "--name-only", "origin/main", "--", VERSIONS).decode()
    problems = [
        f"merged migration {file} changed; add a forward migration"
        for file in merged.splitlines()
        if file.endswith(".py")
        and (
            not Path(file).exists()
            or Path(file).read_bytes() != _git("show", f"origin/main:{file}")
        )
    ]
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
