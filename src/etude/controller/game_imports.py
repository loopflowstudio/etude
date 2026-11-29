"""Inspect the import footprint of a game in a fresh interpreter.

The probe loads the game, its build hook and code baselines. It reports through
a temporary file, independent of any console output from imports.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
from collections.abc import Iterable, Iterator
from pathlib import Path

from pydantic import TypeAdapter

from etude.controller.diagnostics import Issue
from etude.controller.import_probe import ImportProbe


def check_game_imports(games: Iterable[ImportProbe]) -> Iterator[Issue]:
    seen = set()
    for game in games:
        functions = game.functions
        if functions in seen:
            continue
        seen.add(functions)
        if (issue := _check_game_imports(game)) is not None:
            yield issue
            if issue.severity == "error":
                return


def _check_game_imports(probe: ImportProbe) -> Issue | None:
    with tempfile.TemporaryDirectory(prefix="etude-check-") as scratch:
        result = Path(scratch) / "imports.json"
        process = subprocess.run(
            [sys.executable, "-m", "etude.controller.import_probe", str(result)],
            input=probe.model_dump_json().encode(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        if process.returncode or not result.is_file():
            detail = (
                f"process exited with {process.returncode}"
                if process.returncode
                else "process returned no result"
            )
            return Issue(
                file=probe.location.file,
                line=probe.location.line,
                message=f"could not import game module {probe.play.module}: {detail}",
            )
        return TypeAdapter(Issue | None).validate_json(result.read_bytes())
