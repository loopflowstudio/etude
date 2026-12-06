"""Locate a checkout and execute a Python experiment with sibling imports."""

from __future__ import annotations

import ast
import runpy
import sys
from pathlib import Path

from etude.errors import LauncherError, SourceLocation


def git_checkout(directory: Path) -> Path | None:
    """Find the enclosing checkout, including worktrees, without running Git."""
    directory = directory.resolve()
    return next(
        (folder for folder in (directory, *directory.parents) if (folder / ".git").exists()),
        None,
    )


def _functions(path: Path) -> dict[str, int]:
    tree = ast.parse(path.read_bytes(), filename=str(path))
    return {
        each.name: each.lineno
        for each in tree.body
        if isinstance(each, ast.FunctionDef | ast.AsyncFunctionDef)
    }


RENAMED = {"runs": "training_jobs", "training_runs": "training_jobs", "eval": "eval_jobs"}


def execute_file(path: Path) -> dict[str, object]:
    """Check for retired declarations, then execute the file with its siblings importable."""
    defined = _functions(path)
    for old, new in RENAMED.items():
        if old in defined:
            parameters = "state" if new == "eval_jobs" else ""
            raise LauncherError(
                f"rename {old}() to {new}()",
                fix=f"def {new}({parameters}):",
                at=SourceLocation(path, defined[old]),
            )

    path = path.resolve()
    folder = str(path.parent)
    if folder not in sys.path:
        sys.path.insert(0, folder)
    return runpy.run_path(str(path))
