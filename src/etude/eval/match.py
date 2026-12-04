"""Describe the environment shared by an evaluation panel. Execution belongs to EvalRun."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

from pydantic import BaseModel

from etude.call import _locate_function
from etude.eval.records import (
    Environment,
    Scenarios,
    as_config,
)
from etude.eval.source import digest_files

__all__ = ("environment",)


KIND = "evaluation"


def environment(
    name: str | Callable[..., object],
    *,
    files: Sequence[Path | str] = (),
    config: Mapping[str, object] | BaseModel | None = None,
    scenarios: Scenarios | None = None,
) -> Environment:
    """Describe where matches play, using a name or a game function's import module."""
    if callable(name):
        name = _locate_function(name, None, direct=True).module
    return Environment(
        name=name, files=digest_files(files), config=as_config(config), scenarios=scenarios
    )
