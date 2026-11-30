"""Game results without the parent evaluation process or its storage machinery."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TypeAliasType

from etude.eval.records import Config, Environment, Match, _MatchConfig
from etude.records import Record

__all__ = ("Tables", "Row", "Value", "Result", "Emit")


type Value = bool | int | float | str | None
type Row = Mapping[str, Value]
type Tables = Mapping[str, Sequence[Row]]


@dataclass(frozen=True)
class Result:
    """What `play` returns with tables, optional blobs and execution provenance.

    Rows name a blob by its SHA256 (`hashlib.sha256(blob).hexdigest()`);
    `etude.eval.query.read_blobs` gives its bytes back.
    `execution` records the actual device and runtime settings. It changes
    neither the requested match nor whether its games have already been played.
    """

    tables: Tables = field(default_factory=dict)
    blobs: Sequence[bytes] = ()
    execution: Config = field(default_factory=dict)


# The type statement cannot declare a default parameter in Python 3.12.
Emit = TypeAliasType(  # noqa: UP040
    "Emit",
    Callable[[Match[_MatchConfig], Tables | Result | Exception], None],
    type_params=(_MatchConfig,),
)


class EvalResult(Record):
    """What one `EvalRun.play` did."""

    experiment: str
    name: str
    environment: Environment
    played: int
    # Matches already stored by an earlier attempt.
    skipped: int
