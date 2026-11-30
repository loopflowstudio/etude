"""Arithmetic players with an author-owned checkpoint cache."""

from collections.abc import Sequence
from hashlib import sha256
from pathlib import Path

from etude.checkpoints import CheckpointRef
from etude.eval.records import CheckpointPlayer, Config, Match, Seat, checkpoint_player, restore
from etude.eval.result import Emit, Tables
from etude.records import ArtifactRef, Record

_WEIGHTS: dict[str, int] = {}


class Shift(Record):
    over: Seat
    amount: int = 1


def _score(player: object, games: int) -> int:
    if isinstance(player, CheckpointPlayer):
        ref = player.checkpoint
        if ref.key == "broken":
            raise ValueError("fixture loading error")
        if ref.key not in _WEIGHTS:
            _WEIGHTS[ref.key] = int(ref.path.read_text())
            print(f"fixture loaded {ref.key}", flush=True)
        return games + _WEIGHTS[ref.key]
    if isinstance(player, Shift):
        return _score(player.over, games) + player.amount
    raise TypeError(f"unknown player {type(player).__name__}")


def play(match: Match) -> Tables:
    return {
        "scores": [
            {"seat": seat, "score": _score(restore(player), match.games)}
            for seat, player in enumerate(match.players)
        ]
    }


def play_batch(matches: Sequence[Match[Config]], emit: Emit[Config]) -> None:
    for match in matches:
        try:
            tables = play(match)
        except ValueError as error:
            emit(match, error)
        else:
            emit(match, tables)


def checkpoint(name: str) -> CheckpointPlayer:
    path = Path(__file__).with_name("weights.txt")
    data = path.read_bytes()
    return checkpoint_player(
        CheckpointRef(
            address=name,
            artifact=ArtifactRef(
                uri=path.as_uri(), sha256=sha256(data).hexdigest(), size_bytes=len(data)
            ),
        )
    )
