"""Play a small checkpoint panel twice to see checkpoint reuse and match resume.

uv run python examples/vectorized.py
"""

from collections.abc import Sequence
from hashlib import sha256
from pathlib import Path

from pydantic import JsonValue

from etude.checkpoints import CheckpointRef
from etude.eval.match import environment
from etude.eval.records import (
    Benchmark,
    CheckpointPlayer,
    Code,
    Match,
    Seating,
    checkpoint_player,
)
from etude.eval.result import Emit
from etude.eval.tournament import evaluating
from etude.records import ArtifactRef
from etude.storage import default_root

_MODELS: dict[str, int] = {}


def _load(checkpoint: CheckpointRef) -> int:
    if checkpoint.key not in _MODELS:
        _MODELS[checkpoint.key] = int(checkpoint.path.read_text())
        print(f"loaded {checkpoint.key}", flush=True)
    return _MODELS[checkpoint.key]


def play_batch(
    matches: Sequence[Match[dict[str, JsonValue]]], emit: Emit[dict[str, JsonValue]]
) -> None:
    player = matches[0].players[0]
    assert isinstance(player, CheckpointPlayer)
    strength = _load(player.checkpoint)
    # One vector of outcomes uses the same loaded checkpoint for every deal.
    scores = [(match.seed % 10 < strength) for match in matches]
    for match, won in zip(matches, scores, strict=True):
        emit(match, {"scores": [{"seat": 0, "won": won}, {"seat": 1, "won": not won}]})


def _checkpoint(root: Path, strength: int) -> CheckpointPlayer:
    path = root / f"strength-{strength}.txt"
    data = str(strength).encode()
    path.write_bytes(data)
    return checkpoint_player(
        CheckpointRef(
            address=f"demo/strength-{strength}",
            artifact=ArtifactRef(
                uri=path.as_uri(), sha256=sha256(data).hexdigest(), size_bytes=len(data)
            ),
        )
    )


def main() -> None:
    directory = default_root().resolve()
    weights = directory / "vectorized-weights"
    weights.mkdir(parents=True, exist_ok=True)
    panel = Benchmark(
        name="PANEL",
        environment=environment("vectorized"),
        seatings=tuple(
            Seating(
                name=f"strength-{strength}",
                players=(_checkpoint(weights, strength), Code(name="baseline")),
                games=32,
            )
            for strength in (3, 5, 7)
        ),
    )
    matches = [match for seating in panel.seatings for match in seating.matches()]
    with evaluating(
        panel,
        experiment="vectorized",
        matches=matches,
        run=panel.name,
        directory=directory,
        resume=True,
    ) as run:
        result = run.play_batch(play_batch)
    print(f"played={result.played} skipped={result.skipped}")


if __name__ == "__main__":
    main()
