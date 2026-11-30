from functools import cache
from pathlib import Path
from random import Random

from coin_model import Config, Counts, Rules

import etude


def train(config: Config) -> None:
    with etude.track(config=config) as run:
        counts = run.resume(extra=Counts())
        for update in run.steps("updates", to=config.updates, save_every=1):
            counts.heads += Random(f"{run.seed}:{update}").random() < config.heads
            counts.tosses += 1
            run.log({"heads": counts.heads / counts.tosses})
            run.save()
        path = run.out / f"coin-{counts.tosses}.json"
        path.write_text(counts.model_dump_json())
        run.checkpoint(path)


@cache
def _probability(path: Path) -> float:
    counts = Counts.model_validate_json(path.read_text())
    return counts.heads / counts.tosses


def play(match: etude.Match[Rules]) -> etude.Tables:
    target = Random(f"{match.seed}:game").random() < match.config.heads
    scores: list[dict[str, bool | int | float | str | None]] = []
    for seat, player in enumerate(match.players):
        p = 0.5
        if isinstance(player, etude.CheckpointPlayer):
            p = _probability(player.checkpoint.path)
        action = Random(f"{match.seed}:player:{seat}").random() < p
        scores.append({"seat": seat, "won": action == target})
    return {"scores": scores}


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair"),
        games=8,
        base_seed=42,
        max_hours=0.01,
    )
