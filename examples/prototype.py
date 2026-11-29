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
        path = run.out / "coin.json"
        path.write_text(counts.model_dump_json())
        run.checkpoint(path)


def load(checkpoint: etude.CheckpointRef) -> etude.ModelForward:
    counts = Counts.model_validate_json(checkpoint.path.read_text())
    probability = counts.heads / counts.tosses
    return lambda inputs: [probability] * len(inputs)


def fair(inputs: list[object]) -> list[object]:
    return [0.5] * len(inputs)


async def play(match: etude.Match[Rules], agents: list[etude.Forward]) -> etude.Tables:
    target = Random(f"{match.seed}:game").random() < match.config.heads
    scores: list[dict[str, bool | int | float | str | None]] = []
    for seat, agent in enumerate(agents):
        probability = float(str(await agent.one(None)))
        action = Random(f"{match.seed}:player:{seat}").random() < probability
        scores.append({"seat": seat, "won": action == target})
    return {"scores": scores}


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        agents=etude.Agents(load=load),
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair", fn=fair),
        games=8,
        base_seed=42,
        max_hours=0.01,
    )
