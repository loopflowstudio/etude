"""Warm-start a second stage and score it from an ordinary Python script."""

from random import Random

from coin_model import Config, Counts
from prototype import fair, load, play
from prototype import train as train

import etude


def train_from_start(config: Config) -> None:
    with etude.track(config=config) as run:
        start = Counts.model_validate_json(run.input("start").read_text())
        counts = run.resume(extra=start)
        for update in run.steps("updates", to=config.updates, save_every=1):
            counts.heads += Random(f"{run.seed}:{update}").random() < config.heads
            counts.tosses += 1
            run.log({"heads": counts.heads / counts.tosses})
            run.save()
        path = run.out / "coin.json"
        path.write_text(counts.model_dump_json())
        run.checkpoint(path)


def main() -> None:
    experiment = etude.Experiment("coin")
    stage1 = experiment.train(train, Config(updates=20), job="stage1")
    assert stage1.final is not None
    stage2 = experiment.train(
        train_from_start, Config(updates=40), job="stage2", start=stage1.final
    )
    assert stage2.final is not None
    arena = experiment.arena(
        play=play,
        agents=etude.Agents(load=load),
        measure=etude.Score(table="scores", value="won"),
        games=64,
    )
    scored = arena.score(stage2.final, vs=etude.Code(name="fair", fn=fair))
    print(
        f"win_rate={scored.value} interval={scored.interval} "
        f"played={scored.played} reused={scored.reused}"
    )
    with experiment.db() as db:
        print(
            db.sql("select seat, avg(won::int) from scores group by seat order by seat").fetchall()
        )


if __name__ == "__main__":
    main()
