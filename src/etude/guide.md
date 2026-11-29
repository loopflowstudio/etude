# Etude guide

Offline reference for experiment authors and coding agents.

## Workflow

Save and commit the example below as `experiment.py` in a uv project with
`etude-sdk[eval]` installed. For the rental commands, use your configured
on-demand name in place of `gpu`. Validate the file offline, set the
experiment's spending limit, quote the pass, launch, then wait for runs to
finish and rentals to be deleted.

```sh
uv run etude check experiment.py
uv run etude limit set 'experiment' --max-usd 5
uv run etude launch experiment.py --rent gpu --quote
uv run etude launch experiment.py --rent gpu
uv run etude wait
```

For local iteration on this computer:

```sh
uv run etude check experiment.py
uv run etude smoke experiment.py
uv run etude train experiment.py
uv run etude eval experiment.py
uv run etude report experiment.py --open
```

- `etude check` executes the declarations locally and prints planned runs
  and matches. Errors name the source line and include a fix when available.
  Pass `--source DIR` to count remaining work from local results.
- `etude launch --quote` reads storage and provider availability to price the
  pass without submitting or renting.
- `etude launch` starts what fits and queues the rest; `etude queue` records
  intent without waiting for a provider. Running either again submits only
  missing work.
- Every command is one of three kinds: **read** (answers locally, never waits
  on another machine), **ask** (records intent and returns ids) or **wait**
  (contacts another machine and accepts an optional time limit).

## Conventions

- **Python 3.12 and uv.** Run commands with `uv run etude ...`. Use
  `import etude` for common author names; import report panels, relative seats,
  storage and launcher helpers from their defining modules (`__all__`).
- **Experiment files.** Define `training_jobs()` (optionally taking
  `state: etude.ExperimentState`), `eval_jobs(state: etude.ExperimentState)`
  and optionally `report() -> etude.Report`. For local iteration, a file with
  `train(config)` and `eval_jobs(state)` works without `training_jobs()` or
  `report()`. A plain file with only `train(config)` is a local recipe for
  `etude train`. A file with only `report()` can be used with `etude report`.
- **Imperative scripts.** To own `main()` locally (curricula, self-play loops,
  notebooks), hold `experiment = etude.Experiment(name)` and
  `arena = experiment.arena(...)`, calling `experiment.train(...)` and
  `arena.score(player, vs=...)` under `if __name__ == "__main__":`.
- **Addresses and seeds.** Every declared run's address is
  `EXPERIMENT/JOB@SEED` (`EXPERIMENT` defaults to the file stem; `--experiment`
  overrides it). Training `seeds` must be nonempty and distinct; each makes an
  independent run. Eval `games=N` generates match indices `0..N-1` from
  `base_seed`; raising `N` preserves completed matches.
- **Training.** `train(config: Config) -> None` takes a Pydantic config model
  and opens `with etude.track(config=config) as run:`. Call `run.resume(...)`
  and `run.save()` to survive retries and spot preemption, and
  `run.checkpoint(...)` to publish immutable models for evaluation. Give every
  launched job a finite `max_hours` (and `max_usd` for rentals) and a `smoke=`
  config for `etude smoke`.
- **Evaluation.** Write `async def play(match, agents) -> etude.Tables` (or an
  async generator `play_many(matches)` for vectorized engines), never a
  synchronous `def play`. Await `agent.one(x)` for a single input or
  `forward.batch(array)` for a pre-collated array. Use
  `etude.Code(name=..., fn=...)` for an inline baseline without `build`, and
  `etude.EvalJob(play=..., agents=..., checkpoints=state.checkpoints, vs=..., games=...)`
  for a benchmark without explicit `Benchmark`/`Seating`. Game functions,
  loaders, `Code(fn=...)` baselines, `build` hooks and player wrapper records
  must be importable top-level definitions in a `.py` module. Put
  `load(checkpoint)` and heavy model-library imports (such as `torch`) in a
  separate module from `play` so shared-inference game processes stay light.
- **Checkpoints and players.** `load(checkpoint: etude.CheckpointRef) -> etude.ModelForward`
  returns a deterministic list-in/list-out callable. Sampling belongs in game
  code, seeded from `match.seed`. Checkpoints coerce directly wherever a seat
  is accepted (`vs=`, `arena.score`, `Seating.players`).

## Minimal experiment

```python
from collections.abc import Sequence
from decimal import Decimal
from random import Random

from pydantic import BaseModel, Field

import etude


class Config(BaseModel):
    updates: int = Field(default=10, ge=1)
    heads: float = Field(default=0.7, ge=0, le=1)


class Rules(BaseModel, frozen=True):
    heads: float = Field(default=0.7, ge=0, le=1)


class Counts(BaseModel):
    heads: int = 0
    tosses: int = 0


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


# Keep heavy model-library imports (e.g. torch) in load's own module, not play's.
def load(checkpoint: etude.CheckpointRef) -> etude.ModelForward:
    counts = Counts.model_validate_json(checkpoint.path.read_text())
    probability = counts.heads / counts.tosses

    def forward(inputs: list[object]) -> list[object]:
        return [probability for _ in inputs]

    return forward


def fair(inputs: list[object]) -> list[object]:
    return [0.5 for _ in inputs]


async def play(match: etude.Match[Rules], agents: Sequence[etude.Forward]) -> etude.Tables:
    target = Random(f"{match.seed}:game").random() < match.config.heads
    scores: list[dict[str, bool | int | float | str | None]] = []
    for seat, agent in enumerate(agents):
        probability = await agent.one(None)
        guess = Random(f"{match.seed}:player:{seat}").random() < float(str(probability))
        scores.append({"seat": seat, "won": guess == target})
    return {"scores": scores}


def training_jobs() -> etude.TrainingJob[Config]:
    return etude.TrainingJob(
        name="coin",
        train=train,
        config=Config(),
        smoke=Config(updates=1),
        seeds=(0, 1),
        max_hours=0.1,
        max_usd=Decimal("0.50"),
    )


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        agents=etude.Agents(load=load, devices=("cpu",)),
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair", fn=fair),
        games=8,
        base_seed=42,
        max_hours=0.1,
        max_usd=Decimal("0.50"),
    )
```
