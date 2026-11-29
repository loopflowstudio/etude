# Your first experiment

This guide takes an author from a local training/eval prototype to the same
experiment on one rented machine.

From this repository checkout, run:

```sh
uv sync
uv run etude check examples/prototype.py
uv run etude train examples/prototype.py
uv run etude eval examples/prototype.py
uv run etude report examples/prototype.py --open
```

[`examples/prototype.py`](../examples/prototype.py) is the local
experiment. It learns a coin's bias, publishes a JSON checkpoint, compares its
predictions with a fair-coin baseline, and reports the win rate without a model
library. For a separate project, copy it as `experiment.py` and copy
[`coin_model.py`](../examples/coin_model.py) beside it. Run `uv init` if needed, then
`uv add 'etude-sdk[eval]'`.

`etude check` runs the file's declarations locally and prints the planned
matches. If a declaration fails, it points to the source line and shows a fix
when one is available. Run `uv run etude guide` for a complete example and the
command list.

The file imports `etude` and defines `train(config)`, `load(checkpoint)`,
`fair(inputs)`, `async def play(match, agents)`, and a short `eval_jobs(state)`:

```python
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
```

`etude train` calls `train(config)` under the run address `prototype`.
`etude eval` reads `state.checkpoints` and plays them against `fair`.
`etude report` renders the logged metrics and numeric eval columns. Run
`etude eval` again to skip delivered matches. Increase `games` to add seed
indices while keeping the matches you've already played.

`etude.track(config=config)` gets the run's identity and seed from Etude.
`run.resume(extra=Counts())` restores counters; `run.save()` keeps resumable
state; `run.checkpoint(path)` publishes the model for other runs. A save and a
checkpoint serve different readers. See [training](training.md).

Each eval match is one config, resolved players and one index. Its seed is
independent of the players, so opponents face the same draws. Your game splits
that seed into config, engine and player streams. `load` returns a deterministic
list-in/list-out function, `play` awaits `agent.one(None)`, and
`etude.Code(name="fair", fn=fair)` runs the baseline directly in the game
process. See [evaluation](evaluation.md) for wrappers, `Agents(build=...)` and
model libraries.

## Own the loop from Python

When you want to control training and evaluation from your own script—for a
curriculum, a self-play loop or a notebook—hold an `etude.Experiment` and an
`Arena`:

```sh
ETUDE_TRACK_DIR=/tmp/demo uv run python examples/curriculum.py
ETUDE_TRACK_DIR=/tmp/demo uv run python examples/curriculum.py
```

```text
# first run: trains each stage and plays 64 matches against fair
win_rate=0.484375 interval=(0.359375, 0.609375) played=64 reused=0

# second run: finished runs and delivered matches are reused
win_rate=0.484375 interval=(0.359375, 0.609375) played=0 reused=64
```

`experiment.train` resumes stopped stages on re-run and reuses finished
stages. `arena.score` reuses delivered matches in the game's environment and
returns a `MatchScore`. See
[Owning the loop with Experiment and Arena](evaluation.md#owning-the-loop-with-experiment-and-arena).

## Put the same file on one rental

To run training and evaluation on a rented machine, add `training_jobs()` (with
explicit seeds and time/dollar caps) and `max_usd` on `eval_jobs` to your
`experiment.py`. Use the file stem as the job name so seed 0 can reuse the
compact run from local training.

```python
from decimal import Decimal

import etude


def training_jobs() -> etude.TrainingJob[Config]:
    return etude.TrainingJob(
        name="experiment",
        train=train,
        config=Config(),
        smoke=Config(updates=1),
        seeds=(0,),
        max_hours=0.01,
        max_usd=Decimal("0.10"),
    )
```

First configure your own bucket and inject provider/bucket credentials through
your secret store. Substitute your bucket name below; these commands can spend
money.

```sh
uv run etude database upgrade
uv run etude storage add demo --bucket YOUR_BUCKET --prefix etude/demo --provider s3 --region us-west-2
uv run etude provider set runpod --kind runpod --storage demo
uv run etude ondemand add demo-cpu --provider runpod --vcpus 2 --memory-gb 4 \
    --max 1 --max-usd-per-hour 0.40
uv run etude limit set experiment --max-usd 0.20
```

To reuse a local run, train this file before adding `training_jobs()`, then
sync its runs directory to the configured bucket. Use a directory containing
the runs you intend to upload.

```sh
uv run etude sync --directory "${ETUDE_TRACK_DIR:-$HOME/.etude/track}" --to s3://YOUR_BUCKET/etude/demo
```

Launch matches the compact `experiment` run by job name and seed. If it has
no matching run in the source, it schedules `experiment/experiment@0`.

```sh
uv run etude launch experiment.py --rent demo-cpu --quote
uv run etude launch experiment.py --rent demo-cpu
uv run etude wait
```

`limit set` stores the spending limit for the `experiment` label in the launcher
database so it holds across both launches. A synced checkpoint lets the first
launch schedule its eval matches. If the first launch trains a fresh run,
launch again after that run finishes.

```sh
uv run etude launch experiment.py --rent demo-cpu
uv run etude wait
uv run etude report experiment.py --source s3://YOUR_BUCKET/etude/demo --open
```

Each `wait` returns once its runs are done and the machine rented for them is
deleted, so the next launch can rent again under `--max 1`. If the rental
trained the model, `uv run etude fetch experiment/experiment@0 coin.json fetched`
copies its checkpoint to `fetched/coin.json`.

A quote rents nothing: check offline first (`etude check`), quote before
spending (`--quote`), then launch and wait. Dollar and time caps bound
admission, not the provider's final bill. [The launcher guide](launcher.md)
explains `check`, storage, credentials, owned machines and cancellation;
[limits](limits.md) lists the sharp edges.

For a bounded wait from Python, call `etude.launch.client.wait(timeout=120)`;
the CLI `etude wait` waits until its selected runs finish and their rented
machines are deleted.
