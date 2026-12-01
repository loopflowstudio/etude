# Your first experiment

This guide takes an author from a local training/eval prototype to the same
experiment on rented GPUs.

In Etude's three roles, your laptop or SSH host is the controller, local or
rented compute runs jobs as workers with the base install, and the shared
Postgres server shows live results locally or in the cloud.

From this repository checkout, run:

```text
$ uv sync
$ uv run etude check examples/prototype.py
$ uv run etude run examples/prototype.py --open
prototype
... training output ...
eval prototype: 8 new, 0 running, 0 failed, 8 played
report: ~/.etude/track/reports/prototype.html
```

[`examples/prototype.py`](../examples/prototype.py) is the local
experiment. It learns a coin's bias, publishes a JSON checkpoint, compares its
predictions with a fair-coin baseline, and reports the win rate without a model
library. For a separate project, copy it as `experiment.py` and copy
[`coin_model.py`](../examples/coin_model.py) beside it. Run `uv init` if needed, then
`uv add etude-sdk`.

`etude check` runs the file's declarations locally and prints the planned
matches. If a declaration fails, it points to the source line and shows a fix
when one is available. Run `uv run etude guide` for a complete example and the
command list.

The file imports `etude` and defines `train(config)`, synchronous `play(match)`,
and a short `eval_jobs(state)`:

```python
def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair"),
        games=8,
        base_seed=42,
        max_hours=0.01,
    )
```

`etude run` trains at the compact address `prototype`, plays the matches from
`state.checkpoints` against `fair`, and renders the report. Repeat it to skip
completed training and delivered matches. Increase `games` to add seed
indices while keeping matches you've already played. Use `--source DIR` to
choose where the records and report go. To run the steps separately, use
`etude train`, `etude eval` and `etude report`.
For live curves and shared reports, start the [Etude Server](tracking.md#etude-server)
before running the prototype.

Repeat the same `etude run` command after a saved stop. For a failed run, use
the printed `etude run --resume` command to finish in the same records directory.

`etude.track(config=config)` gets the run's identity and seed from Etude.
`run.resume(extra=Counts())` restores counters; `run.save()` keeps resumable
state; `run.checkpoint(path)` publishes the model for other runs. A save and a
checkpoint serve different readers. See [training](training.md).

Each eval match is one config, resolved players and one index. Its seed is
independent of the players, so opponents face the same draws. Your game splits
that seed into config, engine and player streams. Inside `play(match)`, the
prototype reads each checkpoint's local `checkpoint.path` (cached in module
state) and plays the `Code` baseline directly. See [evaluation](evaluation.md)
for wrappers, vectorized `play_batch` engines and model libraries.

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

## Rent a GPU for the same experiment

To run the prototype on a rental, add the declaration below to
`examples/prototype.py`. Import `Decimal` at the top of the file, add
`max_usd=Decimal("0.50")` to its `EvalJob`, and commit the changes.

```python
from decimal import Decimal

import etude


def training_jobs() -> etude.TrainingJob[Config]:
    return etude.TrainingJob(
        name="prototype",
        train=train,
        config=Config(),
        smoke=Config(updates=1),
        seeds=(0,),
        max_hours=0.01,
        max_usd=Decimal("0.50"),
    )
```

Install the `controller` extra for launching and S3/R2 bucket access (`uv add 'etude-sdk[controller]'`
in a separate project). Set your bucket URI in `ETUDE_STORAGE` and inject the
provider and bucket credentials through your secret store. Substitute your
bucket and region.

```sh
uv sync --extra controller
export AWS_REGION=us-west-2
export ETUDE_STORAGE=s3://YOUR_BUCKET/etude/demo
uv run etude run examples/prototype.py --gpu L4 --quote
uv run etude limit set prototype --max-usd 2
uv run etude run examples/prototype.py --gpu L4 --open
```

The quote previews offers. The last command rents the cheapest available L4,
streams job output, queues evals as checkpoints land, and confirms the
rentals were deleted. Repeat it to rebuild the report from delivered results.

If you've synced the compact local run to the delivery bucket, seed 0 can
reuse that run by job name and seed. A fresh rental trains at
`prototype/prototype@0`. Fetch its checkpoint with:

```sh
uv run etude fetch prototype/prototype@0 coin-20.json fetched
```

See the [launcher guide](launcher.md#running-an-experiment) for configured targets,
GPU names and recovery. Dollar and time caps bound admission. Your provider
determines the final bill. See [limits](limits.md).
