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
$ uv run etude run examples/prototype.py
prototype
... training output ...
eval prototype: 8 new, 0 running, 0 failed, 8 played
report: etude report examples/prototype.py --open
$ uv run etude report examples/prototype.py --open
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

`etude run` trains at the compact address `prototype` and plays the matches from
`state.checkpoints` against `fair`. Repeat it to skip completed training and
delivered matches. Increase `games` to add seed indices while keeping matches
you've already played. Use `--source DIR` to choose where the records go. To run
the steps separately, use `etude train` and `etude eval`.
Run `etude report FILE --open` to export and open a snapshot of those results.
For live curves and reports, start the [Etude Server](tracking.md#etude-server)
and set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` before running the prototype;
each run prints a `server:` link to its curves and report. Query stored match
tables locally with `etude.statsdb("prototype")`.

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

The base `etude-sdk` install includes S3/R2 bucket access and launching (add
`etude-sdk[controller]` if you launch on Colab). Set your bucket URI in
`ETUDE_STORAGE` and inject the provider and bucket credentials through your
secret store. Substitute your bucket and region.

```sh
export AWS_REGION=us-west-2
export ETUDE_STORAGE=s3://YOUR_BUCKET/etude/demo
uv run etude run examples/prototype.py --gpu L4 --quote
uv run etude limit set prototype --max-usd 2
uv run etude run examples/prototype.py --gpu L4
```

The quote previews offers. The last command rents the cheapest available L4,
streams job output, queues evals as checkpoints land, and confirms the
rentals were deleted. Repeat it to finish any remaining runs or matches; with
the [Etude Server](tracking.md#etude-server) configured, the experiment's
report updates as evaluations land.

If you've synced the compact local run to the delivery bucket, seed 0 can
reuse that run by job name and seed. A fresh rental trains at
`prototype/prototype@0`. Fetch its checkpoint with:

```sh
uv run etude fetch prototype/prototype@0 coin-20.json fetched
```

See the [launcher guide](launcher.md#running-an-experiment) for configured targets,
GPU names and recovery. Dollar and time caps bound admission. Your provider
determines the final bill. See [limits](limits.md).
