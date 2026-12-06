# Your first experiment

This guide takes an author from a local training/eval prototype to the same
experiment on an owned machine or rented GPU.

With the base `etude-sdk` install, standalone local commands run with no server
or database, and remote commands talk over HTTP to the Postgres-backed Etude
Server (`etude-sdk[server]`), whose headless provisioner dispatches work to
joined owned machines and rented compute.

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
For live curves and reports, start a local [Etude Server](tracking.md#etude-server)
with `uv run --extra server etude server up`, export the printed
`ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY`, and run the prototype; each run
prints a `server:` link to its curves and report. Query stored match tables
locally with `etude.statsdb("prototype")`.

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

## Run on an owned machine or rented GPU

To run the prototype on a joined pool or cloud rental, add the declaration below
to `examples/prototype.py`. Import `Decimal` at the top of the file, add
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

Point `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` on your laptop at your
[Etude Server](tracking.md#etude-server). Cloud rentals connect outbound over
HTTPS to `ETUDE_SERVER_URL`, so renting requires a server origin the rented
machine can reach over HTTPS (a local `http://127.0.0.1:8765` server works for
local runs and same-host pools). Cloud provider keys and bucket write
credentials live on `etude server provisioner`, not on your laptop or in
`etude server run`.

```sh
# Configure storage and a provider once (provisioner holds the credentials)
uv run etude storage add west --bucket YOUR_BUCKET --prefix etude/demo --provider s3 --region us-west-2
uv run etude provider set runpod --kind runpod --storage west

# Quote, set a spending ceiling, and rent an L4
uv run etude run examples/prototype.py --gpu L4 --quote
uv run etude limit set prototype --max-usd 2
uv run etude run examples/prototype.py --gpu L4
```

The quote previews cached offers from the server. The last command admits the
work on the cheapest available L4, streams job output, queues evals as
checkpoints land, and confirms the rentals were deleted. Repeat it to finish
any remaining runs or matches; the experiment's report updates on the server as
evaluations land.

To try queued pool dispatch on the same host, start the server with
`uv run --extra server etude server up --join`, add the declaration and commit
it, then submit and wait. The new `local` pool is the default target when none
was set. It has no storage, so evaluate from the joined machine's records:

```sh
uv run etude launch examples/prototype.py
uv run etude wait --experiment prototype
uv run etude launch examples/prototype.py --source "${ETUDE_HOME:-$HOME/.etude}/machine/track"
uv run etude wait --experiment prototype
```

For a separate machine you own (such as a
workstation or Mac Mini behind NAT) with zero SSH and no cloud keys, create a
pool, join the machine with a one-time token, and pass `--pool`:

```sh
uv run etude pool add mini --slots 1
# On the server host:
join_token="$(uv run --extra server etude server token create --owner alice --machine mac-mini --pool mini)"
# On the owned machine:
ETUDE_SERVER_URL="$ETUDE_SERVER_URL" uv run etude machine join --token "$join_token"
# On your laptop:
uv run etude run examples/prototype.py --pool mini
```

A pool without storage keeps each run's checkpoints on the machine that trained
it, so your laptop can launch training but cannot see what to evaluate. Either
give the pool storage (`etude pool add mini --storage west`) or run the same
command on the joined machine with `--source "$ETUDE_HOME/machine/track"`; its
evals are then placed on that machine.

If you've synced the compact local run to the delivery bucket, seed 0 can
reuse that run by job name and seed. A fresh launched run trains at
`prototype/prototype@0`. Fetch its checkpoint from a storage-backed run (using
your laptop's bucket read credentials) with:

```sh
uv run etude fetch prototype/prototype@0 coin-20.json fetched
```

See the [launcher guide](launcher.md#running-an-experiment) for configured targets,
GPU names and recovery. Dollar and time caps bound admission. Your provider
determines the final bill. See [limits](limits.md).
