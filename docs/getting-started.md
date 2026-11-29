# Your first experiment

This guide takes an author from a local training/eval prototype to the same
experiment on rented GPUs.

From this repository checkout, run:

```text
$ uv sync
$ uv run etude check examples/prototype.py
$ uv run etude run examples/prototype.py --open
prototype/coin@0
... training output ...
eval prediction: 8 new, 0 running, 0 failed, 8 played
report: ~/.etude/track/reports/prototype.html
```

[`examples/prototype.py`](../examples/prototype.py) is the complete experiment.
It learns a coin's bias, publishes a JSON checkpoint, compares its predictions
with a fair-coin baseline, and reports the success rate. It needs no model
library. For a separate project, copy it as `experiment.py`, run
`uv init` if needed, then `uv add 'etude-sdk[eval]'`.

`etude check` runs the file's declarations locally and prints the planned
runs and matches. If a declaration fails, it points to the source line and
shows a fix when one is available. Run `uv run etude guide` for a complete
example and the command list.

The file defines `training_jobs()` (training config and independent run seeds),
`eval_jobs(state)` (checkpoint selection and match generator), and `report()`
(the displayed score). The actual work lives in `train(config)`,
`play(match, agents)`, `load(checkpoint)` and `build(player, leaves)`.

`etude run` trains each stage declared by `training_jobs(state)`, plays
matches from the saved checkpoints and writes the report. To run the steps
one at a time, use `etude train`, `etude eval` and `etude report`. Run
`etude run` again to skip completed runs and delivered matches.
Increase the seating's `games` to add seed indices without replaying its
prefix. To keep the local training records, eval results and report together
in a directory you choose, pass `--source DIR`.

After a saved stop, repeat the same `etude run` command to resume training
and finish the remaining seeds and evals. For a failed seed, use the printed
`etude train --resume` command, then repeat `etude run`. Both commands accept
`--source DIR` so they can use the same records.

`track(config=config)` gets the run's identity and seed from Etude.
`run.resume(extra=Counts())` restores counters; `run.save()` keeps resumable
state; `run.checkpoint(path)` publishes the model for other runs. A save and a
checkpoint serve different readers. See [training](training.md).

Each eval match is one config, resolved players and one index. Its seed is
independent of the players, so opponents face the same draws. Your game splits
that seed into config, engine and player streams. The prototype's `load`
returns a deterministic list-in/list-out function; `build` supplies the
baseline. See [evaluation](evaluation.md) for wrappers and model libraries.

## Rent a GPU for the same file

Export your bucket URI in `ETUDE_STORAGE` and inject a provider key (for example
`RUNPOD_API_KEY`, `VAST_API_KEY`, or `AWS_*`) and bucket credentials through
your secret store. Substitute your bucket name below; the prototype already
caps each job at $0.50 and 0.01 hours. Quotes rent nothing; the second command
can spend money.

```text
$ export ETUDE_STORAGE=s3://YOUR_BUCKET/etude/demo
$ uv run etude run examples/prototype.py --gpu L4 --quote
$ uv run etude limit set prototype --max-usd 2
$ uv run etude run examples/prototype.py --gpu L4 --open
gpu L4
  runpod  NVIDIA L4  $0.43/hour  rentable now
  ec2     L4         $0.8226/hour  rentable now
  vast    no key: VAST_API_KEY is not set
renting from runpod at $0.43/hour; records in s3://YOUR_BUCKET/etude/demo
prototype: limited to $2.00; $0.00 committed
prototype/coin@0  new, running
prototype/coin@0 | ... job output as it arrives ...
prototype/coin@0  running, steps 20, ~$0.04, machine runpod-l4-41840a01c3b1
prototype/coin@0  finished
eval prediction: 8 new, 0 running, 0 failed, running prototype/evals-a1b2c3d4e5f6
...
report: reports/prototype.html
prototype: $0.14 of $2.00 committed
```

`etude run --gpu L4` checks each provider whose key is in the environment,
picks the cheapest rentable offer, and records its storage, provider and
one-machine on-demand configuration. `etude limit set` sets the spending
ceiling for the experiment and creates the launcher database on first use.

While attached, `etude run` streams job output, queues eval matches as
checkpoints land and rewrites the report. After training, it waits for the
rental to be deleted before admitting a new eval pass. Queued work waits for
busy targets and spot retries. If it is blocked by funding or target settings,
Etude prints the reason and a cancellation command. It leaves every
rental deleted on completion. Press Ctrl-C to cancel runs this invocation
started and wait for their machines to be deleted, or pass `--detach` to submit
the first pass and come back later with the printed command. Running the same
command again after completion does nothing new, calls no provider, writes the
report and exits `0`.

Fetch the published checkpoint to inspect it locally:

```sh
uv run etude fetch prototype/coin@0 coin.json fetched
```

Check offline first (`etude check`), quote before spending (`--quote`), then
run with a spending limit. Dollar and time caps bound admission, not the
provider's final bill. [The launcher guide](launcher.md) explains canonical GPU
names, `--spot`, `--timeout`, configuring pools and on-demands by hand,
explicit `launch`/`queue`/`wait`, and cancellation; [limits](limits.md) lists
the sharp edges.
