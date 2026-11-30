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
(the displayed score). The actual work lives in `train(config)` and
`play(match)`.

`etude run` trains each stage declared by `training_jobs(state)`, plays
matches from the saved checkpoints and writes the report. To run the steps
one at a time, use `etude train`, `etude eval` and `etude report`. Run
`etude run` again to skip completed runs and delivered matches.
Increase the seating's `games` to add seed indices without replaying its
prefix. To keep the local training records, eval results and report together
in a directory you choose, pass `--source DIR`.

After a saved stop, repeat the same `etude run` command to resume training
and finish the remaining seeds and evals. For a failed seed, use the printed
`etude run --resume` command. It uses the same records directory and
continues through eval and the report.

`track(config=config)` gets the run's identity and seed from Etude.
`run.resume(extra=Counts())` restores counters; `run.save()` keeps resumable
state; `run.checkpoint(path)` publishes the model for other runs. A save and a
checkpoint serve different readers. See [training](training.md).

Each eval match is one config, resolved players and one index. Its seed is
independent of the players, so opponents face the same draws. Your game splits
that seed into config, engine and player streams. Inside `play(match)`, the
prototype reads each checkpoint's local `checkpoint.path` (cached in module
state) and plays the `Code` baseline directly. See [evaluation](evaluation.md)
for wrappers, vectorized `play_batch` engines and model libraries.

## Rent a GPU for the same file

Export your bucket URI in `ETUDE_STORAGE` and inject a provider key (for example
`RUNPOD_API_KEY`, `VAST_API_KEY`, or `AWS_*`) and bucket credentials through
your secret store. Substitute your bucket name and region below. The prototype
caps each job at $0.50 and 0.01 hours. Preview the offers with `--quote`, set the
experiment ceiling, then run with `--gpu L4 --open` to rent a machine.

```text
$ uv sync --extra s3
$ export AWS_REGION=us-west-2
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
report: /path/to/checkout/reports/prototype.html
prototype: $0.14 of $2.00 committed, rented machines deleted
```

Etude rents the cheapest available L4, streams job output and queues evals
as checkpoints arrive. The closing line confirms the rentals were deleted.
Repeat the command to rebuild the report from the delivered results.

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
