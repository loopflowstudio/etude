# Training

This guide is for authors adding saves, checkpoints and clocks to their own
learning loop; [the first experiment](getting-started.md) runs without a model library.

```python
import etude


def train(config: Config) -> None:
    with etude.track(config=config) as run:
        model, optimizer = build(config, seed=run.seed)
        run.resume(model=model, optimizer=optimizer)
        for update in run.steps("updates", to=config.updates, save_every=25):
            run.log(one_update(model, optimizer))
            run.save()
            if update % 500 == 0:
                run.checkpoint(policy=model)
        run.checkpoint(policy=model)
```

Etude calls `train(config)` with its annotated Pydantic config. Your code owns
learning, model libraries and devices. Use Python 3.12 and install those libraries
in the job's environment. A plain file with just `train` can run directly:

```sh
uv run etude train train.py
uv run etude train train.py --resume --until updates=2000
```

## Jobs, runs and seeds

```python
from decimal import Decimal

import etude


def training_jobs() -> list[etude.TrainingJob]:
    return [
        etude.TrainingJob(
            name="base",
            train=train,
            config=Config(),
            smoke=Config(updates=1),
            seeds=(0, 1, 2),
            max_hours=2,
            max_usd=Decimal("4"),
        )
    ]
```

Each seed makes an independent run: `experiment/base@0`, `@1`, `@2`.
The file stem names the experiment; `--experiment` overrides it. A plain
`train(config)` file uses the experiment name alone. Reusable training code
names no experiment. `run.seed` comes from the command; seed every library you
use and register random state when continuation must preserve a random stream.

`etude train FILE.py --job base --seed 0` runs here. `etude launch FILE.py`
reconciles every declaration with retained results and allocates machines; see
[the launcher](launcher.md). To drive training from your own local Python
script or notebook, call `etude.Experiment("experiment").train(train, Config(),
job="base", seed=0)` or open `with etude.Experiment("experiment").track(Config(),
job="base", seed=0) as run:` directly around your loop (see
[Experiment and Arena](evaluation.md#owning-the-loop-with-experiment-and-arena)).
Re-run the script after Ctrl-C to pick up the stopped stage and proceed to the
next one. Pass `resume=True` to retry a failed stage or extend a finished stage
to a later `until=`. Config, seed and any
`start=` or `parents=` checkpoints identify a script stage, including when it has already
finished. Config and seed must also agree when resuming through
`etude train --resume`. Changing the target with `--until` (or `until=`)
preserves absolute coordinates.

## Carrying on

`run.resume(**objects)` registers objects with `state_dict` and `load_state_dict`,
including PyTorch models, optimizers and schedulers. `run.save()` writes the
registered state when due: by default every five minutes, or at `save_every`
steps / `save_every_seconds` seconds. Call save each iteration; completion and
planned stop save too. Register everything required to continue learning.

Register `export` and `restore` together to save custom files with JSON
counters. Passing just one to `run.resume` raises `ValueError`. The same
save can include PyTorch objects when needed.

```python
from pathlib import Path

from pydantic import BaseModel

import etude


class Counts(BaseModel):
    games: int = 0


def train(config: Config) -> None:
    with etude.track(config=config) as run:
        learner = build_learner(config, seed=run.seed)

        def export(folder: Path) -> None:
            learner.write(folder / "weights.bin")

        def restore(folder: Path) -> None:
            learner.read(folder / "weights.bin")

        counts = run.resume(export=export, restore=restore, extra=Counts(), name="learner")
        for update in run.steps("updates", to=config.updates, save_every=25):
            counts.games += learner.step()
            run.save(name="learner")
```

Each `name` has its own save. Omit it from both calls for the default save.
On a fresh run, Etude skips `restore`. On resume, it checks the seed and
listed files, loads registered objects, fills in `extra`, then calls
`restore(folder)`. Either way, callers supplying `extra` get the same
instance back. A failed restore can change live objects while leaving the
previous registration active.

`export(folder)` receives an empty directory. Write regular files there or
in subdirectories. Etude rejects hidden paths, symlinks and names ending in
`.open` or `.partial`. Reserve the root `state.json`, each object name and
its `<name>.pt` file for Etude. The keywords `export`, `restore`, `extra`
and `name` are reserved.

Without `extra`, `run.resume` returns the committed folder as a `Path`, or
`None` on a fresh run. For manual loading, read your files from that folder
and call `run.save(export=fn)` in the loop. Between saves Etude remembers
`fn` for the next save or planned stop. If the call writes a save, `fn`
replaces the previous exporter only after the save commits.
See the [persistence reference](dev/training.md).

A save is a whole snapshot, selected by a pointer written last. A crash while
saving leaves the previous complete save. A second attempt reloads that save;
rows past its continuation coordinate are superseded. Scientific coordinates
remain steps, transitions or optimizer updates, not rental time.

Ctrl-C once requests a saved stop at the next safe boundary; a second interrupt
is immediate. At the start of each step, a pending stop saves each namespace
whose declared clocks have moved since its last save. A newly declared clock
starts at zero, so entering a new phase alone does not trigger a save.
Respect `run.should_stop` in loops that do not use `run.steps`. A stopped attempt
exits with code 75 and can continue elsewhere. Never launch a new process that
deletes saves: delivery owns acknowledgment and retention.

## Checkpoints

```python
run.checkpoint(policy=model)
run.checkpoint(policy=policy, belief=belief)
saved = run.checkpoint(path_to_your_file)
if saved is not None:
    run.tag(saved, "candidate")
```

State is for the run itself; a checkpoint is an immutable model for evaluation
or another run. Named objects use the framework's own files in a folder with
`checkpoint.json`. One call creates one checkpoint even with several objects.
An external file is copied; a file inside `run.out` is recorded in place and
must not be changed after publication. For a custom directory export, pass a
callable that writes into the provided empty folder.
The returned `CheckpointRecord` can go directly into `arena.score` or a
tournament seat. In non-strict mode, a recording failure warns and returns `None`.

A checkpoint records every clock's current coordinate. Roles distinguish
policies from one training run: `run.checkpoint(role="drafter", policy=drafter)`.
`CheckpointRecord.attempt_number` identifies the allocation that saved it,
when Etude assigned an allocation.
`CheckpointRecord.ref` names the saved player independent of its byte location;
`PolicyKey(experiment=..., job=..., seed=..., role=...)` selects its lineage.

## Starting from another run

A declaration can use `TrainingJob(start=checkpoint, ...)` or
`parents={"teacher": checkpoint}` (and locally, `experiment.train(..., start=..., parents=...)`
or `experiment.track(..., start=..., parents=...)`); each entry stages the
verified checkpoint under its role name and records lineage on the run. Read
staged checkpoints with `run.input("start")` or `run.input("teacher")`.
Declare other files through `Input` on the job, including their SHA256 and byte
length; an `Input.run` names the producer for relay, while `uri` locates bytes.
Do not hardcode another machine's local path.

For a new continuation from an existing launched run:

```sh
uv run etude continue --run experiment/base@0 --until updates=4000
```

A continuation copies the parent's retained out state (or a selected checkpoint)
and keeps absolute training coordinates. It is a new run with parent lineage.
Use `--ordinal` when deliberately starting from an earlier checkpoint. Resuming
an interrupted run continues its identity instead. See [limits](limits.md) for
lost unsaved work and [tracking](tracking.md) for rows, tables and reports.
