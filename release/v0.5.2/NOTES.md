# v0.5.2

<!-- loopflow:release-notes=narrative;gate=safe -->

Run an experiment from training through evaluation and reporting with `etude run FILE.py`, locally or on a rented GPU. Repeat the command to pick up where it stopped, or use the Python API when a script needs to pass a checkpoint from one training stage to the next and score it against a baseline. Reports retain tournaments that share matches, and the launcher follows rented work through deletion while refreshing provider bills on a separate schedule. [#160](https://github.com/loopflowstudio/etude/pull/160), [#159](https://github.com/loopflowstudio/etude/pull/159), [#163](https://github.com/loopflowstudio/etude/pull/163), [#164](https://github.com/loopflowstudio/etude/pull/164)

## Run an experiment from training to report

Try `uv run etude run examples/prototype.py`. Etude trains the declared stages, evaluates saved checkpoints and writes the report. The local path needs only a records directory. [#160](https://github.com/loopflowstudio/etude/pull/160)

- Add `--gpu NAME` to rent the cheapest available offer among providers with credentials in the environment. Set an experiment ceiling with `etude limit set` before renting. Quotes need no ceiling. Choose the delivery bucket with `--source` or `ETUDE_STORAGE`, or let Etude use the only configured bucket. Use `--rent` or `--pool` to select an existing target. [#160](https://github.com/loopflowstudio/etude/pull/160)
- An attached run follows its rentals through confirmed deletion. On a launched target, Ctrl-C cancels the runs submitted by that invocation and waits for cleanup. Both `--detach` and `--timeout` leave active work running and print the command to reattach. [#160](https://github.com/loopflowstudio/etude/pull/160)
- Use `--resume` to retry failed or interrupted training. With `--resume`, narrow the retry with `--job` and `--seed`, or extend one run to an absolute training step with `--until`. [#160](https://github.com/loopflowstudio/etude/pull/160)

## Compare checkpoints and carry results forward

A local Python script can use the author API exposed by `import etude` to train a stage, pass its saved checkpoint to the next stage and score it against a baseline. Rerunning the script resumes stopped stages and reuses completed stages and matches. [#159](https://github.com/loopflowstudio/etude/pull/159)

- `Experiment.train()` returns the stage summary. `Arena.score()` returns the checkpoint’s score, interval and counts of matches played and reused. New matches are stored locally in a standalone eval run and appear in reports under “outside a tournament.” [#159](https://github.com/loopflowstudio/etude/pull/159)
- Declare a checkpoint benchmark with `EvalJob` using `state.checkpoints`, `vs=` and `games=`. Expanding the declaration preserves its match history. Archived reports now retain fully overlapping tournaments and their shared results, including failed matches. [#159](https://github.com/loopflowstudio/etude/pull/159), [#163](https://github.com/loopflowstudio/etude/pull/163)
- Seated report points pool matches across opponents in the newest environment with results. They use the same score and 95% interval as `compare` over those matches, with at least two matches required for an interval. Reports pick up declared seatings and tags before matches are scheduled. [#163](https://github.com/loopflowstudio/etude/pull/163)

## Settle deleted rentals and reduce provider polling

RunPod billing uses the pod ID and timestamps retained in SQLite and counts consecutive hours from the first charged hour, including when an image pull delays that first charge. For a deleted rental with uncovered time, the first billing sweep at least six hours after both the recorded session end and the end of the last published billing hour settles the rental at the sum of the published rows. Etude stops polling that rental at settlement, so later rows are excluded. [#164](https://github.com/loopflowstudio/etude/pull/164)

- `etude wait` and `etude server run` refresh bills at most hourly per scheduler process. `status`, `cancel` and the attached `etude run` observation loop use retained bills. Missing provider access leaves estimates in place, and unexpected billing errors appear in diagnostics. [#164](https://github.com/loopflowstudio/etude/pull/164)
- Queued work reuses offers for 60 seconds. Explicit offer requests fetch fresh offers. A background HTTP 429 records a diagnostic and pauses offer and billing polls for that provider account. The pause starts at one minute, doubles on further refusals up to 30 minutes and resets after a successful background poll. [#164](https://github.com/loopflowstudio/etude/pull/164)

## Operational notes

- Use `etude run` to follow a declared experiment. The `--watch` flags on `etude launch` and `etude queue` have been removed. [#160](https://github.com/loopflowstudio/etude/pull/160)
- `run.checkpoint()` returns a `CheckpointRecord` on success. Replace `ref.uri` with `ref.artifact.uri`. Give a `Code(fn=...)` baseline a new name when its behavior changes, since the old name can reuse previously played matches. Script-driven scoring stores its results locally. Arena results created inside rented training are lost when the rental ends. [#159](https://github.com/loopflowstudio/etude/pull/159)

## Small changes

- A saved stop during `etude eval` exits with code 75 and retains delivered matches for the next run. [#159](https://github.com/loopflowstudio/etude/pull/159)
- Run, machine and limit output show sub-cent costs. The prototype’s per-job ceiling is now $0.50 to cover setup on a rented L4. [#160](https://github.com/loopflowstudio/etude/pull/160)