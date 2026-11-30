# v0.5.1

<!-- loopflow:release-notes=narrative;gate=safe -->

Check an experiment locally before committing to a launch, and set a spending ceiling that holds across launches under the same experiment label. Evaluation now runs synchronous game functions in persistent workers, giving experiment authors control over batching and inference while Etude retains completed matches for resume. If you share a launcher database or maintain an evaluation, follow the upgrade steps below. [#156](https://github.com/loopflowstudio/etude/pull/156), [#155](https://github.com/loopflowstudio/etude/pull/155), [#161](https://github.com/loopflowstudio/etude/pull/161)

## Check what an experiment will run before launching

Run `uv run etude check examples/prototype.py` to see the planned training runs, evaluation matches and declared budget caps. Check runs authored Python declarations and imports locally. Etude makes no provider, bucket, database, Git or SSH calls during the check. [#156](https://github.com/loopflowstudio/etude/pull/156)

- Check starts from empty stored state by default. Pass `--source DIR` to count work remaining after local results, or `--format json` to consume the result from a script. Exit codes distinguish a clean check (0), declaration errors (1) and an invocation that could not check its input (2). [#156](https://github.com/loopflowstudio/etude/pull/156)
- Declaration errors in `check`, `launch`, `queue`, `eval` and `smoke` point to the source and suggest edits where Etude has a fix. Run `etude guide` for a runnable example and the check-to-launch workflow. [#156](https://github.com/loopflowstudio/etude/pull/156), [#161](https://github.com/loopflowstudio/etude/pull/161)

## Keep one spending ceiling across launches

Set a ceiling with `etude limit set EXPERIMENT --max-usd D`. Subsequent launches under that label share the ceiling if they use the same launcher database, including through a selected SSH server. This replaces the experiment-wide `--max-usd` flag on `launch FILE` and `queue FILE`. [#155](https://github.com/loopflowstudio/etude/pull/155)

- The scheduler reserves dollars before source preparation or rental. Unfinished runs with a rental target commit the larger of attributed spend and the job cap. Finished runs contribute their attributed spend, including runs recorded before the ceiling was set. Late bills can revise the total, and a lost paid-create reply holds the reservation until the provider confirms refusal or deletion. [#155](https://github.com/loopflowstudio/etude/pull/155)
- Declaration launches skip runs that would exceed the ceiling. Preview the selection with `etude launch FILE --quote`. Continuations, explicit resumes and labelled Python submissions refuse the whole request if it exceeds the remaining budget. Python submissions join a label with `experiment="LABEL"`. [#155](https://github.com/loopflowstudio/etude/pull/155)
- Use `etude limits` for commitments, in-flight reservations and the last scheduler loop time. The experiment’s Status tab in `etude view` shows its ceiling and commitments. Set the ceiling to zero to freeze new paid commitments, or remove it with `etude limit unset EXPERIMENT`. The total excludes storage, transfers and idle time on manually rented machines. [#155](https://github.com/loopflowstudio/etude/pull/155)

## Run and resume evaluations with your own inference code

Define a synchronous `play(match)` that returns an outcome, or `play_batch(matches, emit)` that emits each outcome with its match. Persistent workers group matches by function, environment and checkpoint set. Your game code owns model loading, caching and inference. [#161](https://github.com/loopflowstudio/etude/pull/161)

- Etude sizes the pool from pending matches, hardware and host memory. Override the count with `workers=N` or `ETUDE_EVAL_WORKERS`. Workers receive their device, scratch directory and thread limits before importing author code. [#161](https://github.com/loopflowstudio/etude/pull/161)
- The parent stores outcomes as they arrive. If a worker crashes, emitted outcomes stay stored, surviving workers continue with unassigned work, and unfinished assignments can retry on the next pass. Stored v0.5.0 results remain readable and count toward resume. [#161](https://github.com/loopflowstudio/etude/pull/161)

## Operational notes

- Upgrade every client sharing a launcher database. Run `etude database status` and `etude database upgrade` on the machine that holds it, including the server for a remote launcher. The upgrade blocks older clients from using that database. [#114](https://github.com/loopflowstudio/etude/pull/114), [#155](https://github.com/loopflowstudio/etude/pull/155)
- Migrate async eval callbacks and `play_many` to the synchronous signatures. The shared agent process, forward transports, `Agents`, `Forward`, `ModelForward`, `ForwardError` and `MatchStream` have been removed. Run `etude check FILE` for migration diagnostics. Use a positive, finite `max_hours` for check, launch, queue and smoke. Direct local training and evaluation can omit it. [#156](https://github.com/loopflowstudio/etude/pull/156), [#161](https://github.com/loopflowstudio/etude/pull/161)

## Small changes

- Direct evals started with `python -m` preserve the qualified module name in workers so relative imports resolve. [#161](https://github.com/loopflowstudio/etude/pull/161)
- Attempt records are delivered when their contents change even if the file timestamp stays the same. This fixes a race that could leave an uploaded RunPod refusal log unlisted. [#155](https://github.com/loopflowstudio/etude/pull/155)