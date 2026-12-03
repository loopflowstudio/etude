# Evaluation

This guide is for authors defining players, matches and the game that produces
results; [the first experiment](getting-started.md) supplies a runnable file.

```python
import etude


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair"),
        games=100,
        base_seed=42,
        max_hours=0.5,
    )
```

A **match** is the unit: players in, tables out, counted once by its key.
The short `EvalJob` form above takes `vs=` (one opponent or a sequence of
opponents) and `games=`. `config=` defaults to the default instance of `play`'s
`Match[Rules]` annotation, `base_seed=` to `0` and `name=` to the experiment's
name. Its game environment is `etude.environment(play)`. To include
game files in the environment's identity, use an explicit `Benchmark` with
`environment=etude.environment("coin-prediction", files=[...])`. The short form builds one
`(CheckpointSlot(), opponent)` seating per opponent. `vs=etude.CheckpointSlot()`
seats the same checkpoint on both sides and names the seating `self`.
`state.checkpoints` lists every training run's checkpoints in run
order. Give each short job a distinct `name=` when one declaration returns
several tournaments. One job can take the experiment's name by default.

Use an explicit `Benchmark`, `RoundRobin` or `Suite` with `tournament=` when you
need a custom game environment, seat orders, seating names or tags, a round
robin, or a versioned single-policy suite. Omitting `vs=` on `EvalJob` builds a
single-policy `Suite`; see [Single-policy suites](#single-policy-suites).
This example expands a short benchmark named `prediction` with `games=100`,
`base_seed=42` and the `fair` baseline as its opponent. Its `play` takes `Match[Rules]`.

```python
import etude

PANEL = etude.Benchmark(
    name="prediction",
    environment=etude.environment(play),
    seatings=(
        etude.Seating(
            name="fair",
            players=(etude.CheckpointSlot(), etude.Code(name="fair")),
            config=Rules(),
            base_seed=42,
            games=100,
        ),
    ),
)
```

To reuse results from the short form, keep the tournament name, environment,
seating name, players and base seed. Set `config=Rules()` when the short job used
the defaults from `Match[Rules]`. An explicit `Seating` defaults to an empty
mapping. If the short job supplied a config, pass that config to the seating.

`Benchmark` generates matches by filling `CheckpointSlot()` with each supplied
checkpoint. `RoundRobin` generates matches for every unordered pair of entrants
(pass `enter=(a, b, c)` instead of `checkpoints=`). `Suite` generates one 1-seat
match per checkpoint and per player in `enter=`. Neither `Benchmark` nor
`RoundRobin` designates a player as the subject: both sides contribute results,
and your report chooses whose score to show. With `tournament=`, set the game
environment and seating options on the tournament. On every job, `environment=`
sets process variables.

An `EvalJob` declares the match generator and how to play: pass `play=` for a
one-match function `def play(match) -> Tables`, or `play_batch=` for a
vectorized engine `def play_batch(matches, emit) -> None`. Both are plain
synchronous functions and mutually exclusive. Optional `workers=N` overrides the
worker pool size. Local `etude eval` can run with `max_hours` omitted. Set a
positive, finite `max_hours` for `etude check`, `etude launch`, `etude queue`
and `etude smoke`. Compatible jobs share compute automatically; see
[Grouping and shared matches](#grouping-and-shared-matches).

Ctrl-C during local `etude eval` saves completed matches and exits with code 75.
Re-run the same command to play the remaining matches.

## Single-policy suites

Use `etude.Suite` for deterministic position, puzzle or probe suites where each
policy is scored alone rather than against an opponent:

```python
import etude

TACTICS = etude.Suite(
    name="tactics-v3",
    environment=etude.environment("tactics", config={"suite": "v3"}),
)


def score_tactics(match: etude.Match) -> etude.Tables:
    (player,) = match.players
    rows = []
    for item in load_suite("v3"):
        outcome = evaluate_item(player, item, seed=match.seed)
        rows.append(
            {
                "item": item.name,
                "category": item.category,
                "solved": outcome.solved,  # None when unscored
                "trials": outcome.trials,
                "reason": outcome.reason,
            }
        )
    return {"tactics": rows}


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        tournament=TACTICS,
        play=score_tactics,
        checkpoints=state.checkpoints,
        enter=(etude.Code(name="random"), etude.Code(name="heuristic")),
        max_hours=0.5,
    )
```

For a quick unversioned suite without declaring `Suite(...)` separately, omit
`vs=` and `tournament=`:

```python
import etude


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=score_tactics,
        checkpoints=state.checkpoints,
        enter=(etude.Code(name="random"), etude.Code(name="heuristic")),
        max_hours=0.5,
    )
```

```text
$ uv run etude check tactics.py --source ./runs
tactics.py: ok, from local runs in ./runs
eval
  tactics-v3  suite  2 checkpoints, 2 entrants  4 matches  4 games  max_hours 0.5  no max_usd: owned pools only
$ uv run etude eval tactics.py --source ./runs
eval tactics-v3: 4 new, 0 running, 0 failed, 4 played
$ uv run etude eval tactics.py --source ./runs
eval tactics-v3: nothing to play
```

- **One match per policy.** Every checkpoint in `checkpoints=` fills
  `Suite.seat` (default `etude.CheckpointSlot()`, or a frozen author wrapper
  around `CheckpointSlot()` with no relative seats) and every player in `enter=`
  plays directly as given. Each gets one 1-seat match (`index=0`,
  `len(match.players) == 1`) keyed by `(player.key, config, base_seed, 0)` in
  the suite's environment. `play_batch` works the same way.
- **Version in the environment and tournament name.** Put the suite's version or
  content identity in `Suite.environment` via `config=` or `files=` so different
  suite versions never pool or reuse each other's matches. Put the version in
  `Suite.name` as well: changing an environment under an existing tournament
  name raises `tournament_conflict`, so bumping a suite version uses a new
  tournament name (such as `"tactics-v4"`).
- **Short form.** Omitting `vs=` and `tournament=` builds a `Suite` named for
  the experiment (`name=` overrides) using `etude.environment(play)`,
  `config=` from `Match[Rules]` (or `{}`), and `base_seed=0`. Passing `games=`
  without `vs=` is refused because a suite always plays one match per policy.
  To reuse short-form results when expanding to an explicit `Suite`, keep the
  same `name`, `environment=etude.environment(play)`, `config` and `base_seed`.
- **Rows and unscored items.** Return one row per item in an author-named table;
  on a 1-seat match, omitting both `seat` and `group` defaults `seat` to `0`.
  Set the score value column (`solved` above) to `None` for an unscored item so
  it is excluded from rates rather than counted as a miss, and put any
  explanation in a detail column (`reason`).
- **Coexistence and reuse.** `Suite` jobs and paired `Benchmark` jobs coexist in
  one `eval_jobs(state)`, share worker pools and rented machines automatically
  when compatible, and write their tables side by side in `statsdb`. Re-running
  `etude eval` skips delivered policies; adding new checkpoints or `enter=`
  players plays only the new matches. Pair a suite with `Scorecard` and `Curve`
  in `report()`; see [Single-policy suites and scorecards](tracking.md#single-policy-suites-and-scorecards).

## Grouping and shared matches

```python
from decimal import Decimal

import etude


def eval_jobs(state: etude.ExperimentState) -> tuple[etude.EvalJob, ...]:
    return tuple(
        etude.EvalJob(
            tournament=tournament,
            play=play,
            checkpoints=state.checkpoints,
            max_hours=0.5,
            max_usd=Decimal("9.00"),
        )
        for tournament in (EQUAL_TIME, EQUAL_UPDATES, CONTROL)
    )
```

```text
eval equal-time: 12 new, 0 running, 0 failed, queued trial/evals-a1b2c3d4e5f6
eval equal-updates: 0 new, 12 running, 0 failed, recorded
eval control: 8 new, 0 running, 0 failed, queued trial/evals-a1b2c3d4e5f6
```

Compatible `EvalJob`s share one machine automatically. `workers=` is part of
that grouping: jobs that leave `workers=None` share one machine-wide pool, while
a job that sets `workers=N` groups only with jobs setting the same value. The
launcher prints one run address for the group. Its directory holds the launch
declaration, writer and outcome, with the tournaments’ result directories
beneath it. A retry can reuse their sealed matches on a fresh machine. Queries
and reports keep the original tournament and match identifiers. A group's
`max_hours` and `max_usd` are the sums of its jobs' (`max_usd` stays unset if
any job omits it); the scheduler adds the machine's startup reserve on top of
the hours.

Tournaments in the same experiment and environment share matches. A queued or
running worker records its own tournament. When another tournament covers the
whole schedule, the controller can record it after submitting launches or
finishing local play. The controller prints `recorded` for each record it writes.
If a write fails, the command still prints the submitted run addresses.
`--quote` leaves storage untouched.

## Config and seeds

A seating has **one config**, a mapping or Pydantic model describing the game.
`games=N` generates indices `0` through `N-1`. Increasing N preserves existing
match keys and adds indices. `base_seed` defaults to zero.

For index i, `match.seed` is the first 60 bits of SHA256 of the UTF-8 canonical
JSON `[base_seed,i]`, with no spaces. Every seating and seat order with that base
seed gets the same seed at i. Players, config and execution device do not
influence it. The match key includes the seated player keys, groups, config,
base seed and index; the total panel size does not.

```python
from random import Random

from etude.eval.records import Match
from etude.eval.result import Tables


def play(match: Match) -> Tables:
    config_random = Random(f"{match.seed}:config")
    engine_random = Random(f"{match.seed}:engine")
    player_random = [Random(f"{match.seed}:player:{i}") for i in range(len(match.players))]
    # Resolve random decks from config_random, then step match.players
    # using engine_random and each player's independent stream.
    return run_game(match.config, match.players, config_random, engine_random, player_random)
```

Use `Match[Rules]` to receive your Pydantic config as a typed model. Otherwise
`match.config` is JSON data. There is no separate deal convention: random config
choices and engine draws follow the match index. The game owns seat swapping;
reseed its streams when playing the reverse order to reuse the same draws.

Released `conditions` panels and multi-game match records retain their original
keys and key-derived seeds. They stay readable; they do not become indexed
matches. Use a fresh tournament name when switching an existing stored panel to
one config. Released `configs`/`conditions` spellings exist for those records;
new declarations use `config`.

## Players and composition

```python
from etude.eval.records import CheckpointSlot, Seat, checkpoint_player, compose, restore
from etude.records import Record


class Sampled(Record):
    over: Seat
    temperature: float = 1.0


fixed = checkpoint_player(saved.ref)
sampled = compose(Sampled(over=CheckpointSlot(), temperature=0.5))
```

A slot belongs to a generator. `checkpoint_player(ref)` directly seats a fixed
checkpoint; there is no placeholder factory. `Code(name=..., config=...)` names
code or API players. An author's frozen Pydantic record can wrap checkpoints,
code and other records, including multiple model leaves in search or ensembles.
Use `compose(record)` for a portable resolved player, such as a round-robin entrant.
Seatings also accept the author record itself.

Inside `play` or `play_batch`, `match.players` holds portable `CheckpointPlayer`,
`Code`, and `Composition` records in seat order, with every checkpoint leaf's
local `checkpoint.path` already staged and verified on disk. Call
`restore(player)` to reconstruct your frozen Pydantic record (with resolved
`CheckpointPlayer` and `Code` leaves intact); calling `restore` on a bare
`CheckpointPlayer` or `Code` returns it unchanged.

The qualified record type and its fields identify a composition; checkpoint
leaves contribute their keys, not byte locations. Results attach to the whole
composition, never divided among its leaves. Moving checkpoint files does not
change the player or match. Source versions are provenance; change an identifying
field when a code change should describe a different player.

Relative slots `Earlier(clock="updates", by=200)`, `Fraction(clock="updates",
value=0.5)`, `At(clock="updates", value=400)`, `Final()` and `Aligned()` select
checkpoints relative to the generator's current checkpoint. Give `policy=` to
name another experiment/job/seed/role. They need experiment training lines to
resolve, supplied automatically by experiment declarations. Missing checkpoints
show as coverage gaps instead of fabricated scores.

## Playing matches

```python
import os
from collections import OrderedDict
from random import Random

from etude.checkpoints import CheckpointRef
from etude.eval.records import CheckpointPlayer, Code, Match, restore
from etude.eval.result import Tables

# Persistent eval worker: keep loaded models warm in module state.
_MODELS: OrderedDict[str, Model] = OrderedDict()


def _load(checkpoint: CheckpointRef) -> Model:
    model = _MODELS.get(checkpoint.key)
    if model is None:
        device = os.environ.get("ETUDE_EVAL_DEVICE", "cpu")
        model = load_weights(checkpoint.path, device=device)
        _MODELS[checkpoint.key] = model
        if len(_MODELS) > 4:
            _MODELS.popitem(last=False)
    _MODELS.move_to_end(checkpoint.key)
    return model


def play(match: Match[Rules]) -> Tables:
    rng = Random(match.seed)
    scores = []
    for seat, raw in enumerate(match.players):
        player = restore(raw)
        if isinstance(player, Sampled) and isinstance(player.over, CheckpointPlayer):
            model = _load(player.over.checkpoint)
            logits = model.predict(initial_observation(match.config))
            action = sample(logits, player.temperature, rng)
        elif isinstance(player, CheckpointPlayer):
            model = _load(player.checkpoint)
            action = argmax(model.predict(initial_observation(match.config)))
        elif isinstance(player, Code):
            action = baseline_action(player.name, match.config, rng)
        else:
            raise TypeError(f"unknown player {type(player).__name__}")
        scores.append({"seat": seat, "score": score(action)})
    return {"scores": scores}
```

Per-match games use a plain synchronous `def play(match: Match[Rules]) -> Tables`
(or `-> Result | Tables`). An `async def play` is refused when the job is
declared or checked. Both `play` and `play_batch` accept extra keyword-only
parameters with defaults.

- **Checkpoints are local paths.** Every `CheckpointPlayer.checkpoint.path` in
  `match.players` points to verified local bytes. A single-file checkpoint is
  that file; a named-object checkpoint (`run.checkpoint(policy=model)`) is a
  folder containing `checkpoint.json`.
- **Eval workers stay warm.** Etude spawns persistent eval worker processes and
  reuses them across batches and tournaments in the group. Cache loaded models,
  engines, or API clients in module state keyed by `checkpoint.key`. Etude shuts
  workers down with a clean stop message so `atexit` handlers run before any
  signal escalation.
- **You own inference and sampling.** Model imports, device placement, GPU
  memory residency, batching, API credentials and action sampling (seeded from
  `match.seed`) belong in your code. Etude never imports a model library.

## Vectorized engines

For engines that step many games together and batch forward passes in-process,
write `def play_batch(matches, emit) -> None` instead of `play(match)`:

```python
from collections.abc import Sequence

from etude.eval.records import Match
from etude.eval.result import Emit, Tables
from etude.jobs import EvalJob


def play_batch(matches: Sequence[Match[Deal]], emit: Emit[Deal]) -> None:
    # Every match in `matches` shares the same checkpoint set and environment.
    engine = get_engine()  # persistent module state inside the eval worker
    for match, outcome in engine.run(matches):
        emit(match, outcome)  # Tables, Result, or Exception


job = EvalJob(
    tournament=PANEL,
    play_batch=play_batch,
    checkpoints=saved,
    max_hours=1,
)
```

Run the [vectorized example](../examples/vectorized.py):

```text
$ uv run python examples/vectorized.py
etude: eval: 2 workers on metal for PANEL (default), 3 buckets, 96 matches
loaded demo/strength-5
loaded demo/strength-3
etude: PANEL: 1/96 matches played, 0s elapsed
...
etude: PANEL: 96/96 matches played, 0s elapsed
played=96 skipped=0
$ uv run python examples/vectorized.py
played=0 skipped=96
```

- **Homogeneous batches.** Every call to `play_batch` receives a nonempty
  sequence of matches sharing the same function, environment and set of
  checkpoints, with distinct match keys. Load those checkpoints once for the
  batch and run them at full in-process batch size.
- **Stream outcomes via `emit`.** Call `emit(match, tables)` or
  `emit(match, Result(...))` as each match finishes. Etude stages each result
  on disk as it arrives, without waiting for the rest of the batch.
  Pass the `Match` object from `matches` (or a copy with the same key). Passing
  an unknown or already-emitted match raises inside `emit`.
- **Per-match errors.** Call `emit(match, exc)` for an ordinary exception to
  record that match as failed while keeping the rest of the batch running.
  Returning before every match in `matches` has been emitted fails the missing
  matches and recycles the eval worker.

## Workers and routing

Compatible tournaments in a group share persistent eval workers.

**Pool size (`K`).** When no pending match seats a checkpoint, Etude skips
hardware probing and sizes for CPU. Otherwise Etude probes hardware without
importing model libraries (`darwin` + `arm64` → `metal`, `nvidia-smi` respecting
`CUDA_VISIBLE_DEVICES` → `cuda`, else `cpu`). Precedence for `K`:

1. Explicit `workers=N` on `EvalJob` or `EvalRun.play`/`play_batch` (must be
   positive).
2. `ETUDE_EVAL_WORKERS=N` in the environment (when `workers=None`).
3. Hardware default: `2` on `metal`, `max(1, min(4, available_cpus() // 3))` on
   `cuda`, and `available_cpus()` on `cpu` or for code-only groups.

Every `K` is capped by pending matches, with a floor of `1`. The hardware
default is also capped by host memory (80% of host RAM, budgeting 2 GiB plus the
largest bucket's checkpoint bytes per checkpoint worker and 256 MiB per
code-only worker); an explicit `workers=N` or `ETUDE_EVAL_WORKERS=N` is not.
Accelerator memory is left to your loader.

**Mixed groups.** When a group contains both checkpoint and code-only matches,
one CPU pool serves all matches on a CPU-only host and uses the checkpoint
memory budget. When Etude detects an accelerator, the checkpoint lane runs
first, followed by a separately sized code-only CPU lane. A stop request during
the checkpoint lane leaves any remaining code-only matches for the next pass.

**Worker environment.** Before importing author modules, Etude sets:

| Variable | Value |
| --- | --- |
| `ETUDE_EVAL_WORKERS` | Resolved pool size `K` for this lane |
| `ETUDE_EVAL_WORKER_INDEX` | `0` through `K - 1` |
| `ETUDE_EVAL_DEVICE` | `"metal"`, `"cuda"`, or `"cpu"` |
| `ETUDE_EVAL_CPUS` | `max(1, available_cpus() // K)` |
| `ETUDE_EVAL_HOST_MEMORY_MB` | This worker's share of the host memory budget |
| `ETUDE_SCRATCH_DIR`, `TMPDIR` | Per-worker fast scratch directory |
| `OMP_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `MKL_NUM_THREADS`, `NUMEXPR_NUM_THREADS`, `VECLIB_MAXIMUM_THREADS`, `BLIS_NUM_THREADS` | `1` on `metal`/`cuda` (leaving cores for app threads), `max(1, available_cpus() // K)` on `cpu` |

**Tuning concurrency.** Each layer addresses a different bottleneck (`ETUDE_EVAL_CPUS` is the derived core ceiling, not an independent knob):

| Layer | Parallelizes | Raise when | Stop raising when |
| --- | --- | --- | --- |
| Eval workers (`workers=K`) | Separate Python processes, accelerator queues, and concurrent checkpoint buckets (bypasses the GIL) | Accelerator utilization is low and host/device memory fits another copy of the weights | Throughput flattens, memory gets tight, or splitting a single bucket underfills your in-process batch |
| In-process engine threads | Pure-CPU simulation and observation prep inside one worker with no extra model memory | CPU stepping stalls the accelerator, raising `K` would exceed memory or shrink batches, and `ETUDE_EVAL_CPUS` has spare cores | Accelerator forward dominates step time, `1 + engine_threads` reaches `ETUDE_EVAL_CPUS`, or per-thread work becomes too small |
| BLAS threads (`OMP_NUM_THREADS`, etc.) | Multi-threaded CPU matrix math | CPU-only inference where memory caps `K < available_cpus()` | Running on Metal/CUDA (keep at `1` so CPU thread pools do not compete with engine threads or peer workers), or CPU-only at `K == available_cpus()` |
| `ETUDE_EVAL_CPUS` | Derived core budget (`max(1, available_cpus() // K)`) | Use as the ceiling for `1 + engine_threads` (and BLAS threads on CPU) | Shrinks automatically as `K` grows |

**Homogeneous bucket routing.** Pending matches across all tournaments in the
group are grouped into buckets keyed by
`(function, batch_mode, environment, checkpoint_set)`. At the start of a
lane, Etude decides once whether each bucket is owned or shared. A checkpoint
bucket is owned by the first worker that takes it, and no other worker loads
its checkpoints, unless the lane has fewer buckets than workers or the bucket
is far larger than an even share of the lane; such a bucket, and every
code-only bucket, is shared among workers. `play_batch` receives at most 64
matches per call, so an owner calls it several times for a large bucket with
its checkpoints still warm. `play` buckets dispatch one match per assignment.
An idle worker takes the eligible bucket with the fewest cold checkpoints,
avoiding buckets a peer is draining or whose checkpoints a peer holds warm.
Balanced buckets with disjoint checkpoint sets load each checkpoint in one
worker when there are at least `K` buckets. A worker may idle while the last
owned bucket finishes. Overlapping sets can require duplicate loads. Each lane prints one
stderr summary line naming `K`, device, sizing reason (`default`, `workers=`,
`ETUDE_EVAL_WORKERS`, or `memory`), its tournaments, bucket count and match
count. When a checkpoint lane uses CPU, the line includes the reason the
accelerator was unavailable.

## Results and retry

Return `Tables`, a mapping of table names to rows (or `Result(tables=...,
blobs=..., execution=...)` from `etude.eval.result` when keeping blobs or
execution provenance). Use plain identifier names for tables/columns. A row may
name `seat` (zero-based player position), `game` (if your domain has subgames),
or `group` for a team result. On a 1-seat match, omitting both `seat` and
`group` defaults `seat` to `0`. Group `all` contains every seat. Etude adds `run`
and `match`; every successful match must return rows.

```python
return {"scores": [{"seat": 0, "won": True}, {"seat": 1, "won": False}]}
```

A successful match is reused across an experiment's tournaments in the same
environment. Etude stages successful matches and ordinary per-match errors
together on disk. It seals them into blocks after five minutes or 256 MiB of
blobs, at a batch or worker failure, on refusal, and when the run stops or
finishes. Reopening the run in the same directory recovers matches staged
before an abrupt exit. If delivery fails, `etude sync` can upload the local blocks.

- **Per-match errors (`retry=False`).** An ordinary exception raised by
  `play(match)` or passed to `emit(match, exc)` fails only that match; the eval
  worker stays alive and finishes the rest of the batch. Ordinary failed matches
  require `--retry-failed` to replay.
- **Batch errors (`retry=False`).** An uncaught exception escaping
  `play_batch`, or returning with un-emitted matches, fails the un-emitted
  matches in that batch and recycles the eval worker so corrupted state does not
  poison later batches. Already-emitted matches stay stored, and later waves of
  that bucket still run.
- **Refused tables.** A match that returns no rows, an invalid outcome type, or
  a conflicting column type fails its match and stops further dispatches for
  that tournament while other tournaments continue.
- **Startup import errors.** An error importing an author module fails pending
  matches for that function (`eval_startup_failed`) while unrelated functions
  continue.
- **Worker crashes (`retry=True`).** If an eval worker exits unexpectedly (such
  as OOM kill or segfault), every match it already emitted stays stored. Only
  its un-emitted matches are marked `retry=True` (recording worker index, exit
  status and the batch's bucket) and replayed automatically on the next pass,
  while the remaining workers finish the rest of the group, including any
  bucket the crashed worker owned. A worker that exits without being stopped,
  even with status `0`, counts as crashed. When no worker survives, every
  undispatched match is marked `retry=True` too. If the last worker exits after
  emitting its whole batch but before acknowledging completion, the batch's
  tournaments report a retryable run failure. The next pass skips their stored
  results.
- **Explicit retries and stops.** Raising or emitting
  `etude.errors.RetryRequested` interrupts the group, seals completed work and
  marks unfinished matches `retry=True`. `SIGTERM` or the run deadline stops
  dispatch, sends a clean stop message, waits up to 2 seconds within the
  remaining deadline before killing workers, drains buffered outcomes and seals
  blocks before attempting delivery. Unfinished tournaments record retryable
  matches and raise `Terminated` even if delivery fails. Finished and failed
  tournaments keep their outcomes.

[Limits](limits.md) covers process isolation and API side effects.

## Owning the loop with Experiment and Arena

When your script owns `main()`—for a curriculum, a self-play promotion loop or
a notebook—use `etude.Experiment` and `Arena` directly:

```python
import etude


if __name__ == "__main__":
    experiment = etude.Experiment("coin")
    stage1 = experiment.train(train, Config(updates=20), job="stage1")
    assert stage1.final is not None
    stage2 = experiment.train(
        train_from_start,
        Config(updates=40),
        job="stage2",
        start=stage1.final,
    )
    assert stage2.final is not None
    arena = experiment.arena(
        play=play,
        measure=etude.Score(table="scores", value="won"),
        games=64,
    )
    scored = arena.score(stage2.final, vs=etude.Code(name="fair"))
    print(scored.value, scored.interval, scored.played, scored.reused)
    with experiment.db() as db:
        print(
            db.sql("select seat, avg(won::int) from scores group by seat order by seat").fetchall()
        )
```

```text
# first run
0.484375 (0.359375, 0.609375) 64 0
[(0, 0.484375), (1, 0.515625)]

# second run: finished runs and delivered matches are reused without spawning
0.484375 (0.359375, 0.609375) 0 64
[(0, 0.484375), (1, 0.515625)]
```

- **`etude.Experiment(name, *, directory=None)`** binds an experiment to local
  storage (`directory` defaults to `~/.etude/track` / `ETUDE_TRACK_DIR`). It
  runs locally and never launches or queues remote machines; use `etude launch`
  or `etude.launch.client` for remote runs.
- **`experiment.train(fn, config, *, seed=0, job=None, start=None, parents=None, resume=False, until=None)`**
  assigns run address `NAME/JOB@SEED` (`job` defaults to `fn.__name__`) and
  returns an `etude.TrainingRunSummary`. Re-running the script resumes a
  stopped run and reuses a finished run at the same address and config.
  Ctrl-C propagates `etude.Stopped`. A failed run requires `resume=True`,
  as does extending a finished run with a later `until=`. `resume=True`
  also works when a stage starts for the first time. Pass
  `start=checkpoint` for `run.input("start")` or `parents={"teacher": checkpoint}`
  for named parent checkpoints read via `run.input("teacher")`. Keep the same
  parent checkpoints when resuming or reusing a stage. After a stage runs,
  the experiment refreshes its listing so its arenas can reuse matches played
  by the training recipe.
- **`with experiment.track(config=None, *, job, seed=0, start=None, parents=None, resume=False, until=None, clocks=None, strict=False) as run:`**
  opens an `etude.TrainingRun` directly in your own training loop without
  wrapping it in a callback function. It shares the same `NAME/JOB@SEED`
  addressing, parent staging, and Ctrl-C stop/resume rules as
  `experiment.train`, but raises `run_already_finished` instead of silently
  skipping a finished run (pass `resume=True` with a later `until=` to extend).
- **`experiment.state()`** refreshes the local listing and returns the current `ExperimentState`.
  **`experiment.db()`** opens the DuckDB match database reusing the
  experiment's listing. Use `.fetchall()` (or `.fetchone()`); `pandas` is not
  installed by default for `.df()`.
- **`experiment.arena(*, play=... | play_batch=..., workers=None, measure=None, config=..., games=..., base_seed=0, environment=None)`**
  binds the game and an `etude.Environment` (default `etude.environment(play)`)
  to the experiment. `config` defaults to the default instance of `play`'s
  `Match[Rules]` annotation. All arenas in an experiment share its listing
  and add their completed runs to it.
- **`arena.score(player, vs, *, games=None, measure=None, retry_failed=False)`**
  takes a checkpoint, `Code` or composed player in either seat. Give one opponent
  or a sequence with `vs=`. For each pair it requests indices `0..games-1` and
  reuses matches already delivered in the environment, including tournament
  matches. It plays missing matches in a standalone eval run. When all are
  available, it returns with `played=0` and starts no eval workers.

  The returned `MatchScore` counts `matches`, `played` and `reused`. Its
  `value` measures seat 0 and groups containing that seat. Its `interval`
  resamples whole matches. Set `measure=` on the arena or the call. A missing
  table or column error lists the available names. Correct the measure and
  call again to score the same results.

  Ctrl-C raises `etude.Stopped` after in-flight matches finish. Re-run the
  script to continue. Retryable failures replay automatically. Other failures
  report their count and first error and require `retry_failed=True` to replay.
  Standalone results appear under matches outside tournaments in `etude report`.
- **Inside `with etude.track()`:** calling `arena.score` during a training
  run writes an independent eval run with its own identity and progress. Pass
  the checkpoint from `run.checkpoint(path)` directly to `arena.score` after
  checking that it is present. Ctrl-C during scoring stops both runs. Re-running the script
  resumes training and reuses any matches that finished before the stop.
  Inside a launched remote training job for the same experiment, the eval run
  nests beneath the launched run's folder so the worker courier delivers it.
- **Scripts and notebooks:** eval workers run in fresh spawned processes, so
  guard `arena.score` under `if __name__ == "__main__":`. In a notebook or
  interactive session, put `play`, `play_batch` and wrapper records in a `.py`
  module imported by the notebook; Etude refuses cell-defined play functions
  before spawning. `experiment.train` runs in process, so a cell-defined
  `train` works.

## Querying

```python
from etude.eval.query import compare, statsdb
from etude.storage import default_root

db = statsdb("prototype", default_root())
print(db.sql("select seat, avg(won::int) from scores group by seat").fetchall())
print(compare(db, table="scores", value="won"))
```

The database exposes your tables alongside `matches`, `seats`, `players`,
`runs`, `schedule`, `tournaments` and `training_checkpoints`. Player keys name
whole compositions. `compare` and `estimate` resample whole matches for intervals;
rows within one match are correlated. Define `Rollup` for additive summaries
of large raw tables. [Tracking](tracking.md#reports) covers report declarations;
[the developer reference](dev/evaluation.md) owns table schemas and persistence.

For explicit match lists outside declarations, open
`evaluating(environment, experiment=..., matches=matches)` and call
`run.play(play, workers=...)` or `run.play_batch(play_batch, workers=...)`
under `if __name__ == "__main__":`. Each eval worker starts a fresh interpreter
and imports the play function's module. Define `play`, `play_batch` and wrapper
records at module level.
