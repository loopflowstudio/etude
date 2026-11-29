# Evaluation

This guide is for authors defining players, matches and the game that produces
results; [the first experiment](getting-started.md) supplies a runnable file.

```python
import etude


def fair(inputs: list[object]) -> list[object]:
    return [0.5 for _ in inputs]


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        agents=etude.Agents(load=load),
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair", fn=fair),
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

Use an explicit `Benchmark` or `RoundRobin` with `tournament=` when you need
a custom game environment, seat orders, seating names or tags, or a round robin.
This example expands a short job named `prediction` with `games=100`,
`base_seed=42` and the `fair` baseline as its opponent. Its `play` takes `Match[Rules]`.

```python
import etude

PANEL = etude.Benchmark(
    name="prediction",
    environment=etude.environment(play),
    seatings=(
        etude.Seating(
            name="fair",
            players=(etude.CheckpointSlot(), etude.Code(name="fair", fn=fair)),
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
(pass `enter=(a, b, c)` instead of `checkpoints=`). Neither designates a player
as the subject: both sides contribute results, and your report chooses whose
score to show. With `tournament=`, set the game environment and seating options
on the tournament. On every job, `environment=` sets process variables.

An `EvalJob` declares the match generator and how to play (`play=` for
`async def play(match, agents)`, or `play_many=` for a vectorized engine).
Local `etude eval` can run with `max_hours` omitted. Set a positive, finite
`max_hours` for `etude check`, `etude launch`, `etude queue` and `etude smoke`.
Compatible jobs share compute automatically. The launcher prints one run address
for the group. Its directory holds the launch declaration, writer and outcome,
with the tournaments’ result directories beneath it. A retry can reuse their
sealed matches on a fresh machine. Queries and reports keep the original
tournament and match identifiers.

Ctrl-C during local `etude eval` saves completed matches and exits with code 75.
Re-run the same command to play the remaining matches.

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
from collections.abc import Sequence
from random import Random

import etude


async def play(match: etude.Match, agents: Sequence[etude.Forward]) -> etude.Tables:
    config_random = Random(f"{match.seed}:config")
    engine_random = Random(f"{match.seed}:engine")
    player_random = [Random(f"{match.seed}:player:{i}") for i in range(len(agents))]
    # Resolve random decks from config_random, then await agents[seat].one(obs)
    # using engine_random and each player's independent stream.
    return await run_game(match.config, agents, config_random, engine_random, player_random)
```

Use `etude.Match[Rules]` to receive your Pydantic config as a typed model. Otherwise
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
import etude


class Sampled(etude.Record):
    over: etude.Seat
    temperature: float = 1.0


fixed = saved  # CheckpointRecord or CheckpointRef coerces directly in any seat
sampled = etude.compose(Sampled(over=etude.CheckpointSlot(), temperature=0.5))
```

A slot belongs to a generator. Anywhere a seat is accepted (`vs=`,
`arena.score`, `Seating.players`), pass a `CheckpointRecord` or `CheckpointRef`
directly; `etude.checkpoint_player(ref)` also builds a `CheckpointPlayer`
explicitly.

`etude.Code(name="fair", fn=fair)` defines an inline code baseline without
writing a `build` hook. `fn` is an importable top-level `def` or `async def`
with `ModelForward`'s contract (a list of inputs in, a list of outputs of the
same length and order out). `fn` is excluded from serialization, identity and
equality, so `Code(name="fair", fn=fair) == Code(name="fair")`. Supply `source=`
or `version=` to record provenance. Matches are
keyed by the baseline's name and config: rename it when `fn` changes what it
answers, or its stored matches are reused. Passing
`Code(config=..., fn=...)`, putting `Code(fn=...)` inside `compose()`, or
binding two different functions to the same `Code` key is refused at
declaration. Use `Code(name=..., config=...)` with `Agents(build=...)` for
parameterized code, API clients or composed wrappers.

An author's frozen Pydantic record can wrap checkpoints, code and other records,
including multiple model leaves in search or ensembles. Use `etude.compose(record)`
for a portable resolved player, such as a round-robin entrant. Seatings also
accept the author record itself.

The qualified record type and its fields identify a composition; checkpoint
leaves contribute their keys, not byte locations. Results attach to the whole
composition, never divided among its leaves. Moving checkpoint files does not
change the player or match. Source versions are provenance; change an identifying
field when a code change should describe a different player.

Relative slots `Earlier(clock="updates", by=200)`, `Fraction(clock="updates",
value=0.5)`, `At(clock="updates", value=400)`, `Final()` and `Aligned()` (from
`etude.eval.records`) select checkpoints relative to the generator's current
checkpoint. Give `policy=` to name another experiment/job/seed/role. They need
experiment training lines to resolve, supplied automatically by experiment
declarations. Missing checkpoints show as coverage gaps instead of fabricated
scores.

## Agents

```python
# models.py: may import Torch and choose the model's device
import etude


def load(checkpoint: etude.CheckpointRef) -> etude.ModelForward:
    model = load_weights(checkpoint.path)

    def forward(inputs: list[object]) -> list[object]:
        return model.predict(inputs)

    return forward
```

```python
# game.py: keep model libraries out of this module
from collections.abc import Sequence
from random import Random

import etude


async def play(match: etude.Match, agents: Sequence[etude.Forward]) -> etude.Tables:
    rng = Random(match.seed)
    logits = await agents[0].one(initial_observation(match.config))
    action = sample(logits, rng)
    return {"scores": [{"seat": 0, "score": score(action)}]}
```

Per-match games use `async def play(match, agents)`. Each seated player gets one
author object in `agents`, in seat order. A synchronous `def play` is refused
when the job is declared.

- `load(checkpoint)` returns a **deterministic** `ModelForward` from a list of
  inputs to a list of outputs, preserving length and order independently of
  batch composition. Load model weights from `checkpoint.path`; a named-object
  checkpoint is a folder with `checkpoint.json`.
- A `Forward` accepts three call forms, each returning an awaitable immediately:
  - `await agent.one(x)` sends one input and returns its single output
    (equivalent to `[y] = await agent([x])`).
  - `await agent.batch(array, rows=None)` sends one pre-collated batch and
    returns its single output. For objects with a non-empty `.shape` (such as
    `numpy.ndarray`), `rows` defaults to `array.shape[0]`; dicts, tuples, lists
    and scalars require an explicit `rows=` (and otherwise raise `ValueError`).
  - `await agent(inputs, rows=...)` sends a list of inputs and returns a list of
    outputs.
- `build(player, leaves)` returns what the game uses. `leaves` maps each
  checkpoint key to its awaitable `Forward`. Within a game process, every match
  seating a checkpoint shares that checkpoint's `Forward` object. Sampling and
  action choice belong in game code, seeded from `match.seed`.
- Bare checkpoints and `Code(name=..., fn=...)` seats receive a `Forward`
  directly without a `build` hook. A `Code(fn=...)` seat runs locally in the
  game process with no agent bus; keep synchronous `fn` cheap or use `async def`
  so it does not block other matches on the event loop. With a checkpoint loader,
  supply `Agents(build=...)` for composed players, configured checkpoints and
  code players without an inline `fn`. A `play` tournament
  with no checkpoint leaves runs one match at a time per game process and
  bypasses the shared agent. A group with no checkpoint leaves skips GPU
  detection. Your build hook owns API credentials and clients.

[`agent_game.py`](../examples/agent_game.py) shows `Sampled(temperature=...)`
as identity and `Sampler.choose` as the action method.
[`agent_models.py`](../examples/agent_models.py) shows a loader. Both are used
by the runnable [`agents.py`](../examples/agents.py) experiment.

Each game process runs its `play` tasks on one `asyncio` event loop. Calls
queued in the same loop turn flush together. Avoid blocking the event loop
between `await`s.

`Agents(load=load, devices=("cuda", "metal"))` can share inference on a visible
NVIDIA GPU or an Apple Silicon Mac running native arm64 Python. These are the
default devices. Use `("cuda",)` for a CUDA-only loader,
`("metal",)` for an Apple GPU loader, or `("cpu",)` for direct inference
without a probe. Etude drops `"cpu"` from mixed declarations.

Grouped `play` and `play_many` tournaments share their process budget and
checkpoint allowance (`Agents.memory_gb`, half of host memory by default).

| Checkpoint workload | Inference and cache | Batch report under `artifacts/agents/` |
| --- | --- | --- |
| Matching accelerator and multiple checkpoint game processes | One shared agent process serves all checkpoint tournaments over a private Unix socket. | `batches.json` |
| One checkpoint game process or no matching accelerator | Each checkpoint game process has a direct inference thread and a share of the cache budget. Its cache survives tournament changes. | `batches-{pid}.json` |
| No loader or no checkpoints | Only game processes run. | None |

Both inference modes merge ready calls by checkpoint up to `max_batch` rows.
They split oversized calls with one input per row and return one ordered reply.

Pending matches, CPUs and available host memory bound the game process count.
An async `play` panel can use multiple game processes even when its pending
matches fit in one inference batch. In both play modes, a checkpoint tournament
gives each process its current match share, capped at `max_batch`.
Shared inference caps the number of checkpoint game processes at `max_batch`
and leaves a core for the agent process when possible. Code-only tournaments
can fill the remaining game process slots. The startup line shows the
inference mode and its reason, process and thread counts, initial matches
per process for `play`, and initial `target_matches` for `play_many`.

Choose tensor placement in `load` and honor Etude's thread environment there.
Keep model imports in the loading module so shared game processes stay light.
`devices`, `max_batch` and `memory_gb` require a checkpoint loader.

## Vectorized engines

Run the [vectorized example](../examples/vectorized.py):

```sh
ETUDE_TRACK_DIR=/tmp/vectorized uv run etude eval examples/vectorized.py
```

Etude can run several copies of `play_many` in separate game processes. Each
generator asks for matches from the same tournament queue. Etude plans one
process per pending code-only match. For checkpoint tournaments it plans one
process per `max_batch` pending matches on CPU or per `min(4, max_batch)` matches
on a matching accelerator, rounded up. For example, with 128 pending matches
and `max_batch=64`, an accelerator tournament starts at most 32 game processes
even on a 64-core host. The host budget can reduce that count. Tournaments can
use compatible processes freed by siblings as their queues finish.
Etude counts active processes awaiting matches toward
pending demand before starting more. A freed dedicated slot goes to the
tournament with unmet demand and the fewest active processes.

Etude sets thread environment variables such as `OMP_NUM_THREADS` and
`OPENBLAS_NUM_THREADS` before importing author modules. Dedicated code-only
processes divide the host CPU count by the planned game process count, rounded
down with a floor of one thread.

For engines that step many games together and collate observations themselves,
write an async generator `play_many(matches)` instead of `play(match, agents)`:

```python
from collections.abc import AsyncIterator

import etude


async def play_many(
    matches: etude.MatchStream[Rules],
) -> AsyncIterator[tuple[etude.Match[Rules], etude.Tables | Exception]]:
    pool = RolloutPool(slots=min(256, matches.target_matches))
    while True:
        if pool.free:
            for match, agents in await matches.take(pool.free):
                pool.load(match, agents)
        if not pool.active:
            return
        for forward, batch, rows, slots in pool.ready_batches():
            try:
                outputs = await forward.batch(batch, rows=rows)
            except etude.ForwardError as error:
                for match in pool.drop(slots):
                    yield match, error
                continue
            for match, tables in pool.step(slots, outputs):
                yield match, tables


job = etude.EvalJob(
    tournament=PANEL,
    play_many=play_many,
    agents=etude.Agents(load=load, max_batch=256),
    checkpoints=saved,
    max_hours=1,
)
```

Etude schedules the matches, caches checkpoints and stores each outcome as
the generator yields it.

- Size the engine's pool using `matches.target_matches` and the number of games
  per match. The hint is this process's estimated first grant, capped at
  `max_batch` for checkpoint tournaments.
- Call `await matches.take(n)` for your `n` free slots. It returns up to `n`
  pending `(match, agents)` pairs after game setup. Empty processes share pending
  matches, including peers still starting. After a short grant, keep stepping
  the matches you hold. Further takes return locally until you yield one of
  those matches. An empty grant for a positive request ends the stream when
  you hold no matches. Once the final grant arrives, all further takes return
  immediately.
- Use `await forward.batch(array)` for a pre-collated array (taking `rows` from
  `array.shape[0]`), `await forward.batch(batch, rows=rows)` for a non-array
  pre-collated container, or `await forward(inputs, rows=...)` when passing
  multiple inputs in one call (`rows` defaults to `len(inputs)`). Reporting
  real row counts keeps batching within `max_batch` rows and accurate in batch
  reports. An oversized pre-collated call runs alone. Engines that need a hard
  limit should collate fewer rows per call. Because every match in the process
  shares one `Forward` object per checkpoint, engines can group ready rows by
  forward identity. A merged call can pass several pre-collated inputs to
  `ModelForward`, which returns one output per input in the same order. Grouped
  `play` and `play_many` tournaments use the same loader and must pass
  compatible inputs.
- Yield `(match, tables)` or `(match, Result(...))` with the match from `take`
  or a copy whose key identifies exactly one held match. Yield as each slot
  finishes so it can backfill without waiting for stragglers.
- Yield `(match, error)` for an ordinary game error and keep stepping the other
  slots. Uncaught generator errors, yielding an unknown or duplicate match,
  and returning with held or pending matches fail the stream and its held
  matches.

## How a forward travels

In `play_many`, calling `forward.batch(...)` or `forward(...)` submits
immediately without waiting for an event-loop barrier, so a vectorized engine
can split its pool in two and overlap stepping one half with the other half's
forward:

```python
import numpy as np

import etude


async def advance_halves(
    forward: etude.Forward,
    half_a: np.ndarray,
    half_b: np.ndarray,
) -> tuple[object, object]:
    # half_a stays read-only until its reply arrives.
    pending_a = forward.batch(half_a)
    step_half(half_b)  # overlaps inference on the local thread or shared agent
    out_a = await pending_a  # half_a is writable again; out_a holds NumPy leaves
    pending_b = forward.batch(half_b)
    step_half(half_a)
    out_b = await pending_b
    return out_a, out_b
```

Calls queued during inference can merge up to `max_batch` rows per checkpoint.
In `play`, Etude locks inputs on the call and batches concurrent matches at
the end of the event-loop turn.

- **NumPy boundary.** Across both direct and shared-process transports, array
  leaves inside tuples, lists, dictionary values and dataclass fields reach
  `load`'s forward as `numpy.ndarray` and return to game code as owned writable
  `numpy.ndarray`. Non-NumPy or lazy outputs (such as MLX, Torch or JAX arrays)
  exporting the buffer protocol or CPU `__dlpack__` are materialized into owned
  `numpy.ndarray` by the direct inference thread or shared agent before leaving
  (with their backing views released there). Non-NumPy input leaves are
  converted before submit. Non-CPU device tensors (CUDA/MPS) in inputs or outputs fail
  with `ForwardError` asking `load` or game code to move them to CPU/NumPy.
  Etude imports no model library.
- **Zero-copy inputs on direct inference.** A top-level C-contiguous non-object
  `numpy.ndarray` passes to the inference thread by pointer with no copy and no
  pickle; nested C-contiguous NumPy leaves inside lists, tuples, dicts and
  dataclass instances also move without copying their payload bytes.
  Non-C-contiguous arrays, non-NumPy array leaves, mutable `bytearray`s and
  plain Python containers are copied. Unpicklable inputs raise `ForwardError`.
- **Read-only in flight.** In both `play` and `play_many`, Etude locks a writable
  NumPy input on the call and restores it after its last reply. If its base
  array is still in flight, the view stays locked until the base unlocks.
  Arrays that start read-only keep that flag. A writable array whose flag
  NumPy cannot restore is copied at submission.
  Cancelling the await does not unlock the array early: it unlocks once the
  inference thread finishes that forward. The model receives a read-only view,
  so an in-place mutation such as `x /= 255` inside `load`'s forward raises
  `ValueError` (delivered to the game as `ForwardError`) without modifying the
  game's array. A loader calling `torch.from_numpy(x)` on CPU sees PyTorch's
  one-time read-only warning; copying to a device or calling `torch.tensor(x)`
  avoids it. Model outputs are copied into owned writable arrays before crossing
  back to the game loop, so outputs never alias an in-flight input array or a
  reused buffer inside `load`.

## Results and retry

Return `Tables`, a mapping of table names to rows (or `Result(tables=...,
blobs=..., execution=...)` from `etude.eval.result` when keeping blobs or
execution provenance). Use plain identifier names for tables/columns. A row may
name `seat` (zero-based player position), `game` (if your domain has subgames),
or `group` for a team result. Group `all` contains every seat. Etude adds `run`
and `match`; every successful match must return rows.

```python
return {"scores": [{"seat": 0, "won": True}, {"seat": 1, "won": False}]}
```

A successful match is reused across an experiment's tournaments in the same
environment. If a game process exits unexpectedly or a wait for results expires,
queued and in-flight matches can retry. A process failure is attributed to
its current tournament. A failure during teardown makes successful tournaments
the process served eligible for retry. Permanent failures keep their original
errors, and stored results are reused.
A stop that interrupts work records `stopped` for the group and the affected
tournaments.
Tournaments that already finished or failed keep their status. An ordinary
`play` error fails one match. A refused table or an invalid outcome type
fails its match and stops grants for the tournament while held matches finish.
Ordinary failed matches require `--retry-failed`. Errors importing or setting
up authored game code fail the tournament while siblings continue. An error
importing the loader fails tournaments that still need it. Etude releases the
checkpoint budget and allocates the available slots to code-only siblings.
Etude reports `eval_startup_failed` for setup errors and `eval_stream_failed`
for stream errors with no match failure to record. Ungranted matches remain
available on resume.

A lost agent connection, an inference deadline, or a `RetryRequested` from
`load` or the model forward interrupts the group and leaves unfinished matches
eligible for retry, even if game code catches the inference retry. A
`RetryRequested` that escapes game code also interrupts the group.

An ordinary forward failure raises `ForwardError` at the awaiting call, with
the checkpoint key on `.checkpoint`. On either transport, a serialization
error in a request or reply raises a non-retryable `ForwardError` at each call
batched into that request. Other requests in the same message or merged forward
continue. Etude records a failed match even when `play` catches `ForwardError`.
In `play_many`, catch it to drop affected slots and yield `(match, error)`
while unrelated matches complete. An ordinary checkpoint load failure fails
unfinished matches seating that checkpoint, including matches that yield
fallback tables. If the load error escapes, it also fails the stream's other
held matches and healthy pending matches can still play.
[Limits](limits.md) covers process, event-loop and API side effects.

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
        agents=etude.Agents(load=load),
        measure=etude.Score(table="scores", value="won"),
        games=64,
    )
    scored = arena.score(stage2.final, vs=etude.Code(name="fair", fn=fair))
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
- **`experiment.train(fn, config, *, seed=0, job=None, start=None, resume=False, until=None)`**
  assigns run address `NAME/JOB@SEED` (`job` defaults to `fn.__name__`) and
  returns an `etude.TrainingRunSummary`. Re-running the script resumes a
  stopped run and reuses a finished run at the same address and config.
  Ctrl-C propagates `etude.Stopped`. A failed run requires `resume=True`,
  as does extending a finished run with a later `until=`. `resume=True`
  also works when a stage starts for the first time. Pass
  `start=checkpoint` to supply `run.input("start")`. Keep the same
  checkpoint when resuming or reusing a warm-started stage. After a stage runs,
  the experiment refreshes its listing so its arenas can reuse matches played
  by the training recipe.
- **`experiment.state()`** refreshes the local listing and returns the current `ExperimentState`.
  **`experiment.db()`** opens the DuckDB match database reusing the
  experiment's listing. Use `.fetchall()` (or `.fetchone()`); `pandas` is not
  installed by default for `.df()`.
- **`experiment.arena(*, play=... | play_many=..., agents=..., measure=None, config=..., games=..., base_seed=0, environment=None)`**
  binds the game and an `etude.Environment` (default `etude.environment(play)`)
  to the experiment. `config` defaults to the default instance of `play`'s
  `Match[Rules]` annotation. Arenas share the experiment's listing and add their
  own results to it. Repeated scores use that listing.
- **`arena.score(player, vs, *, games=None, measure=None, retry_failed=False)`**
  accepts a checkpoint (`run.final`), `Code` or composed player in either seat,
  with `vs` as one opponent or a sequence of opponents. It builds explicit
  matches `(player, opponent)` for indices `0..games-1`, reuses any already
  delivered in that environment (including matches played by `Benchmark` or
  `RoundRobin` tournaments), plays only the missing matches in a standalone
  eval run, and returns `etude.MatchScore(value, interval, matches, played, reused)`
  measuring seat 0 and groups that include it, with a whole-match bootstrap
  interval. Pass `measure=` here or set a default when you create the arena.
  If the score names a missing table or column, the error lists the available
  tables or columns. Fix the measurement and score again to reuse the completed
  matches. Ctrl-C raises `etude.Stopped` after in-flight matches finish.
  Re-run the script to continue scoring.
  When all matches are delivered, the call returns with `played=0` without
  spawning game processes. It replays retryable failures automatically. For
  other failures, it raises with the failure count and first error. Pass
  `retry_failed=True` to replay those too. Changing `vs` across iterations
  schedules the exact pairings requested. Results appear in `etude report`
  under matches outside tournaments.
- **Inside `with etude.track()`:** calling `arena.score` during a local training
  run writes a standalone eval run with its own identity and progress. Pass
  the checkpoint from `run.checkpoint(path)` directly to `arena.score` after
  checking that it is present. Ctrl-C during scoring stops both runs. Re-running the script
  resumes training and reuses any matches that finished before the stop.
  Eval runs created inside a *launched* remote training job are
  not delivered by the worker courier; see [limits](limits.md).
- **Scripts and notebooks:** games run in fresh spawned processes, so guard
  `arena.score` under `if __name__ == "__main__":`. In a notebook or
  interactive session, put `play`, `play_many`, `load`, `build`, `Code(fn=...)`
  and wrapper records in a `.py` module imported by the notebook; Etude refuses
  cell-defined game/loader functions before spawning. `experiment.train` runs
  in process, so a cell-defined `train` works.

## Querying

```python
import etude

with etude.Experiment("prototype").db() as db:
    print(db.sql("select seat, avg(won::int) from scores group by seat").fetchall())
    print(etude.compare(db, table="scores", value="won"))
```

The database exposes your tables alongside `matches`, `seats`, `players`,
`runs`, `schedule`, `tournaments` and `training_checkpoints`. Player keys name
whole compositions. `compare` and `estimate` resample whole matches for intervals;
rows within one match are correlated. Define `Rollup` for additive summaries
of large raw tables. [Tracking](tracking.md#reports) covers report declarations;
[the developer reference](dev/evaluation.md) owns table schemas and persistence.

For low-level control over hand-built match lists, `evaluating(environment,
experiment=..., matches=matches)` from `etude.eval.tournament` exposes
`run.play(...)` and `run.play_many(...)` directly under
`if __name__ == "__main__":`.
