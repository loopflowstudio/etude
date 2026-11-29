# Evaluation

This guide is for authors defining players, matches and the game that produces
results; [the first experiment](getting-started.md) supplies a runnable file.

```python
from etude.eval.match import environment
from etude.eval.records import Benchmark, CheckpointSlot, Code, Seating

PANEL = Benchmark(
    name="prediction",
    environment=environment("coin-prediction"),
    seatings=(
        Seating(
            name="fair baseline",
            players=(CheckpointSlot(), Code(name="fair")),
            config={"heads": 0.7},
            base_seed=42,
            games=100,
        ),
    ),
)
```

A **match** is the unit: players in, tables out, counted once by its key.
`Benchmark` generates matches by filling `CheckpointSlot()` with each supplied
checkpoint. `RoundRobin` generates matches for every unordered pair of entrants.
Neither designates a player as the subject: both sides contribute results, and
your report chooses whose score to show.

An `EvalJob(tournament=PANEL, play=play, agents=Agents(load=load, build=build),
checkpoints=saved)` declares the match generator and how to play
(`play=` for `async def play(match, agents)`, or `play_many=` for a vectorized
engine). For a round robin, pass `enter=(a, b, c)` instead of checkpoints.
Local `etude eval` can run with `max_hours` omitted. Set a positive, finite
`max_hours` for `etude check`, `etude launch`, `etude queue` and `etude smoke`.
Compatible jobs share compute automatically. The launcher prints one run address
for the group. Its directory holds the launch declaration, writer and outcome,
with the tournaments’ result directories beneath it. A retry can reuse their
sealed matches on a fresh machine. Queries and reports keep the original
tournament and match identifiers.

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

from etude.eval.agents import Forward
from etude.eval.records import Match
from etude.eval.result import Tables


async def play(match: Match, agents: Sequence[Forward]) -> Tables:
    config_random = Random(f"{match.seed}:config")
    engine_random = Random(f"{match.seed}:engine")
    player_random = [Random(f"{match.seed}:player:{i}") for i in range(len(agents))]
    # Resolve random decks from config_random, then await agents[seat]([obs])
    # using engine_random and each player's independent stream.
    return await run_game(match.config, agents, config_random, engine_random, player_random)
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
from etude.eval.records import checkpoint_player, compose
from etude.records import Record
from etude.eval.records import Seat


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

## Agents

```python
# models.py: may import Torch and choose the model's device
from etude.checkpoints import CheckpointRef
from etude.eval.agents import ModelForward


def load(checkpoint: CheckpointRef) -> ModelForward:
    model = load_weights(checkpoint.path)

    def forward(inputs: list[object]) -> list[object]:
        return model.predict(inputs)

    return forward
```

```python
# game.py: keep model libraries out of this module
from collections.abc import Sequence
from random import Random

from etude.eval.agents import Forward
from etude.eval.records import Match
from etude.eval.result import Tables


async def play(match: Match, agents: Sequence[Forward]) -> Tables:
    rng = Random(match.seed)
    [logits] = await agents[0]([initial_observation(match.config)])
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
- `build(player, leaves)` returns what the game uses. `leaves` maps each
  checkpoint key to its awaitable `Forward`. Within a game process, every match
  seating a checkpoint shares that checkpoint's `Forward` object. Sampling and
  action choice belong in game code, seeded from `match.seed`.
- A bare checkpoint with no build hook receives its `Forward` directly. Code and
  API players use `build` too. A `play` tournament with no checkpoint leaves
  runs one match at a time per game process and bypasses the shared agent.
  A group with no checkpoint leaves skips GPU detection. Your build hook
  owns API credentials and clients.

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
| Matching accelerator and multiple checkpoint game processes | One shared agent process serves all checkpoint tournaments. Each game process uses anonymous shared memory for arrays and a private Unix socket for control. | `batches.json` |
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

```text
etude: agents: direct inference for vector (cpu-only loader); 2 game processes, slots requested by play_many (initial target_matches=4); ...
etude: agents: shared inference for vector_shared (metal); 2 game processes, slots requested by play_many (initial target_matches=4); ...
etude: agents: stopped; 1 checkpoints loaded, 19 rows in 8 batches, 0 segments still mapped
eval vector: 8 new, 0 running, 0 failed, 8 played
eval vector_shared: 8 new, 0 running, 0 failed, 8 played
```

These lines came from a fresh run on an Apple M4 Max with native arm64
Python. Each job retained eight match blocks and two game process reports.
The command above writes the game and batch reports under
`/tmp/vectorized/vectorized/artifacts/agents/`.

| Tournament | Batch reports | `shared_bytes` | `wire_bytes` | `fallback_calls` |
| --- | --- | ---: | ---: | ---: |
| `vector` | Two `batches-{pid}.json` | 0 | 0 | 0 |
| `vector_shared` | One `batches.json` | 240 | 2,813 | 0 |

Each `game-{pid}.json` records that process's placement and byte counts.
The example's loader computes with NumPy on the CPU. The default-device
job exercises shared transport when a declared accelerator is detected and
the host has room for multiple checkpoint game processes. Both jobs use
direct inference on a CPU-only host. The jobs use distinct base seeds so
both panels play. Use a fresh runs directory to replay them.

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

from etude.eval.agents import ForwardError
from etude.eval.game import MatchStream
from etude.eval.records import Match
from etude.eval.result import Tables
from etude.jobs import Agents, EvalJob


async def play_many(
    matches: MatchStream[Rules],
) -> AsyncIterator[tuple[Match[Rules], Tables | Exception]]:
    pool = RolloutPool(slots=min(256, matches.target_matches))
    while True:
        if pool.free:
            for match, agents in await matches.take(pool.free):
                pool.load(match, agents)
        if not pool.active:
            return
        for forward, batch, rows, slots in pool.ready_batches():
            try:
                [outputs] = await forward([batch], rows=rows)
            except ForwardError as error:
                for match in pool.drop(slots):
                    yield match, error
                continue
            for match, tables in pool.step(slots, outputs):
                yield match, tables


job = EvalJob(
    tournament=PANEL,
    play_many=play_many,
    agents=Agents(load=load, max_batch=256),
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
- `await forward(inputs, rows=...)` defaults `rows` to `len(inputs)`. Pass
  `rows=` for a pre-collated batch so batching never merges calls past
  `max_batch` rows and reports real row counts. An oversized pre-collated call
  runs alone. Engines that need a hard limit should collate fewer rows per
  call. Because every match in the process shares one `Forward`
  object per checkpoint, engines can group ready rows by forward identity.
  A merged call can pass several pre-collated inputs to `ModelForward`, which
  returns one output per input in the same order. Grouped `play` and
  `play_many` tournaments use the same loader and must pass compatible inputs.
- Yield `(match, tables)` or `(match, Result(...))` with the match from `take`
  or a copy whose key identifies exactly one held match. Yield as each slot
  finishes so it can backfill without waiting for stragglers.
- Yield `(match, error)` for an ordinary game error and keep stepping the other
  slots. Uncaught generator errors, yielding an unknown or duplicate match,
  and returning with held or pending matches fail the stream and its held
  matches.

## How a forward travels

In `play_many`, calling `forward(...)` submits immediately without waiting for
an event-loop barrier, so a vectorized engine can split its pool in two and
overlap stepping one half with the other half's forward:

```python
import numpy as np

from etude.eval.agents import Forward


async def advance_halves(
    forward: Forward,
    half_a: np.ndarray,
    half_b: np.ndarray,
    rows: int,
) -> tuple[object, object]:
    # half_a stays read-only until its reply arrives.
    pending_a = forward([half_a], rows=rows)
    step_half(half_b)  # overlaps inference on the local thread or shared agent
    [out_a] = await pending_a  # half_a is writable again; out_a holds NumPy leaves
    pending_b = forward([half_b], rows=rows)
    step_half(half_a)
    [out_b] = await pending_b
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
- **Shared-memory arrays on shared inference.** Each game process allocates an
  anonymous shared-memory arena (`memfd_create` on Linux, unlinked POSIX shared
  memory on macOS) and sends control messages over its private Unix socket.
  Each call copies its input arrays into the arena. Plain numeric NumPy arrays,
  including strided arrays, can use typed descriptors. Containers use pickle
  protocol 5 with eligible array buffers in the arena. The agent borrows
  read-only views until the forward returns and writes replies into per-call
  reservations. The game copies those replies into owned writable arrays.
  The arena reuses free spans and keeps its segments until the connection
  closes. Allocation errors such as `ENOSPC` send the payload over the socket.
  Replies also travel over the socket while the game learns their size, or
  when they exceed a learned reservation.
- **Read-only in flight.** In both `play` and `play_many`, Etude locks a writable
  NumPy input on the call and restores it after its last reply. If its base
  array is still in flight, the view stays locked until the base unlocks.
  Arrays that start read-only keep that flag. A writable array whose flag
  NumPy cannot restore is copied at submission.
  Cancelling the await leaves the array locked until the forward finishes.
  The model receives a read-only view, so an in-place mutation such as
  `x /= 255` inside `load`'s forward raises `ValueError`
  (delivered to the game as `ForwardError`) without modifying the game's array.
  A loader calling `torch.from_numpy(x)` on CPU sees PyTorch's one-time
  read-only warning; copying to a device or calling `torch.tensor(x)` avoids
  it. Model outputs are copied into owned writable arrays before crossing back
  to the game loop, so outputs never alias an in-flight input array or a reused
  buffer inside `load`.

Each game process writes `artifacts/agents/game-{pid}.json` with its
`inference` mode (`"direct"` or `"shared"`) and its `bus` counts.
`shared_bytes` measures arena payloads and `wire_bytes` measures socket
traffic, both across requests and replies. `fallback_calls` counts allocation
refusals and learned reservation overflows. `arrays_copied` measures game-side
input layout or conversion copies. The shared agent prints
an `etude: agents: stopped` summary to stderr on shutdown.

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
environment. If a game process exits unexpectedly during play, only the matches
it held are recorded as retryable failures (`retry=True`): sibling game
processes keep playing, and the shared agent keeps its loaded checkpoints up.
Etude stops granting matches to a tournament if a process exits before its
first match grant, or if a replacement exits before the tournament accepts
another outcome. The remaining pending matches are then marked retryable.
An exit between matches after progress leaves pending matches available to
other game processes or a replacement. Etude preserves buffered outcomes and
stored results. A teardown crash with no lost work preserves the tournament's
status.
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

A wait expiry, a lost agent connection or agent process exit, an inference
deadline, or a `RetryRequested` from `load` or the model forward interrupts the
group and leaves unfinished matches eligible for retry, even if game code
catches the inference retry. A `RetryRequested` that escapes game code also
interrupts the group.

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
`run.play(play, agents=Agents(...))` or `run.play_many(play_many,
agents=Agents(...))` under `if __name__ == "__main__":`. Games run in fresh
spawned processes; `play`, `play_many`, `load`, `build` and wrapper records must
be importable module-level definitions.
