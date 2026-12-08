# Etude guide

Offline reference for experiment authors and coding agents.

## Workflow

Save the example below as `experiment.py` in a uv project with
`etude-sdk` installed.

```sh
uv run etude check experiment.py
uv run etude run experiment.py
uv run etude report experiment.py --open
```

- `etude check` executes the declarations locally and prints planned runs
  and matches. Errors name the source line and include a fix when available.
  Pass `--source ./runs` to count remaining work from local results.
- `etude run` trains and evaluates in one command. With a configured Etude
  Server it pushes live curves and report declarations. With no target flags
  it runs in process on this computer (with no database, keys,
  git or network). Pass `--source DIR` to choose where those records go.
  With `--gpu NAME` it matches configured providers and cached offers on Etude
  Server, picks the cheapest available, streams job output, queues eval as
  checkpoints land and waits for rented machines to be deleted. Add `--quote`
  to check cached prices without submitting or renting, `--spot` for spot
  instances, `--provider KIND` to pin a provider, `--detach` to submit the
  first pass and exit, or `--timeout SECONDS` to bound the wait. Set the
  experiment spending ceiling with `etude limit set` before renting with
  `--gpu`. Follow the printed `etude run --resume` command to recover failed
  or interrupted training and finish the experiment.
- `etude train` and `etude eval` run those local steps individually.
- `etude report` exports one self-contained HTML file. Use the experiment
  file for authored panels or `--experiment NAME` for the default report.
  `--source` reads from a directory or bucket and `--open` opens the export.
- `etude launch` queues missing runs for the provisioner and returns without
  waiting for capacity. Use `--quote` to preview placement and cost without
  submitting, or `etude wait` to wait for submitted runs.
- Base `etude-sdk` runs local experiments, executes jobs as workers on owned or
  rented compute, and acts as a stateless HTTP CLI against Etude Server.
- Start a local server with `uv run --extra server etude server up` and copy the
  printed exports into your client shell. Add `--join` to run jobs on this host
  in pool `local`. Ctrl-C stops the server.
- For separate credentials or a shared deployment, run `etude server upgrade`,
  `etude server run` and `etude server provisioner` directly for live curves,
  consoles, reports, `/machines`, owned-pool dispatch and cloud rentals. With
  Python 3.12 on macOS or Linux x86_64, omit `ETUDE_SERVER_DATABASE_URL` to
  have `etude server upgrade` create local Postgres at `$ETUDE_HOME/postgres`.
  Set `ETUDE_SERVER_DATABASE_URL` for external Postgres. Set
  `ETUDE_SERVER_ENCRYPTION_KEY` on the server (comma-separated `NEW,OLD` plus
  `etude server encryption-key rewrap` for zero-downtime rotation) and run
  `etude server key create --owner OWNER --role admin` there for initial setup
  (the default `--role member` creates a key that can read, quote, launch and
  cancel or resume its own runs; `admin` also configures targets, spending
  limits and machines). Set `ETUDE_SERVER_URL` and that `ETUDE_SERVER_KEY` where you train or
  launch. Remote and pool CLI commands talk to `ETUDE_SERVER_URL` over HTTP;
  cloud provider keys and `R2_API_TOKEN` stay on `etude server provisioner`,
  while `etude server run` takes object-only bucket env keys when serving
  storage-backed targets for presigned direct source uploads. Use
  `etude push experiment FILE` to update a hosted report declaration.
- To run on a machine you own behind NAT (zero SSH), add a pool with
  `etude pool add NAME [--usable-vram-gb G] [--usable-ram-gb G] [--usable-vcpus N] [--storage STORAGE]`,
  create a one-time join
  token on the server with
  `etude server token create --owner OWNER --pool NAME [--machine HOST] [--hours 1]`,
  then exchange it once on the host with
  `ETUDE_SERVER_URL=... etude machine join --token TOKEN [--label TAG]`. That
  writes `$ETUDE_HOME/machine.json` (mode `0600`) with a narrow machine-scoped
  key so later `etude machine join` runs need no token or server environment.
  Rejoin an existing name with a token pinned by `--machine HOST`. The exchange
  revokes that name's prior keys. Run only code you trust on the join account.
  Turn scheduling off or on for a joined host with `etude machine off NAME` and
  `etude machine on NAME`. If the joined name differs from the hostname and you
  also run local jobs there, set `ETUDE_MACHINE` for those runs so they share
  one row on `/machines`.
- Every command is one of three kinds: **read** (one HTTP request to Etude
  Server with no provider or bucket call behind it, saying how fresh its answer
  is), **ask** (records intent on Etude Server and returns ids) or **wait**
  (waits on work, buckets or another machine, accepting an optional time limit).

## Conventions

- **Python 3.12 and uv.** Run commands with `uv run etude ...`. Use
  `import etude` for common author names; import report panels, relative seats,
  storage and launcher helpers from their defining modules (`__all__`).
- **Reports and notebooks.** `report() -> etude.Report` supports a narrative
  article alongside the interactive chart explorer: set `verdict`, `tags`,
  `revisit` (concrete conditions that should make the team revisit this
  experiment later), up to one `lead` figure with a `caption` shown at the top,
  and `body` built from `Markdown`, `Snippet`, `markdown_file(..., slots={...})`,
  and typed panels (`etude.report`). Write for a colleague catching up on what
  you learned—not procedural receipts—covering what the experiment tried to
  learn, main results, how behavior changed beyond the headline numbers, why it
  worked or did not, and recommendations going forward. Query published reports
  and revisit triggers with `etude reports [--query TEXT] [--revisit TEXT] [--json]`,
  open them interactively in Python or Colab with `etude.open_experiment(...)`,
  and publish a Colab-ready `.ipynb` to GitHub with `etude publish notebook FILE --repo OWNER/REPO`.
- **Experiment files.** Define `train(config)` for local training and
  `eval_jobs(state: etude.ExperimentState)` to select matches.
  `training_jobs()` declares runs for the launcher and can take
  `state: etude.ExperimentState`. Use `report() -> etude.Report` to pick panels.
  `etude run FILE --help` shows the file's training options, including authored
  `config`, `seconds` and `json` flags.
- **Script evaluation.** When a script owns its evaluation loop, open
  `with evaluating(tournament, experiment=NAME, checkpoint=ref, resume=True) as run:`
  (from `etude.eval.tournament`) under `if __name__ == "__main__":`, call
  `run.play(play)` or `run.play_batch(play_batch)`, query with
  `etude.statsdb(NAME)`, and export the default report with
  `etude report --experiment NAME`.
- **Addresses and seeds.** Every declared run's address is
  `EXPERIMENT/JOB@SEED` (`EXPERIMENT` defaults to the file stem; `--experiment`
  overrides it). Training `seeds` must be nonempty and distinct; each makes an
  independent run. Eval `games=N` generates match indices `0..N-1` from
  `base_seed`; raising `N` preserves completed matches.
- **Training.** `train(config: Config) -> None` takes a Pydantic config model
  and opens `with etude.track(config=config) as run:`. Call `run.resume(...)`
  and `run.save()` to survive retries and spot preemption, and
  `run.checkpoint(...)` to publish immutable models for evaluation. Set a finite
  `max_hours` for owned pools and `max_usd` for rentals. For a dollar-only rental
  job, omit `max_hours` and let `max_usd` cover boot and execution. Pass
  `resources=etude.Resources(vram_gb=..., ram_gb=..., vcpus=...)` on
  `TrainingJob` or `EvalJob` to pack mixed-size runs onto one machine (omitted
  `resources` defaults to `exclusive=True`; omitted `vcpus` on a non-exclusive
  request derives proportionally from VRAM or RAM share; rental cost splits by
  dominant resource weight). Add a `smoke=` config for `etude smoke`.
- **Evaluation.** Write a plain synchronous `def play(match: etude.Match[Rules]) -> etude.Tables`
  (or `def play_batch(matches: Sequence[etude.Match[Rules]], emit: etude.Emit[Rules]) -> None`
  for vectorized engines), never `async def play`. Use
  `etude.EvalJob(play=..., checkpoints=state.checkpoints, vs=..., games=...)`
  for a short benchmark. For scenarios, load the authored starting positions
  once and include their content identity in the benchmark's environment
  and name. Seat the checkpoint or code baseline first and the scripted
  opponent second. Declare the versioned items with
  `etude.environment(..., scenarios=etude.Scenarios(...))` and return
  rows named by their items. Etude supplies seat 0 and the declared category.
  Use `etude.Benchmark(environment=...)` to set a custom paired environment.
  When expanding a short job, use `etude.environment(play)` and keep
  the tournament name, seating name, players and base seed to reuse completed
  matches. Set `etude.Seating(..., config=Rules())` if a short benchmark took its
  defaults from `Match[Rules]`, or pass the config the short job supplied.
  `vs=etude.CheckpointSlot()` creates a `self` seating. Show scenario outcomes with
  `etude.report.Scorecard(details=...)` and `Curve` in
  `report()` using `Matches(tournament=TACTICS.name)` for both. Ctrl-C during
  `etude eval` exits 75 and keeps completed matches. Eval workers are persistent spawned
  processes, so `play`, `play_batch` and player wrapper records must be
  importable top-level definitions in a `.py` module. Cache loaded models in
  module state keyed by `checkpoint.key`, and call `etude.restore(player)` for
  composed players.
- **Checkpoints and players.** Every checkpoint leaf in `match.players` arrives
  with its local `checkpoint.path` staged and verified. Model loading, device
  selection, batching and sampling (seeded from `match.seed`) belong in your
  code. Checkpoints coerce directly wherever a seat is accepted (`vs=`,
  `Seating.players`). `run.checkpoint(path)` returns the
  checkpoint record for immediate use and returns `None` when recording fails in
  non-strict mode.

## Minimal experiment

```python
from random import Random

from pydantic import BaseModel, Field

import etude


class Config(BaseModel):
    updates: int = Field(default=10, ge=1)
    heads: float = Field(default=0.7, ge=0, le=1)


class Rules(BaseModel, frozen=True):
    heads: float = Field(default=0.7, ge=0, le=1)


class Counts(BaseModel):
    heads: int = 0
    tosses: int = 0


def train(config: Config) -> None:
    with etude.track(config=config) as run:
        counts = run.resume(extra=Counts())
        for update in run.steps("updates", to=config.updates, save_every=1):
            counts.heads += Random(f"{run.seed}:{update}").random() < config.heads
            counts.tosses += 1
            run.log({"heads": counts.heads / counts.tosses})
            run.save()
        path = run.out / f"coin-{counts.tosses}.json"
        path.write_text(counts.model_dump_json())
        run.checkpoint(path)


_PROBABILITIES: dict[str, float] = {}


def _probability(player: etude.CheckpointPlayer | etude.Code) -> float:
    if isinstance(player, etude.Code):
        return 0.5
    key = player.checkpoint.key
    probability = _PROBABILITIES.get(key)
    if probability is None:
        counts = Counts.model_validate_json(player.checkpoint.path.read_text())
        probability = counts.heads / counts.tosses
        _PROBABILITIES[key] = probability
    return probability


def play(match: etude.Match[Rules]) -> etude.Tables:
    target = Random(f"{match.seed}:game").random() < match.config.heads
    scores: list[dict[str, bool | int | float | str | None]] = []
    for seat, player in enumerate(match.players):
        if not isinstance(player, (etude.CheckpointPlayer, etude.Code)):
            raise TypeError(f"unknown player {type(player).__name__}")
        guess = Random(f"{match.seed}:player:{seat}").random() < _probability(player)
        scores.append({"seat": seat, "won": guess == target})
    return {"scores": scores}


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair"),
        games=8,
        base_seed=42,
        max_hours=0.1,
    )
```

## Rent a machine

Import `Decimal` at the top of the file, add the training declaration below,
and set `max_usd=Decimal("0.50")` on the `EvalJob`. Commit before launching.

```python
from decimal import Decimal


def training_jobs() -> etude.TrainingJob[Config]:
    return etude.TrainingJob(
        name="experiment",
        train=train,
        config=Config(),
        smoke=Config(updates=1),
        seeds=(0, 1),
        max_hours=0.1,
        max_usd=Decimal("0.50"),
    )
```

Set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` to point at your Etude Server
(with `etude server run` and `etude server provisioner` running, object-only
bucket env keys on Web for storage-backed targets, and your provider and bucket
credentials configured on the provisioner). Quote first and
set the experiment ceiling before renting.

```sh
uv run etude run experiment.py --gpu L4 --quote
uv run etude limit set --max-usd 5 experiment
uv run etude run experiment.py --gpu L4
```

For a configured on-demand use `etude run experiment.py --rent NAME`; for a
joined owned pool use `etude run experiment.py --pool NAME`.
To drive passes individually, use `etude launch experiment.py --rent NAME`
and `etude wait`. Repeat launch and wait to evaluate new checkpoints.

Either workflow can reuse seed 0 from the compact local `experiment` run
once that run is in the launch source. Seed 1 trains independently.
