# Running on machines

This guide is for authors running experiments locally, on owned machines joined
behind NAT, or on rented GPUs; [training](training.md) and
[evaluation](evaluation.md) own the job functions.

```text
$ export ETUDE_SERVER_URL=https://etude.example.com
$ export ETUDE_SERVER_KEY=etudekey_...:...
$ uv run etude check experiment.py
$ uv run etude limit set experiment --max-usd 2
$ uv run etude run experiment.py --gpu L4
experiment: state from s3://YOUR_BUCKET/etude/demo: 0 training runs, 0 eval runs; $0.00 of $2.00 committed
gpu L4
  runpod  NVIDIA L4  $0.43/hour  rentable now
  ...
  ec2     L4         $0.8226/hour  rentable now
renting from runpod at $0.43/hour; records in s3://YOUR_BUCKET/etude/demo
experiment/base@0  new, running
experiment/base@0 | ... job output as it arrives ...
experiment/base@0  running, steps 1400, ~$0.11, machine runpod-l4-41840a01c3b1
experiment/base@0  finished
eval ladder: 3 new, 0 running, 0 failed, queued experiment/evals-a1b2c3d4e5f6
...
experiment: $0.31 of $2.00 committed, rented machines deleted
report: https://etude.example.com/experiments/experiment/report
```

`etude run` takes an experiment file through training, evaluation and rental
cleanup, staying attached while it does. Validate offline with `etude check` and
`etude smoke` first; `etude launch --smoke` runs the declared tiny `smoke=`
config, eval and an in-memory `report()` check locally before launching. No smoke rents compute, though your own game
code can still call paid APIs. The tiny training run uses the job's
`max_hours` if set and has a one-hour allowance if omitted.

The base `etude-sdk` install runs local experiments, executes jobs as workers,
reads and syncs S3/R2 buckets, and acts as a stateless HTTP CLI against Etude
Server. Remote and pool commands require `ETUDE_SERVER_URL` and
`ETUDE_SERVER_KEY` pointing at an [Etude Server](tracking.md#etude-server)
(`etude-sdk[server]`), with `etude server provisioner` holding cloud provider
and bucket write credentials (including Google Colab). S3 and EC2 use the
[AWS credential sources](tracking.md#storage) Etude reads; R2 uses
`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY`, plus
`R2_API_TOKEN` for granting rented or storage-backed machines temporary access.

## Running an experiment

`etude run FILE [--gpu NAME] [--spot] [--provider KIND] [--source SOURCE]
[--quote] [--rent NAME] [--pool NAME] [--detach]
[--timeout SECONDS] [--experiment NAME] [--retry-failed]
[--job NAME] [--seed N] [--resume] [--until CLOCK=VALUE]` plus the
file's own training flags.

| Target | Where it runs | Needs |
| --- | --- | --- |
| none | this computer, in process: training (skipped for eval-only files) and local eval | no server, database, key, git or network (`etude default` does not apply) |
| `--gpu NAME` | cheapest rentable provider configured on Etude Server | `ETUDE_SERVER_URL` (HTTPS origin reachable from rentals), `ETUDE_SERVER_KEY`, configured provider/storage on server, spending limit |
| `--rent NAME` / `--pool NAME` | a configured on-demand or owned pool on Etude Server | `ETUDE_SERVER_URL` (HTTPS origin reachable from rentals for `--rent`), `ETUDE_SERVER_KEY`, configured target on server |

- **Observe first.** Before probing or renting, `etude run` reads standing runs
  and stored results. If every declared run and eval match is already finished,
  it exits `0` with no provider call. If runs are already
  standing, it re-attaches and follows them without probing or renting.
- **Choose a records directory for local work.** `--source DIR` puts training
  and eval records in that directory. Local `run` rereads
  `training_jobs(state)` after each training pass, so stages that
  depend on earlier results finish in the same invocation. If one seed fails,
  the command finishes the other seeds, later stages their results unlock, and
  eligible evals before exiting `1`.
  A saved stop ends the pass before the next seed. Repeat the command to
  resume the stopped seed and finish the pass. Use the printed
  `etude run --resume` command after a failure or a hard interruption.
  A plain `train(config)` recipe that failed before `track()` starts fresh
  when you retry it without `--until`.
  If a seed may still be active, wait for the previous training process to
  exit before running the command.
- **Stream and advance.** While attached to a launched target, `etude run`
  polls Etude Server's run and console snapshot, printing status
  changes (phase, steps or match tally, dollars, machine) and retained job
  output as `ADDRESS | line`. When an attempt ends before its job starts, it
  prints the tail of the bootstrap log and any retained job output.
  After `--resume`, the stream starts with the new attempts. Use
  `etude logs --run ADDRESS` to read earlier attempts.
  Etude queues eval matches as checkpoints land (every 60 seconds during training
  and whenever a run finishes), sends experiment declarations to
  [Etude Server](tracking.md#etude-server), and waits until every
  machine rented for its runs reads `deleted`.
  After training ends, it waits for deletion before submitting a new eval pass. If the
  server refuses admission, the command prints the reason and exits. Queued work
  waits for busy targets, rental cleanup and capacity retries while
  `etude server provisioner` runs. If every
  remaining run is blocked by funding or target settings, the command prints
  why, gives an `etude cancel RUN` command for each queued run and exits `1`.
  A seed refused by the spending ceiling leaves other runs and eligible eval
  passes active. The command exits `1` if the final pass still refuses work.
- **Stop, detach or bound time.** Ctrl-C cancels only runs *this invocation
  submitted* and waits for their machines to be deleted; runs it found already
  standing keep running, with the re-attach command (including its target flags)
  and `etude cancel --experiment NAME`. Cancelled training has a printed resume
  command. During rental cleanup, a second Ctrl-C
  exits at once and prints `etude wait`. `--detach` (launched targets only)
  returns after the first pass. If active work on another target prevents the
  pass, it returns with no new runs submitted. If only rental cleanup remains,
  it waits for deletion within `--timeout` before starting the pass. Use the printed
  `etude run` command to submit further eval passes and clean up, or
  `etude wait` to finish submitted work and clean up.
  Otherwise, rentals can stay up until their own deadlines.
  `--timeout SECONDS` bounds the whole invocation (observation,
  probing, passes and final wait) without cancelling launched work on expiry.
  An in-process training recipe observes the allowance at Etude's stop points.
- **Exit codes.** `0` everything declared is finished and delivered; `1` a run
  or match failed, or admission was refused; `2` unusable file or options; `75`
  stopped with work left (a local interrupt, a possibly live local run,
  `--timeout`, `--detach`, or Ctrl-C on re-attached work).
- **Resume training.** Run the printed `etude run --resume` command against the
  Etude Server that holds the run record. It retries unfinished training, then
  streams remaining stages through eval and cleanup. Use
  `--job` and `--seed` with `--resume` to select runs for the first pass.
  `--quote` previews the full experiment and cannot be combined with
  recovery options. Use `--until updates=4000` with `--resume` and one
  selected run to set its absolute target, including for a finished run. On
  `--gpu`, Etude checks cached offers on the server when it needs a new rental.
  For failed eval matches use `--retry-failed`.

## Typed jobs

An experiment file returns `training_jobs()` and `eval_jobs(state)`; each pass
returns everything that should exist by now. Launch submits only missing work.
Later passes see new checkpoints and submit their eval matches. Supply a
positive, finite `max_hours` on every job that can use an owned pool and
`max_usd` on every job that can rent. Any rental provider accepts
[dollar-only jobs](#dollar-only-jobs). `check`, `launch`, `smoke` and
launched `run` require at least one of the two limits. Training seeds make
independent runs. Eval seeds are indices in the match generator's panel.

Inside a declaration, `state.run("base@0").state` gives the training run's
state. Its `status` holds the launcher's retained phase, allocation ID
(`attempt`), machine, clocks and cost. Its `allocation_phase` gives a more
specific phase when known, including setup and a confirmed stop while the
launcher still holds the allocation. A placement tick sets `status.blocked` on a
queued run when each of its targets needs a funding or configuration change.
Its `last_write` gives the latest UTC
modification time among its stored files, including copies. Evaluation runs
in `state.eval_runs` carry the same fields. A file-only run has `status=None`.
A queued run with no files has `last_write=None`, as does a listing without
modification times. A training summary's `address` preserves the spelling
used by the launcher or the stored declaration.

`Job` is also available from `etude.spec` for arbitrary shell commands. Its
`inputs`, `environment`, `prepare`, `runtime`, `setup` and `cleanup`
control execution. Typed jobs derive their command from an importable Python
function and validated Pydantic config; do not specify another command. Their
`extras` select project dependency extras for that function's environment.

## Checking an experiment

```text
$ uv run etude check exp.py
exp.py:12: error: seeds must be nonempty and distinct
  fix: seeds=(1, 2, 3)
game.py:6: error: play must be a synchronous function
  fix: def play(match: Match[Rules]) -> Tables:
exp.py: 2 errors
$ echo $?
1
```

Once the reported lines are fixed, `check` prints the runs and matches a first
launch would plan:

```text
$ uv run etude check exp.py
exp.py: ok, as a first launch sees it (no stored runs)
training  3 runs, up to 3 machine-hours, $15.00
  exp/base@1  max_hours 1  max_usd 5.00
  exp/base@2  max_hours 1  max_usd 5.00
  exp/base@3  max_hours 1  max_usd 5.00
eval
  ladder  round robin  3 entrants  3 matches  3 games  max_hours 1  max_usd 5.00
  panel  benchmark  0 checkpoints  0 matches  (none stored yet)  max_hours 1  max_usd 5.00
next: etude run exp.py
GPU quote: etude run exp.py --gpu NAME --quote
```

`etude check FILE [--experiment NAME] [--source DIR] [--format text|json]`
runs offline on this computer—with no provider key, bucket, database, git or
SSH call—and shares the runtime's own validation rules across syntax and
renamed declarations, `training_jobs()`, `eval_jobs(state)`, `train(config)`,
and `report()`. In a file without `training_jobs()`, `check` validates a
`train(config)` recipe's config type and verifies that a fully defaulted
config survives a JSON round trip. Both the short `EvalJob(vs=..., games=...)`
and explicit `tournament=` forms require `max_hours` or `max_usd`, even when no
checkpoints are available yet.
Run `etude check FILE --help` to see the flags defined by `training_jobs()`.
Pass those flags after `FILE`.
A plain file defining only `train(config)` checks as a local recipe
(`etude run FILE`). A file defining only `report()` checks as a report-only
file for `etude report FILE`.

- **Offline state.** By default `check` evaluates declarations as a first
  launch sees them (no stored runs, declared training runs queued). Pass
  `--source DIR` to read an existing local runs directory. Training lists
  runs that are missing from the source. Evaluation counts remaining matches
  for the available checkpoints and entrants, taking delivered results into
  account. If the plan has work, `check` shows how to run it locally and
  quote a rental (`GPU quote: etude run FILE --gpu NAME --quote`).
- **Budgets and warnings.** Jobs without `max_usd` are noted as
  `no max_usd: owned pools only` (owned pools and local runs accept them;
  renting refuses them). Dollar-only jobs are noted as
  `no max_hours: rentals only` and omitted from the machine-hours total.
  Local runs and rental targets (`--gpu` or `--rent`) accept them. Owned pools
  (`--pool`, including `--pool P --rent R`) require `max_hours`.
- **JSON and exit codes.** `--format json` prints one JSON object on stdout
  with `file`, `experiment`, `ok`, `issues`, `training`, `evals`, `source`,
  `kind` and `eval_skipped`. `file` keeps the supplied path. Each issue has
  `severity`, `file`, `line`, `message` and `fix`. Issue paths inside the
  working directory are relative, as in text output. `kind` is `experiment`,
  `local_recipe` or `report_only`. `eval_skipped` indicates that evaluation
  needs training declarations to pass. Dollar caps are decimal strings, and
  omitted `max_hours` or `max_usd` values serialize as `null`.
  Exit status is `0` when there are no errors, `1` when the file has errors,
  and `2` when nothing was checked (unusable file, source or command-line option).
  `launch`, `smoke`, `train` and `eval` also exit `2` for unusable
  experiment files. `launch` and `smoke` exit `2` for unused file flags.
- **Same fixes at runtime.** `launch`, `eval` and `smoke` print the
  same `FILE:LINE` location and `fix:` line when they refuse a declaration.

Run `uv run etude guide` for an offline summary of Etude's conventions, the
`check` → `run --quote` → `run` workflow (and explicit `launch`/`wait`), a
minimal experiment file and the current command list.

## Pools and owned machines

```sh
# 1. Create the pool on Etude Server (add --storage west for durable S3/R2 outputs)
uv run etude pool add mini

# 2. On the server host, mint a one-time join token bound to that pool
join_token="$(uv run --extra server etude server token create --owner alice --machine mac-mini --pool mini)"

# 3. On the owned host (even behind NAT; zero SSH), exchange the token once
ETUDE_SERVER_URL=https://etude.example.com \
  uv run etude machine join --token "$join_token" --label m4

# 4. From your laptop, launch onto the pool
uv run etude launch experiment.py --pool mini
```

A pool groups machines you own. Joined hosts connect outbound over HTTPS to
Etude Server—no SSH keys or open inbound ports are needed.
The host needs Python 3.12, `uv`, and the base `etude-sdk` install.

- **One-time enrollment.** `etude server token create --pool NAME` requires the
  pool to already exist; joining never creates a pool, and a machine cannot
  self-assign its pool. Exchanging `--token` saves `$ETUDE_HOME/machine.json`
  (mode `0600`) with a narrow `machine`-scoped key pinned to that machine name.
  Later starts run plain `etude machine join` with no token or
  `ETUDE_SERVER_*` variables (see [Start join at boot](tracking.md#start-join-at-boot)).
  To move a machine, rejoin with a fresh token issued with `--machine NAME`
  and `--pool NEW_POOL`. This revokes the prior keys for that name.
- **Polling, isolation and placement.** `etude machine join` polls
  `PUT /api/machines/{name}` every 5 seconds with a saved membership, reporting its session journal and
  receiving the work, stop and finish notes placed by `etude server provisioner`.
  It strips all `ETUDE_SERVER_*` variables before spawning `etude worker` in an
  isolated child process, giving each attempt only a scoped `AttemptGrant`. The
  job uses its own Python environment, separate from Etude's. Workers still
  run under the join account, so only schedule code you trust that account to
  run. The scheduler
  skips machines that are `off`, stale (more than 120 seconds without a
  heartbeat), or lack required hardware (for example, `runtime.cuda` requires a
  CUDA GPU). `--label` adds an inventory label. To target a group of machines,
  put them in their own pool.
- **Turning a pool or machine off and on.** Use `etude machine off NAME` and
  `etude machine on NAME` (or **Off**/**On** on `/machines`) to stop a joined
  machine from taking new work while active attempts finish. Use
  `etude pool off NAME` and `etude pool on NAME` for the whole pool.
- **Combining owned capacity with rentals.** `--pool lab --rent gpu` always
  places on free joined machines in `lab` first and rents from `gpu` only when
  no eligible owned machine has capacity. Machine and rental facts stay separate
  from scientific run identity.
- **Storage-less vs storage-backed pools.** A pool without `--storage` needs no
  bucket credentials anywhere: live metrics, console tails and inline evaluation
  Parquet (up to 32 MiB) stream to Etude Server, while full outputs and
  checkpoints remain on the joined host's disk. To follow the retained job
  console, run `etude logs --run ADDRESS --job-only --follow`. On owned hosts,
  the join and courier logs stay on the host's disk; job console streams live to
  Etude Server on every pool. Retries or
  continuations that need a run folder stored only on one machine wait for that
  machine. Pass `--storage NAME` on `pool add` to deliver checkpoints and outputs
  to S3 or R2, just like cloud rentals. Workers with a bucket can also restore
  saved state or fetch declared inputs from a run in another provisioner-managed
  bucket. Changing the pool's storage or rejoining a host to a different pool
  affects new sessions only. Earlier attempts keep their original storage, and
  a checkpoint selected there still points to that bucket.
- **Disk cleanup and outages.** After an attempt finishes, Etude deletes its
  working trees (`src/`, `prepared-source/`, `prepared-inputs/` and `inputs/`)
  while keeping its outputs, logs and session journal. With `--storage`, Etude
  also removes local `outputs/` once bucket delivery is confirmed and cleans
  the session directory after final delivery. Without `--storage`, outputs and
  logs remain on the host's disk because it is the only copy. If Etude Server is
  unreachable when a job finishes, the host keeps its session journal on disk
  and reports the real exit on the next heartbeat once the server returns.

## Rented machines

The fastest path uses `etude run --gpu NAME` against an Etude Server reachable
over HTTPS from rented machines, with provider and bucket credentials configured
on `etude server provisioner`:

```sh
uv run etude run experiment.py --gpu L4 --quote
uv run etude limit set experiment --max-usd 2
uv run etude run experiment.py --gpu L4
```

Cloud rentals boot into `etude machine join --ephemeral` and connect outbound
over HTTPS to `ETUDE_SERVER_URL` to pull work and stream live progress and job
console, while using their configured S3/R2 bucket for checkpoints, outputs and
`bootstrap.log`. The provisioner refuses cloud acquisition without a
non-loopback HTTPS origin. A loopback origin such as `http://127.0.0.1:8765`
still works for local runs and same-host pools. A rental retries a temporary
server outage until its startup deadline. If it cannot join, look for the cause
in `etude logs --run RUN`. Web stops accepting rental heartbeats and source
requests at the paid deadline, even if provider deletion is still pending.

- **Canonical GPU names.** `--gpu` accepts `T4`, `L4`, `A10`, `3090`, `4090`,
  `5090`, `L40S`, `A100` and `H100` (matched case-insensitively, ignoring `RTX`,
  spaces and hyphens, so `rtx4090` matches `4090`).
- **Source.** Resolved from `--source`, else the target's configured storage,
  else the sole storage registered on Etude Server. Pass either a stored storage
  name or an `s3://bucket/prefix` or `r2://bucket/prefix` URI. Configured
  targets deliver to their configured storage. Reading buckets directly from
  your laptop (`etude report --source`, `etude fetch`) uses the bucket
  credentials in [tracking](tracking.md#storage).
- **Provider selection.** When new work needs a machine, `etude run --gpu`
  reads configured providers, on-demands and cached offers from Etude Server
  (`GET /api/status`) with zero direct cloud API calls from your laptop, prints
  one line per matching provider, and picks the cheapest rentable now. Add
  `--provider KIND` to pin one provider or `--spot` for spot instances. When a
  matching provider has no on-demand for that GPU yet, Etude registers one
  (`KIND-GPU[-spot]`, `max_machines=1`, automatic capacity from offer and
  observed hardware) via
  `PUT /api/ondemands/{name}`. Active work keeps its target. A refused create or
  a lost spot machine follows the selected on-demand's rules. Colab bills in
  compute units and needs `--usd-per-unit`, so use `--rent NAME`.

| Provider | `--kind` | Provisioner environment / secrets | `ondemand add --gpu` example | Spot |
| --- | --- | --- | --- | --- |
| RunPod | `runpod` | `RUNPOD_API_KEY` | `"NVIDIA L4"` | no |
| Vast.ai | `vast` | `VAST_API_KEY` | `"RTX 4090"` | yes |
| Lium | `lium` | `LIUM_API_KEY`, `LIUM_SSH_PUBLIC_KEY` | `"RTX 5090"` | yes |
| AWS EC2 | `ec2` | the [AWS credentials](tracking.md#storage) your S3 storage uses | `L4` | yes |
| Lambda Cloud | `lambda` | `LAMBDA_API_KEY`, `LAMBDA_TERMINATE_KEY` | `"A10 (24 GB PCIe)"` | no |
| Google Colab | `colab` | `gcloud` ADC (`colaboratory` scope) or [Colab OAuth credentials](dev/providers.md#google-colab) | `L4` | no |

### Configuring a rental by hand

Configure storage, provider and on-demand rows directly on Etude Server when you
need custom CPU/memory/disk sizing, `--max > 1`, explicit usable capacity
(`--usable-vram-gb`, `--usable-ram-gb`, `--usable-vcpus`), an hourly ceiling, a
specific region or data center, CPU-only rentals, or Colab. Place cloud provider
and bucket credentials in `etude server provisioner`'s secret directory or
environment first:

```sh
uv run etude storage add west --bucket YOUR_BUCKET --prefix etude/launch --provider s3 --region us-west-2
uv run etude provider set runpod --kind runpod --storage west
uv run etude ondemand add gpu --provider runpod --gpu "NVIDIA L4" \
    --vcpus 6 --memory-gb 48 --disk-gb 40 --max 1 --max-usd-per-hour 0.80
uv run etude availability gpu
uv run etude limit set experiment --max-usd 2
uv run etude launch experiment.py --rent gpu --quote
uv run etude launch experiment.py --rent gpu
```

A pool names owned capacity; an on-demand names a provider template and rental
limits. Credentials never go in Postgres or those records. R2 uses
`--provider r2`. With `ondemand add`, each provider spells GPU names its own
way, and its account needs some setup before the first rental; the
[provider reference](dev/providers.md) has both. There is no cross-provider
fallback.

### Spot machines

```text
$ uv run etude ondemand add l4 --provider aws --gpu L4 --max 1 --max-usd-per-hour 0.90
$ uv run etude ondemand add l4-spot --provider aws --gpu L4 --spot --max 1 --max-usd-per-hour 0.70
$ uv run etude availability l4
l4  g6.xlarge: L4 with at least 4 vCPUs, 16 GB at $0.8226/hour (ceiling $0.90)  available  0 of 1 in use  rentable now  asked 2026-11-17 19:02:11 UTC
$ uv run etude availability l4-spot
l4-spot  g6.xlarge: L4 with at least 4 vCPUs, 16 GB at $0.6510/hour, spot (ceiling $0.70)  available  0 of 1 in use  rentable now  asked 2026-11-17 19:02:14 UTC
$ uv run etude launch experiment.py --rent l4-spot
$ uv run etude status experiment/base@0
experiment/base@0  base  running, steps 1400, ~$0.41, machine l4-spot-41840a01c3b1 (g6.xlarge: L4 with at least 4 vCPUs, 16 GB), 1 of 3 attempts used
```

`--spot` on `ondemand add` rents the provider's cheaper machines that it may
take back at any moment. Everything else is the same: the template, the
ceiling, `--quote`, the cost cap and cleanup. Budgets reserve the full quoted hourly rate.
On Vast, for example, a $0.333333/hour compute bid plus $0.011111/hour
for disk reserves $0.344444/hour. If Vast pauses the instance, Etude destroys
it to end storage billing.

When the provider takes a spot machine back, the run is retried on a new one
from its latest delivered save; work since that save is done again. Losing a
spot machine does not count toward the job's `max_attempts`, so the run's
`max_hours` and `max_usd` are what bound a run that keeps losing machines.
Save often enough that an attempt makes progress between losses.

A provider that rents no spot machines accepts the on-demand and answers in
`availability`; runs queued on it wait with that reason:

```text
$ uv run etude availability pod-spot
pod-spot  none available: Etude rents no spot machines from RunPod  0 of 1 in use  not rentable now  asked 2026-11-17 19:03:40 UTC
```

Each job sets its own `max_usd` cap and optional `max_hours` (required on owned
pools); use `etude limit set` to
bound an experiment's total across launches ([Spending limits](#spending-limits)).
Quotes rent nothing. A rental has an independent deadline guardian, but a
provider outage can delay deletion and billing can exceed admission estimates.
Storage charges are separate. See [limits](limits.md).

`availability` is a read of the on-demand's cached offer stored by
`etude server provisioner` (printed with `offer_observed_at`); it makes no
provider call and reserves nothing. When nothing can be rented now it says why
in the provider's terms: no stock, an account quota (`AWS quota 'All G and VT
Spot Instance Requests' is 0 vCPUs; g6.xlarge needs 4`), or a GPU name the
provider does not use, followed by the names it does. When the provider then
declines to make the machine, the refusal keeps the provider's own words:

```text
$ uv run etude status experiment/base@0
experiment/base@0  queued (provider refused: no capacity)
```

Nothing was rented and nothing needs cleaning up: `etude machines --all` lists the
refused machine as `unavailable, nothing rented DATE TIME UTC`. Default listings and
`etude ondemands` omit it;
it does not count toward `--max`. The run stays queued with the retained
refusal, and the provisioner tries the on-demand again no sooner than a
minute later. Capacity refusals do not count toward the job's `max_attempts`.
While its hours and dollars remain, the run stays queued until capacity is
admitted or the run is cancelled. A reply that does not settle whether a machine
was made (a timeout, a dropped connection, a provider error) is not a refusal:
Etude looks that machine up before asking for another.

### Dollar-only jobs

```python
from decimal import Decimal

import etude


def training_jobs() -> etude.TrainingJob[Config]:
    return etude.TrainingJob(
        name="base",
        train=train,
        config=Config(),
        seeds=(0, 1),
        max_usd=Decimal("5.00"),
    )


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        name="ladder",
        play=play,
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair"),
        games=8,
        max_usd=Decimal("2.00"),
    )
```

```text
$ uv run etude check exp.py
exp.py: ok, as a first launch sees it (no stored runs)
training  2 runs, $10.00
  exp/base@0  no max_hours: rentals only  max_usd 5.00
  exp/base@1  no max_hours: rentals only  max_usd 5.00
eval
  ladder  benchmark  0 checkpoints  0 matches  (none stored yet)  no max_hours: rentals only  max_usd 2.00
next: etude run exp.py
GPU quote: etude run exp.py --gpu NAME --quote
$ uv run etude run exp.py --gpu L4 --quote
...
gpu L4
  runpod  NVIDIA L4  $0.43/hour  rentable now
  ...
exp/base@0  new, would launch
exp/base@1  new, would queue
exp/base@0  rent NVIDIA L4 at $0.43/hour  planned rental cost $5.00, up to 11.6 hours
planned first-wave rental cost: $10.00; nothing rented
job rental budget: $10.00
Rental costs assume deletion on time. Provider delays can exceed the budget; external storage charges are excluded.
eval ladder: nothing to play
```

`TrainingJob`, `EvalJob` and `Job` can omit `max_hours` whenever `max_usd` is
set and the target is a rental (`--gpu` or `--rent` across RunPod, Vast, Lium,
EC2, Lambda and Colab). Owned pools (`--pool`, including combined `--pool P
--rent R`) still refuse them with `needs max_hours` because an owned machine
has no rental deadline. Manual holds (`etude rent NAME --hours H`) still
require `--hours`.

Etude derives the rental window and attempt time limit from `max_usd`, the
quoted hourly rate, any whole-hour reservation (such as Lium), and the storage
grant window (36 hours on S3, 7 days on R2). The quote shows each run's funded
attempt limit alongside its cost. A dollar-only job's `max_usd` pays for boot
too. A job with `max_hours` gets its hours after boot. Seeds sharing a new
rental pool their dollars, so two seeds with `max_usd=Decimal("10")` each can
fund one ten-hour rental at $2/hour. A seed that finishes or is cancelled early
keeps paying its share while the others run, so its status can show its whole
cap spent; the total is always the machine's real bill.

A new rental needs funding for at least one second at the quoted rate or a
full reservation increment where required. Insufficient funding blocks
placement. `etude status` and `etude launch --quote` can show why, for example
`max_usd 1.00 does not cover one hour at $1.52/hour (rental reserves whole hours)`.

At the attempt limit, Etude checks the remaining dollars. If work stopped for
final delivery at the end of the rental, the check includes the rest of that
paid window.

- If the remaining dollars cannot fund a second at the rental's rate or its
  required reservation increment, the run ends `over_budget`.
- If the remaining dollars can fund another attempt, the attempt ends as
  `lost` and the run can resume from its latest delivered save while attempts
  remain. It needs a fresh rental when the previous window ends, such as at a
  storage-grant limit.

Every attempt that ends with dollars left uses one of `max_attempts`
(default 3). A later join can lower an earlier run's share, so the earlier
run can reach its original limit with dollars left and restart on the same
machine. Raise `max_attempts` for runs that share machines with later joins or
span multiple rental windows. On a live rental, a dollar-only run can fit into remaining capacity for as much
of the remaining window as its dollars cover, splitting the cost with the other
runs that hold places there. Automatic rentals retire once the queue drains.

### Sharing a machine

```python
from decimal import Decimal

import etude


def training_jobs() -> list[etude.TrainingJob[Config]]:
    return [
        etude.TrainingJob(
            name="large",
            train=train,
            config=Config(width=512),
            seeds=(0,),
            max_hours=1,
            max_usd=Decimal("0.60"),
            resources=etude.Resources(vram_gb=20, ram_gb=24, vcpus=6),
        ),
        etude.TrainingJob(
            name="fork",
            train=train,
            config=Config(width=256),
            seeds=(0, 1),
            max_hours=1,
            max_usd=Decimal("0.30"),
            resources=etude.Resources(vram_gb=10),
        ),
    ]
```

```text
$ uv run etude ondemand add l40s --provider runpod --gpu "NVIDIA L40S" \
    --usable-vram-gb 40 --usable-ram-gb 60 --usable-vcpus 12 \
    --max 2 --max-usd-per-hour 1.20
$ uv run etude launch sweep.py --rent l40s --quote
...
sweep/large@0  rent NVIDIA L40S at $0.8/hour, reserves 20 GiB VRAM, 24 GiB RAM, 6 vCPUs with sweep/fork@0, sweep/fork@1  planned rental cost $0.50
sweep/fork@0  rent NVIDIA L40S at $0.8/hour, reserves 10 GiB VRAM, 3 vCPUs with sweep/large@0, sweep/fork@1  planned rental cost $0.25
sweep/fork@1  rent NVIDIA L40S at $0.8/hour, reserves 10 GiB VRAM, 3 vCPUs with sweep/large@0, sweep/fork@0  planned rental cost $0.25
planned first-wave rental cost: $1.00; nothing rented
job rental budget: $1.20
Rental costs assume deletion on time. Provider delays can exceed the budget; external storage charges are excluded.
$ uv run etude launch sweep.py --rent l40s
$ uv run etude status
sweep/large@0  large  running, steps 1200, shared by 3 runs, ~$0.15, machine l40s-41840a01c3b1 (NVIDIA L40S), 1 of 3 attempts used
...
```

Attach `resources=etude.Resources(vram_gb=..., ram_gb=..., vcpus=...)` to any
`TrainingJob`, `EvalJob` or `Job` to pack mixed-size runs onto one machine.
Each run keeps its own outputs, log, record and delivery.

- **Defaults and exclusive runs.** Omitting `resources` (or passing
  `resources=None`) defaults to `Resources(exclusive=True)` and reserves the
  whole machine. Passing dimensions with `exclusive=True` (such as
  `Resources(vram_gb=40, exclusive=True)`) reserves the whole machine while
  refusing machines with less usable capacity. A non-exclusive `Resources(...)`
  must request a positive amount of at least one dimension (`vram_gb`, `ram_gb`
  or `vcpus`). When
  `vcpus` is omitted on a non-exclusive request, Etude derives it proportionally
  from the requested VRAM share (or RAM share if VRAM is omitted):
  `max(1, floor(usable_vcpus * share))` (`3` vCPUs for `10 / 40` of 12 vCPUs
  above). Omitted `ram_gb` or `vram_gb` reserves nothing on that axis. Changing
  `resources` never changes a job's scientific identity; eval jobs with
  different `resources` run in separate eval groups.
- **Usable capacity and headroom.** Etude infers each machine's usable capacity
  automatically from three sources in order:
  1. Explicit `--usable-vram-gb`, `--usable-ram-gb` and `--usable-vcpus` on
     `ondemand add` or `pool add` (replaces default headroom, capped per
     dimension by the machine's raw observed hardware once it reports so a
     supply-level flag never overcommits a smaller host in a mixed pool).
  2. Observed hardware from the host's heartbeat (`etude machine join`, on both
     owned hosts and booted rentals), applying default headroom of 5% VRAM and
     10% RAM.
  3. Provider offer hardware before boot (5% VRAM and 10% RAM headroom).
     RunPod and EC2 offers use a conservative lower bound from the advertised
     GPU size. Usable VRAM can grow when the first heartbeat reports the
     measured hardware.

  When a supply's offer reports no machine size before boot (such as an
  unconfigured Colab on-demand) and a job requests a dimension the supply
  cannot size yet, Etude allocates that pre-boot run the whole machine
  (`exclusive=True`, weight `1`); once the machine boots and reports its
  hardware on its heartbeat, later placements co-pack. A request larger than a
  supply's usable capacity is refused before renting (`launch` and `--quote`
  fail fast against explicit capacity; offer/observed capacity blocks placement
  without renting a machine).
- **Packing order and consolidation.** Runs are placed in queue order, skipping
  any run that does not fit (first fit) on both new rentals and live machines.
  Live machines are filled tightest-fit first (highest dominant utilization) so
  emptier rentals drain and retire. Skipping lets smaller runs backfill; on a
  supply at its machine limit, a large run can wait behind a stream of smaller
  runs. Its wait reason in `etude status` and in the selected run's details
  on `/experiments/NAME` names the supply's usable capacity and occupied resources.
- **Dominant-resource cost attribution.** Each run's weight is its largest
  fractional claim across known usable dimensions:
  `max(vram / usable_vram, ram / usable_ram, vcpus / usable_vcpus)` (`1` for
  exclusive). In the example above, `large@0` holds `0.50` (`20/40` VRAM,
  `6/12` vCPUs) and each `fork` seed holds `0.25` (`10/40` VRAM, `3/12`
  vCPUs), splitting the $1.00 rental (1.25 hours at $0.80/hour with RunPod's
  15-minute startup reserve) into $0.50, $0.25 and $0.25. Runs placed together
  each fund only their weighted share of the rental, conserving 100% of the
  machine's real bill across co-tenants. One `fork` seed alone would need all
  $1.00 and is refused by `launch` and `--quote` for exceeding its $0.30 cap.
  When a funded group fits and an underfunded run waits behind it, the funded
  group launches for its full window and the underfunded run stays queued.
- **Place lifetime.** Each run placed on a rental holds a **place** on the
  machine until its attempt's time limit while at least one run is still active
  there. Occupied time is split by the weights of the runs holding places then,
  so a peer that fails, is cancelled or finishes early never raises what the
  remaining runs pay. The trade-off: a run that leaves early keeps paying its
  weighted share while peers continue — including a short run with a loose
  `max_hours` (such as an eval beside training). When the last active attempt
  finishes, all places end. A later batch starts paying from its own placement.
- **CPU thread isolation and environment.** When a non-exclusive run reserves vCPUs, Etude
  sets `OMP_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `MKL_NUM_THREADS`,
  `NUMEXPR_NUM_THREADS`, `VECLIB_MAXIMUM_THREADS` and `BLIS_NUM_THREADS` to the
  run's allocated `vcpus` before applying `job.environment`, so explicit job
  environment overrides win. After `job.environment`, Etude exports
  `ETUDE_ALLOCATED_VCPUS`, `ETUDE_ALLOCATED_RAM_GB` and
  `ETUDE_ALLOCATED_VRAM_GB` for each dimension the run actually reserved
  (unreserved dimensions are omitted). vCPU and RAM reservations cap eval pool sizes
  even with an explicit worker count. These settings are sizing hints, not OS
  enforcement of what a job can use.

**Tuning concurrency on a shared machine.** Each layer parallelizes a different
axis; derived budgets shrink automatically and are ceilings, not independent
knobs:

| Layer | Parallelizes | Raise when | Stop raising when |
| --- | --- | --- | --- |
| Co-packed runs (`Resources(...)`) | Separate training/eval runs sharing one host's VRAM, RAM and vCPUs | GPU memory and compute sit underutilized by one run and peer runs fit within usable capacity | Adding a peer causes OOM, saturates GPU/PCIe bandwidth, or shrinks per-run vCPUs below what data loading needs |
| Allocated vCPUs (`Resources.vcpus` or derived `ETUDE_ALLOCATED_VCPUS`) | CPU cores reserved per co-packed run (derived from `floor(usable_vcpus * share)` when omitted) | Data loading, simulation or eval stepping inside this run is CPU-bound while other runs leave vCPUs idle | GPU forward/backward dominates step time, or raising `vcpus` crowds out co-tenants on the machine |
| Eval workers (`EvalJob(workers=K)`) | Separate Python eval processes and accelerator queues inside one eval run | Accelerator utilization is low and `ETUDE_ALLOCATED_VRAM_GB` / `ETUDE_ALLOCATED_RAM_GB` fit another model copy | Throughput flattens, memory gets tight, or `ETUDE_EVAL_CPUS` (`max(1, allocated_vcpus // K)`) leaves too few cores per worker |
| App / BLAS threads (`OMP_NUM_THREADS`, etc.) | Multi-threaded CPU work inside one worker (defaults to `ETUDE_ALLOCATED_VCPUS` for training; `1` on GPU / `ETUDE_EVAL_CPUS` on CPU for eval) | CPU-only math or pure-CPU simulation stalls the run and spare cores remain under `ETUDE_ALLOCATED_VCPUS` | Total active threads exceed `ETUDE_ALLOCATED_VCPUS` (or `ETUDE_EVAL_CPUS`), causing context-switch contention with co-tenants |

**Current packing limits (v1):**

- On a machine with several GPUs, Etude sums their VRAM into one machine total
  and sets no `CUDA_VISIBLE_DEVICES`, so the job chooses its GPU.
- An omitted `ram_gb` reserves no host memory (`0` in fit checks and no
  `ETUDE_ALLOCATED_RAM_GB` exported), so set `ram_gb` whenever co-packed jobs
  can compete for host RAM.

Use `etude launch` for runs with `max_hours` whose `max_usd` covers only their
weighted share. See [Several runs on one machine](dev/providers.md#several-runs-on-one-machine)
for window sizing, provider rounding and retries.

## Spending limits

```text
$ uv run etude limit set ppo --max-usd 50
ppo  limited to $50.00; $0.00 committed
$ uv run etude launch ppo.py --rent gpu
ppo: state from s3://YOUR_BUCKET/etude/launch: 0 training runs, 0 eval runs; $0.00 of $50.00 committed
ppo/base@0  new, queued
$ uv run etude continue --run ppo/base@0 --until steps=90000
etude: experiment_limit_exceeded: experiment 'ppo' is limited to $50.00: $46.00 committed and this launch asks $6.00. Use `etude limit set ppo --max-usd D` to raise the limit
$ uv run etude limits
ppo  $46.00 of $50.00 committed
read at 2026-12-05 12:00:00 UTC
$ uv run etude limit set ppo --max-usd 60
ppo  limited to $60.00; $46.00 committed
$ uv run etude limit unset ppo
ppo  no spending limit
```

`limit set` takes the experiment label. The ceiling lives in Postgres on Etude
Server and covers every run with that label across all clients connected to the
same server, including runs recorded before you set it. `etude limits` prints
the totals and their read time in one HTTP request, with no provider keys or calls behind it. A `~`
marks an estimated total. `in flight` shows the committed dollars beyond the
spend already attributed. The Status tab on `/experiments/NAME` shows the
ceiling and the same committed and in-flight totals. Select a queued run to
see any active `Waiting · ...` reason. For more on the browser and CLI views,
see [Etude Server control plane](tracking.md#control-plane).

An unfinished paid run commits the greater of its attributed spend and its
job's `max_usd`. A finished run commits its attributed spend. Training,
evaluation, retries, continuations and smoke stages all count. A resume
reserves any increase over the run's current commitment. Launches to an
owned-only pool ask for zero dollars, even when that pool is the default.
Idle time on hand-rented machines, storage, transfers and unlabelled runs
fall outside the total.

`run`, `status`, `machines` and `limits` show positive costs below one cent.
A live run's estimate can fall when the scheduler learns that its attempt
finished earlier. Idle cleanup after the last active attempt appears in
`etude machines` as part of the rental's cost. RunPod bills count contiguous
hours from the first charged hour. For a deleted rental with an estimate left,
Etude closes the bill on a sweep at least six hours after the later of the
recorded session end and the end of the last published billing hour. That sweep
totals all published hours and clears `~` from `etude machines --all` and
`etude limits`.

The server records the run and its commitment together, after the client
prepares the source. The provisioner places the run on a later pass. If a paid
create reply is lost, the run keeps its commitment while the provisioner checks
whether the machine exists. It does not ask for the same machine twice.

- `etude launch FILE` considers declarations in order
  and skips each run that would exceed the limit. `etude launch FILE --quote`
  previews the same selection.
- `--resume`, `etude continue`, and the Python functions `launch` and `quote`
  refuse the whole request. The refusal gives the limit, committed amount
  and command to raise it. For a refused submission, `etude logs --run RUN`
  shows the reason. `etude launch FILE` labels runs with the file's stem; a
  `Job` or `TrainingJob` passed to Python `launch` counts only with
  `experiment="LABEL"` set, and is otherwise unlabelled.

Lower a ceiling or revise a bill to affect future admissions. A zero ceiling
freezes new commitments. `etude limit unset EXPERIMENT` restores unlimited
admission.

`etude run --gpu` requires a stored spending limit for the experiment label.
`etude limit set` requires an `admin` key (`ETUDE_SERVER_KEY`), so a `member`
key or an environment without an `admin` key cannot raise the ceiling. See
[Etude Server control plane](tracking.md#control-plane).

## Launch and wait

```text
$ uv run etude launch experiment.py --resume --job base --seed 0 --until updates=4000 --rent gpu
experiment: state from s3://YOUR_BUCKET/etude/launch: 1 training run, 0 eval runs
experiment/base@0  new, queued
$ uv run etude run experiment.py --rent gpu
```

`etude launch` records what to run and returns its addresses. The provisioner
starts those runs when capacity is available. Use `--quote` to preview the
first wave without submitting, or `etude wait` to wait for runs already
submitted.

`--resume` gives one selected run another attempt on the current source; select
`--job` and `--seed` when the file declares several. `--until` requires
`--resume` and raises that run's absolute target. Use `etude run` to attach
and submit eval matches as checkpoints arrive.

On commands that can read a bucket, `--source` takes a bucket URI, a stored
storage name or a path to a runs directory. Names use Etude Server's
storage records and keep their configured region. Paths are read where the
command runs. If the same argument names a stored bucket and an existing
path, give the bucket URI or an explicit path such as `./results`.
On `launch` and configured `run` targets, a bare name must identify a
stored bucket or an existing directory. Local training and offline `check` read
`--source` as a local directory, including bare names such as `runs`.

When `--source` is omitted on `launch`, Etude derives
the target's delivery storage and lists only this experiment's prefixes (plus
any other experiment named by a cross-experiment relative slot), avoiding a
full scan of historical experiments in a shared bucket. Passing `--source`
explicitly lists that whole prefix so experiment-folder sources
(`s3://YOUR_BUCKET/etude/launch/experiment`) and nested directories still work.

| Command | What it does |
| --- | --- |
| `run FILE.py` | Trains and evaluates locally, with `--gpu`, or on `--rent`/`--pool`. Prints the server report link or an export command on completion. |
| `check FILE.py` | Validates declarations offline and prints planned runs, matches or fixes. |
| `guide` | Prints conventions, workflow, a minimal experiment file and all commands. |
| `limit set EXPERIMENT --max-usd D` | Stores or changes an experiment label's spending limit on Etude Server (`0` freezes paid spend). |
| `limit unset EXPERIMENT` | Removes a stored spending limit for an experiment label. |
| `limits` | Reads every stored limit and its committed total in one request to Etude Server. |
| `launch FILE.py` | Queues runs and their source archives on Etude Server for the provisioner and returns their addresses. |
| `launch FILE.py --quote` | Previews placement against cached offers without submitting or renting. |
| `status`, `runs`, `machines`, `pools`, `ondemands`, `providers`, `storages`, `limits` | Reads one Etude Server snapshot and prints its read time. |
| `logs --run RUN`, `--machine MACHINE`, `--experiment EXPERIMENT` or `--job JOB` | Reads retained logs in one request, including finished runs. Prints the snapshot time and when each stream was collected. |
| `availability`, `usage` | Reads retained offers or transfer observations in one request and prints when the evidence was observed. |
| `wait` | Polls Etude Server until selected runs finish and the machines rented for them read `deleted`. |
| `logs --run RUN --follow --timeout SECONDS` | Polls Etude Server for new logs and prints them incrementally. |
| `server run`, `server upgrade`, `server provisioner` | Serves the Postgres-backed Etude Server (zero cloud/bucket keys), applies Alembic migrations, and runs the headless scheduler/provisioner for pools and rentals (`$ETUDE_HOME/postgres` locally, or `ETUDE_SERVER_DATABASE_URL`). |
| `machine join [NAME] [--token TOKEN] [--label TAG] [--ephemeral]` | Joins a machine to Etude Server over outbound HTTPS, polls for assigned work, and runs jobs in isolated child workers. `--token` (or `ETUDE_JOIN_TOKEN`) exchanges a one-time join token; owned hosts save `$ETUDE_HOME/machine.json`, while `--ephemeral` holds a single-session rental credential in memory and exits when the session closes. |
| `machine off NAME`, `machine on NAME` | Stops or restores new run placement on a joined machine. |
| `cancel RUN` | Records a cancellation request on Etude Server for the provisioner to settle. |
| `fetch RUN FILE DIRECTORY` | Asks Etude Server where the latest attempt delivered its files, then reads and verifies the named file with your laptop's bucket credentials. |

Queued work—on both owned pools and cloud rentals—advances while
`etude server provisioner` runs. `rent NAME --hours H --max-usd D` records a
kept rental request for the provisioner to acquire. `etude terminate MACHINE`
and the Terminate button on `/machines` both request termination of the rental
and cancellation of its unfinished managed runs. An idle rental can be terminated while it is still `starting`,
even if Etude could not read its provider details.

Use `etude wait --experiment NAME --timeout 120` to wait up to two minutes for
the experiment's runs and machine cleanup. Omit `--timeout` to keep waiting.
Expiry leaves the runs and rentals untouched. A machine rented by hand with
`etude rent` is kept and does not hold `wait`. When a rental is still being
deleted, queued runs can report
`at its machine limit (finishing: gpu-41840a01c3b1)`.
`etude server provisioner` polls Postgres every 5 seconds by default
(`--poll-seconds`), and joined machines poll every 5 seconds while in a pool or
running attempts, so cancellation and placement settle within roughly 10
seconds. `etude wait` polls Etude Server every second after a state change and
backs off to 10 seconds while steady.

`etude server provisioner` refreshes provider bills at most once an hour per
process and refreshes cached offers once they are at least 60 seconds old.
One-shot CLI reads (`status`, `availability`, `limits`, `machines`) never call a
provider. If background polling receives HTTP 429, the provisioner pauses for
that provider account for one minute, doubling up to 30 minutes until a request
succeeds.

## Fetching a run's files

```text
$ uv run etude fetch experiment/base@0 model.json fetched
fetched/model.json
$ uv run etude fetch experiment/base@0 nope.json fetched
etude: run experiment/base@0 has no output 'nope.json'; it has: model.json, summary.json
```

`FILE` names a file the run kept: one its latest attempt wrote to
`ETUDE_OUTPUT_DIR`, or one in `run.out`, by its path below that folder (the
prototype's `coin-20.json`, for example). A name in both is the attempt's file.
Etude Server returns the latest attempt's location (`GET /api/outputs?run=RUN`).
Your laptop uses its own bucket credentials to look up the named file, then
copies it through `etude.cache`, checking its recorded SHA256 and length before
publishing into `DIRECTORY`. Web never touches the bucket, and these laptop
transfers do not appear in `etude usage`. In a pool without storage, `etude fetch`
names the joined machine where the files stay. A wrong name lists up to 20 of
the names that exist. A storage failure is one line and exit status 1.

## Inputs and continuation

Declare inputs on the job rather than fetching arbitrary paths from another
host. Fingerprints verify bytes. Naming the producer run lets the provisioner
find its bucket or keep the job on the host that owns those files.
`TrainingJob(start=checkpoint)` transfers its model; `continue --run RUN --until
updates=4000` creates a new run carrying the parent's retained state and absolute
coordinates. Use `--source NAME` for a storage-backed run. If the parent ran
in a pool without storage, run the command where you can read the host's
tracked files and point `--source` at that directory (`$ETUDE_HOME/machine/track`
on the joined host). An interrupted run retries from its latest complete save.

Use `source RUN` and `runs` for retained provenance and run history.
Run source is a git snapshot, and restarting on edited source is an explicit
resume/continuation decision. The [source reference](dev/launcher.md#a-runs-source-in-git)
explains recovery and retention.

## Connecting to Etude Server

```sh
export ETUDE_SERVER_URL=https://etude.example.com
export ETUDE_SERVER_KEY=etudekey_...:...
uv run etude status
```

All remote, pool and rental commands are stateless HTTP calls authenticated with
`ControlGrant` against `ETUDE_SERVER_URL`. Configuring targets, defaults and
spending limits and managing machines (`rent`, `terminate`, `machine off`/`on`)
require an `admin` key; reading status, quoting, launching and cancelling or
resuming your own runs work with a `member` key (the default from
`etude server key create`). Standalone local commands
(`etude check`, `etude smoke`, `etude train`, `etude eval`, `etude report`,
`etude guide`) need no server and no database. A local loopback server
(`http://127.0.0.1:8765`) works for local runs and same-host pools; remote owned
machines and cloud rentals require an HTTPS `ETUDE_SERVER_URL` they can reach.

When `ETUDE_SERVER_URL` is unset, remote commands fail immediately and name the
URL and key variables to set. To run the server on your laptop, follow the
[Etude Server setup](tracking.md#etude-server) for embedded Postgres, Web and
the provisioner.

The server splits its responsibilities across two processes: `etude server run`
serves HTTP, UI and Postgres reads/writes with zero cloud or bucket credentials;
`etude server provisioner` holds cloud/bucket secrets and runs the scheduler for
both owned pools and rentals. `run`, `launch`, `continue` and
`status RUN` print the `server:` link to `/runs/UID`.

## Upgrading Etude

```sh
uv sync --upgrade-package etude-sdk
uv run --extra server etude server upgrade
```

Postgres holds all launcher and server state. Package installation and database
migration are separate actions: `etude server run` and
`etude server provisioner` refuse to start against an unmigrated schema and
never migrate implicitly. Run `etude server upgrade` explicitly before starting
a new release; running workers and rental guardians keep working during an
upgrade. See [Etude Server](dev/server.md) for deployment and migration details.

## Launching from Python

Import `launch`, `status`, `wait`, `logs`, `cancel`, `quote`, `fetch`,
`usage`, `standing`, `limit` and `limits` from `etude.launch.client`.
They make the same `ControlGrant`-signed HTTP calls to `ETUDE_SERVER_URL` as
the CLI; `limit` and `limits` are read-only, while setting or unsetting limits
uses `etude limit set`/`unset` or `PUT`/`DELETE /api/limits/{experiment}`.
`standing()` returns `()` only when `ETUDE_SERVER_URL` is unset so
`etude.experiment.observe()` works offline; if `ETUDE_SERVER_URL` is set without
a usable key or the server is unreachable, it raises.
`etude.spec` defines `Job`, `Resources`, `RunRequest`, `Input`, `Variable`,
`Until` and runtime preparation records (`Resources` is also re-exported from
`etude`). Machine configuration records, including `Capacity`, live in
`etude.launch.records`.
`etude.storage.Storage` is the tracking transport; the launcher's `Storage` is
its named bucket configuration.

For module ownership and dependencies, use the
[developer reference](dev/launcher.md#layout-and-dependency-rules).

For a bounded wait from Python, call `etude.launch.client.wait(timeout=120)`;
it uses the same 1–10 second backoff by default (`every=None`), or pass a
positive `every=` in seconds for a fixed polling interval. The CLI accepts
`etude wait --timeout SECONDS`.
