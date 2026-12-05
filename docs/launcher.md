# Running on machines

This guide is for authors running experiments on this computer, SSH hosts or
rented machines; [training](training.md) and [evaluation](evaluation.md) own
the job functions.

```text
$ export ETUDE_STORAGE=s3://YOUR_BUCKET/etude/demo
$ uv run etude check experiment.py
$ uv run etude limit set experiment --max-usd 2
$ uv run etude run experiment.py --gpu L4
experiment: state from s3://YOUR_BUCKET/etude/demo: 0 training runs, 0 eval runs; $0.00 of $2.00 committed
gpu L4
  runpod  NVIDIA L4  $0.43/hour  rentable now
  vast    no key: VAST_API_KEY is not set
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
report: etude report experiment.py --source s3://YOUR_BUCKET/etude/demo --open
```

`etude run` takes an experiment file through training, evaluation and rental
cleanup, staying attached while it does. Validate offline with `etude check` and
`etude smoke` first; `etude launch --smoke` runs the declared tiny `smoke=`
config, eval and an in-memory `report()` check locally before launching. No smoke rents compute, though your own game
code can still call paid APIs. The tiny training run uses the job's
`max_hours` if set and has a one-hour allowance if omitted.

Launching and S3/R2 bucket access work in the base `etude-sdk` install; install
`etude-sdk[controller]` for Google Colab. S3 and EC2 use the
[AWS credential sources](tracking.md#storage) Etude reads; R2 uses
`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY`, plus
`R2_API_TOKEN` for granting rented machines temporary access.

## Running an experiment

`etude run FILE [--gpu NAME] [--spot] [--provider KIND] [--source SOURCE]
[--quote] [--rent NAME] [--pool NAME] [--detach]
[--timeout SECONDS] [--experiment NAME] [--retry-failed]
[--job NAME] [--seed N] [--resume] [--until CLOCK=VALUE]` plus the
file's own training flags.

| Target | Where it runs | Needs |
| --- | --- | --- |
| none | this computer, in process: training (skipped for eval-only files) and local eval | no database, key, git or network (`etude default` does not apply) |
| `--gpu NAME` | cheapest rentable provider found in the environment | provider key, bucket keys, source, spending limit |
| `--rent NAME` / `--pool NAME` | a configured on-demand or owned pool | existing launcher configuration |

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
  prints status changes (phase, steps or match tally, dollars, machine) and
  retained job output as `ADDRESS | line`. With a selected SSH controller, each
  poll reads statuses and new console output together. When an attempt ends
  before its job starts, it prints the tail of the bootstrap and worker logs.
  After `--resume`, the stream starts with the new attempts. Use
  `etude logs --run ADDRESS` to read earlier attempts.
  Etude queues eval matches as checkpoints land (every 60 seconds during training
  and whenever a run finishes), pushes live observations and declarations to the
  [Etude Server](tracking.md#etude-server) when configured, and waits until every
  machine rented for its runs reads `deleted`.
  After training ends, it waits for deletion before trying to launch a new eval pass. If the
  pass cannot start, the command exits with the admission error. Queued work
  waits for busy targets, rental cleanup and capacity retries. If every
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
- **Resume training.** Run the printed `etude run --resume` command on the
  launcher that holds the run record. It retries unfinished training, then
  streams remaining stages through eval and cleanup. Use
  `--job` and `--seed` with `--resume` to select runs for the first pass.
  `--quote` previews the full experiment and cannot be combined with
  recovery options. Use `--until updates=4000` with `--resume` and one
  selected run to set its absolute target, including for a finished run. On
  `--gpu`, Etude checks current offers when it needs a new rental.
  For failed eval matches use `--retry-failed`.

## Typed jobs

An experiment file returns `training_jobs()` and `eval_jobs(state)`; each pass
returns everything that should exist by now. Launch submits only missing work.
Later passes see new checkpoints and submit their eval matches. Supply a
positive, finite `max_hours` on every job that can use an owned pool and
`max_usd` on every job that can rent. Any rental provider accepts
[dollar-only jobs](#dollar-only-jobs). `check`, `launch`, `queue`, `smoke` and
launched `run` require at least one of the two limits. Training seeds make
independent runs. Eval seeds are indices in the match generator's panel.

Inside a declaration, `state.run("base@0").state` gives the training run's
state. Its `status` holds the launcher's retained phase, allocation ID
(`attempt`), machine, clocks and cost. Its `allocation_phase` gives a more
specific phase when known, including setup and a confirmed stop while the
launcher still holds the slot. A placement tick sets `status.blocked` on a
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
  `launch`, `queue`, `smoke`, `train` and `eval` also exit `2` for unusable
  experiment files. `launch`, `queue` and `smoke` exit `2` for unused file flags.
- **Same fixes at runtime.** `launch`, `queue`, `eval` and `smoke` print the
  same `FILE:LINE` location and `fix:` line when they refuse a declaration.

Run `uv run etude guide` for an offline summary of Etude's conventions, the
`check` → `run --quote` → `run` workflow (and explicit `launch`/`wait`), a
minimal experiment file and the current command list.

## Pools and owned machines

```sh
uv run etude pool add lab
uv run etude machine add mini me@mini.local --pool lab
uv run etude launch experiment.py --pool lab
```

A pool contains machines you own. `--cost-usd` and `--expires-at` record a paid
owned window when needed; expiry never deletes an owned host. An SSH host needs
Python 3.12, uv, git and working SSH credentials. When `~/.ssh/config` leaves
`ConnectTimeout` unset (`none`) or `ServerAliveInterval` at `0`, Etude passes
`ConnectTimeout=30` and `ServerAliveInterval=20` on SSH calls and leaves
`ServerAliveCountMax` to your config (OpenSSH defaults to 3, so a silent host
drops as unreachable in about a minute). These detect a dead peer without
capping a live command; set positive values in `~/.ssh/config` to override them:

```text
Host mini.local
    ConnectTimeout 15
    ServerAliveInterval 30
    ServerAliveCountMax 4
```

The job uses a separate Python environment from Etude's client. `--pool lab
--rent gpu` uses available owned capacity first, then rents. Machine and rental
facts are separate from scientific run identity.

If starting a session on an owned SSH host loses its reply, Etude checks the
host directly: an install or worker already running there is recovered and
tracked without starting a second copy, while an unclaimed session is fenced
and freed at once so queued work can use the machine even with no startup
cutoff. If claiming the session fails on the host (for example, on a full
disk), the host replies with a refusal, Etude settles the session as refused
immediately in that SSH call without leaving the machine `stopping`, and skips
that machine for 60 seconds so healthy machines in the same pool can take the
work.
Cancelling a run while its owned host is still setting up (installing,
or fetching and restoring inputs from storage) stops that setup and frees the
host once stopped, even if a full disk prevents writing the end marker. A
failed or killed install also frees the host. If the host is unreachable, Etude
waits until it can check. A launch that cannot reach an owned host fails without
recording the run; that host stays held until it answers, and the same run can
be launched on another pool at once.

On an SSH host with bucket storage, Etude tracks the courier from input fetch
through final upload. The host stays occupied while the courier delivers the
last files and logs, even after the job exits. If the courier dies, including
during the start receipt upload or a host reboot, Etude checks the host, stops
any remaining worker, and releases the machine for queued work.

After an attempt finishes on any host, Etude deletes its working trees (`src/`,
`prepared-source/`, `prepared-inputs/` and `inputs/`) while keeping its
outputs, logs and session journal. With bucket storage, Etude also removes an
attempt's local `outputs/` once delivery is confirmed and deletes the session's
`sources/`, `inputs/` and remaining attempt directories after confirmed final
delivery, keeping only small control files; unconfirmed delivery leaves local
files in place. On an SSH host without bucket storage, Etude removes the
session's staged `sources/` once its attempts finish, while keeping outputs and
logs on the host because its disk is the only copy.

## Rented machines

The fastest path uses `etude run --gpu NAME` with provider and bucket
credentials in the environment:

```sh
export ETUDE_STORAGE=s3://YOUR_BUCKET/etude/launch
uv run etude run experiment.py --gpu L4 --quote
uv run etude limit set experiment --max-usd 2
uv run etude run experiment.py --gpu L4
```

- **Canonical GPU names.** `--gpu` accepts `T4`, `L4`, `A10`, `3090`, `4090`,
  `5090`, `L40S`, `A100` and `H100` (matched case-insensitively, ignoring `RTX`,
  spaces and hyphens, so `rtx4090` matches `4090`).
- **Source.** Resolved from `--source`, else `ETUDE_STORAGE`, else the sole
  stored storage. Pass either a stored storage name or an `s3://bucket/prefix`
  or `r2://bucket/prefix` URI. When launching with an S3 URI that has no
  configured storage record, set `AWS_REGION` (or `AWS_DEFAULT_REGION`) to
  the bucket's region. `ETUDE_STORAGE` applies only to `etude run --gpu`.
  Configured targets deliver to their configured storage. Set up bucket
  credentials as described in [tracking](tracking.md#storage).
- **Provider selection.** When new work needs a machine, `etude run --gpu`
  queries every provider that carries that GPU, has credentials set in the
  environment, and supports spot when `--spot` is given. It prints one line per
  provider (rate or why it was skipped) and picks the cheapest rentable now.
  Add `--provider KIND` to pin one provider. Active work keeps its target.
  After it finishes and its rentals are deleted, the next pass with new work
  probes providers again. A refused create or a lost spot machine follows the
  selected on-demand's rules. Colab bills in compute units and needs
  `--usd-per-unit`, so use `--rent NAME`.
- **Zero-config persistence.** `--quote` and unrentable probes write nothing to
  the database. Before asking the winning provider to create a machine,
  `etude run` records its storage, provider and on-demand so the launcher
  can reconcile the request. These rows stay if creation is refused. The run
  is recorded on admission. A new on-demand has `max_machines=1` and is named
  `KIND-GPU[-spot]` (or `KIND-GPU[-spot]-STORAGE` when that name is taken).
  Reusable on-demands must match the default single-GPU template with one
  slot per machine, default startup and polling allowances, and no hourly
  ceiling. The probe names a matching on-demand when all its machines are
  in use.

| Provider | `--kind` | Launcher environment | `ondemand add --gpu` example | Spot |
| --- | --- | --- | --- | --- |
| RunPod | `runpod` | `RUNPOD_API_KEY` | `"NVIDIA L4"` | no |
| Vast.ai | `vast` | `VAST_API_KEY` | `"RTX 4090"` | yes |
| Lium | `lium` | `LIUM_API_KEY`, `LIUM_SSH_PUBLIC_KEY` | `"RTX 5090"` | yes |
| AWS EC2 | `ec2` | the [AWS credentials](tracking.md#storage) your S3 storage uses | `L4` | yes |
| Lambda Cloud | `lambda` | `LAMBDA_API_KEY`, `LAMBDA_TERMINATE_KEY` | `"A10 (24 GB PCIe)"` | no |
| Google Colab | `colab` | `gcloud` ADC (`colaboratory` scope) or [Colab OAuth credentials](dev/providers.md#google-colab) | `L4` | no |

### Configuring a rental by hand

Configure storage, provider and on-demand rows directly when you need custom
CPU/memory/disk sizing, `--max > 1`, `--slots`, an hourly ceiling, a specific
region or data center, CPU-only rentals, Colab, or a shared controller. Substitute
your bucket and inject credentials into the controller's environment first:

```sh
uv run etude storage add west --bucket YOUR_BUCKET --prefix etude/launch --provider s3 --region us-west-2
uv run etude provider set runpod --kind runpod --storage west
uv run etude ondemand add gpu --provider runpod --gpu "NVIDIA L4" \
    --vcpus 6 --memory-gb 48 --disk-gb 40 --max 1 --max-usd-per-hour 0.80
uv run etude availability gpu --timeout 30
uv run etude limit set experiment --max-usd 2
uv run etude launch experiment.py --rent gpu --quote
uv run etude launch experiment.py --rent gpu
```

A pool names owned capacity; an on-demand names a provider template and rental
limits. Credentials never go in those records. R2 uses `--provider r2`.
With `ondemand add`, each provider spells GPU names its own way, and its
account needs some setup before the first rental; the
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

`availability` reports the provider's stock signal; it reserves nothing. When
nothing can be rented now it says why in the provider's terms: no stock, an
account quota (`AWS quota 'All G and VT Spot Instance Requests' is 0 vCPUs;
g6.xlarge needs 4`), or a GPU name the provider does not use, followed by the
names it does. When
the provider then declines to make the machine, launch fails with the
provider's own words and records no run:

```text
$ uv run etude launch experiment.py --rent gpu
etude: launch 215b6457f928 for experiment/base@0: cannot launch on 'gpu': provider refused: There are no longer any instances available with the requested specifications. Please refresh and try again.; etude queue would wait
```

Nothing was rented and nothing needs cleaning up: `etude machines --all` lists the
refused machine as `unavailable, nothing rented DATE TIME UTC`. Default listings and
`etude ondemands` omit it;
it does not count toward `--max`, and the same run can be launched again at once,
on this on-demand or another. A queued run
keeps the reason in `etude status` and its on-demand is asked again no sooner
than a minute later. Capacity refusals do not count toward the job's `max_attempts`.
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
full reservation increment where required. Insufficient funding blocks `queue`
before source staging. Launch and `--quote` show the same reason, for example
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
span multiple rental windows. On a live rental, a dollar-only run can take a
free slot for as much of the remaining window as its dollars cover, splitting
the cost with the other runs that hold places there. Automatic rentals retire
once the queue drains.

### Sharing a machine

```text
$ uv run etude ondemand add l4x3 --provider runpod --gpu "NVIDIA L4" \
    --vcpus 6 --memory-gb 48 --disk-gb 40 --max 1 --max-usd-per-hour 0.80 --slots 3
$ uv run etude launch sweep.py --rent l4x3 --quote
sweep/base@0  rent NVIDIA L4 with at least 6 vCPUs, 48 GB at $0.72/hour, 3 slots with sweep/base@1, sweep/base@2  planned rental cost $0.30
sweep/base@1  rent NVIDIA L4 with at least 6 vCPUs, 48 GB at $0.72/hour, 3 slots with sweep/base@0, sweep/base@2  planned rental cost $0.30
sweep/base@2  rent NVIDIA L4 with at least 6 vCPUs, 48 GB at $0.72/hour, 3 slots with sweep/base@0, sweep/base@1  planned rental cost $0.30
planned first-wave rental cost: $0.90; nothing rented
job rental budget: $0.90
Rental costs assume deletion on time. Provider delays can exceed the budget; external storage charges are excluded.
$ uv run etude launch sweep.py --rent l4x3
$ uv run etude status
sweep/base@0  base  running, steps 1200, shared by 3 runs, ~$0.09, machine l4x3-41840a01c3b1 (NVIDIA L4 with at least 6 vCPUs, 48 GB), 1 of 3 attempts used
...
```

`--slots N` on `ondemand add` or `pool add` runs up to N runs at once on each
machine (default 1). Runs share the machine's GPUs and CPUs whole; nothing is
partitioned, so pick N for what the job leaves idle. Each run keeps its own
outputs, log, record and delivery.

Runs placed together on a rental each fund only their share of it — split
equally among the runs actually placed there, not the configured `--slots`. In
the example above, three 1-hour seeds with `max_usd=Decimal("0.30")` each share
one $0.72/hour machine (1.25 hours with RunPod's 15-minute startup reserve,
$0.90 total) and all three launch for their full hour. One seed alone on the
same 3-slot on-demand would need all $0.90 and is refused by `launch` and
`--quote` for not covering the rental at `$0.72/hour`. When a full group fits and
another underfunded run waits behind it, the funded group launches for its full
window and the remaining run stays queued. Each quote line gives the placed
run’s share. The first-wave total also includes any extra rental time funded by
runs still waiting.

Each run placed on a rental holds a **place** on the machine until its
attempt's time limit, while at least one run is still active on the machine.
Occupied time is split equally among the runs holding a place then, so a peer
that fails, is cancelled or finishes early never raises what the remaining runs
pay. The trade-off: a run that leaves early keeps paying its share while peers
are still working on the machine, so its dollars in `etude status` keep rising
up to its planned share — including a short run with a loose `max_hours` (such
as an eval beside training). When the last active attempt finishes, all places
end. A later batch starts paying from its own placement.

Use `etude launch` for seeds with `max_hours` whose `max_usd` covers only their
share. See [Several runs on one machine](dev/providers.md#several-runs-on-one-machine)
for window sizing, provider rounding and retries.

## Spending limits

```text
$ uv run etude limit set ppo --max-usd 50
ppo  limited to $50.00; $0.00 committed
$ uv run etude launch ppo.py --rent gpu
ppo: state from s3://YOUR_BUCKET/etude/launch: 0 training runs, 0 eval runs; $0.00 of $50.00 committed
ppo/base@0  new, running
$ uv run etude continue --run ppo/base@0 --until steps=90000
etude: experiment 'ppo' is limited to $50.00: $46.00 committed and this launch asks $6.00. Use `etude limit set ppo --max-usd D` to raise the limit
$ uv run etude limits
ppo  $46.00 of $50.00 committed
last loop: 12 seconds ago
$ uv run etude limit set ppo --max-usd 60
ppo  limited to $60.00; $46.00 committed
$ uv run etude limit unset ppo
ppo  no spending limit
```

`limit set` takes the experiment label. The ceiling covers every run with that
label in one launcher database, including runs recorded before you set it.
Clients sharing an `etude controller` share its limit. Use `etude limits` to read
totals and the last loop time from the database. This read needs no provider
keys or provider calls. A `~` marks an estimated total. `in flight` shows the
committed dollars beyond the spend already attributed.

The Postgres control plane quotes and admits cloud rentals by on-demand. The
experiment's Status tab shows the stored ceiling and the same committed and
in-flight totals, with spend attributed from the hourly ledger.
See [Etude Server control plane](tracking.md#control-plane).

An unfinished paid run commits the greater of its attributed spend and its
job's `max_usd`. A finished run commits its attributed spend. Training,
evaluation, retries, continuations and smoke stages all count. A resume
reserves any increase over the run's current commitment. Owned-only launches
ask for zero dollars. Idle time on hand-rented machines, storage, transfers
and unlabelled runs fall outside the total.

`run`, `status`, `machines` and `limits` show positive costs below one cent.
A live run's estimate can fall when the scheduler learns that its attempt
finished earlier. Idle cleanup after the last active attempt appears in
`etude machines` as part of the rental's cost. RunPod bills count contiguous
hours from the first charged hour. For a deleted rental with an estimate left,
Etude closes the bill on a sweep at least six hours after the later of the
recorded session end and the end of the last published billing hour. That sweep
totals all published hours and clears `~` from `etude machines --all` and
`etude limits`.

The scheduler reserves dollars before source preparation. Admitted runs take
over the reservation. An abandoned preparation expires after five minutes.
If a paid create reply is lost, the launch fails even if an earlier machine
confirmed capacity. The reservation holds until the scheduler confirms
refusal or deletion.

- `etude launch FILE` and `etude queue FILE` consider declarations in order
  and skip each run that would exceed the limit. `etude launch FILE --quote`
  previews the same selection.
- `--resume`, `etude continue` and Python `launch`, `queue` and `quote`
  refuse the whole request. The refusal gives the limit, committed amount
  and command to raise it. It suggests retrying if settling in-flight launches
  could leave enough room. For a refused submission, `etude logs --run RUN`
  shows the reason. `etude launch FILE` labels runs with the file's stem; a
  `Job` or `TrainingJob` passed to Python `launch` counts only with
  `experiment="LABEL"` set, and is otherwise unlabelled.

Lower a ceiling or revise a bill to affect future admissions. A zero ceiling
freezes new commitments. `etude limit unset EXPERIMENT` restores unlimited
admission.

`etude run --gpu` requires a stored spending limit for the experiment label.
`etude limit set` is the only command that writes a ceiling in
`launcher.sqlite`, so shell permission rules can restrict it. A limit across
separate machines, or one an agent sharing the same shell cannot raise, uses
the hosted [Etude Server control plane](tracking.md#control-plane).

## Queue, launch and wait

```text
$ uv run etude queue experiment.py --resume --job base --seed 0 --until updates=4000 --rent gpu
experiment: state from s3://YOUR_BUCKET/etude/launch: 1 training run, 0 eval runs
experiment/base@0  new, queued
$ uv run etude run experiment.py --rent gpu
```

`launch` and `queue` accept the same experiment options (`--job`, `--seed`,
`--resume`, `--until`, `--source`, `--retry-failed`).
They differ only in whether capacity is required right away (`launch`, plus
`--quote`) or may wait in the queue (`queue`).

`--resume` gives one selected run another attempt on the current source; select
`--job` and `--seed` when the file declares several. `--until` requires
`--resume` and raises that run's absolute target. Use `etude run` to attach
and submit eval matches as checkpoints arrive.

On commands that can read a bucket, `--source` takes a bucket URI, a stored
storage name or a path to a runs directory. Names use the selected launcher's
storage records and keep their configured region. Paths are read where the
command runs. If the same argument names a stored bucket and an existing
path, give the bucket URI or an explicit path such as `./results`.
On `launch`, `queue` and configured `run` targets, a bare name must identify a
stored bucket or an existing directory. Local training and offline `check` read
`--source` as a local directory, including bare names such as `runs`.

When `--source` is omitted on `launch` or `queue`, Etude derives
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
| `limit set EXPERIMENT --max-usd D` | Stores or changes an experiment label's spending limit (`0` freezes paid spend). |
| `limit unset EXPERIMENT` | Removes a stored spending limit for an experiment label. |
| `limits` | Reads every stored limit and its committed total from the database. |
| `queue FILE.py` | Records intent and returns ids without waiting for a provider. |
| `launch FILE.py` | Acquires capacity, starts what fits and queues the rest; fails with no runs recorded if none fit. |
| `launch FILE.py --quote` | Plans without submitting or renting. |
| `status`, `machines`, `logs` | Reads retained evidence; prints freshness/incompleteness. |
| `wait` | Advances work until the selected runs finish and the machines rented for them are deleted. |
| `logs --run RUN --follow --timeout SECONDS` | Collects new logs and follows them. |
| `controller`, `controller set`, `unset`, `run`, `upgrade` | Manages the local or SSH controller, runs its scheduling loop and upgrades `launcher.sqlite`. |
| `server run`, `server upgrade`, `server provisioner` | Serves the Postgres-backed Etude Server, applies its migrations, and runs the headless cloud provisioner loop (`$ETUDE_HOME/postgres` locally, or `ETUDE_SERVER_DATABASE_URL`). |
| `machine join [NAME] [--token TOKEN] [--label TAG]` | Joins the Etude Server from a machine you own and sends heartbeats. `--token` exchanges a one-time join token and saves `$ETUDE_HOME/machine.json`. |
| `cancel RUN` | Requests cancellation and cleanup. |
| `fetch RUN FILE DIRECTORY` | Copies one file the run wrote into `DIRECTORY` and verifies its fingerprint. |

Queued work needs a scheduling loop: an attached `etude run`, `etude wait`, a
later scheduling command, or the optional controller loop (`etude controller run`).
An unattended queue does not run itself without one.
`rent NAME --hours H --max-usd D` explicitly rents capacity. Laptop
`etude terminate MACHINE` requires an idle rental until the HTTPS CLI cutover
in Slice 4. Both affect billing.
An idle rental can be terminated while it is still `starting`, even if Etude
could not read its provider details. The hosted Machines page's **Terminate**
button also cancels the rental's unfinished managed runs.

When `wait` returns, each machine rented for its runs reads `deleted` in
`etude machines`, its final logs are collected, and the on-demand's `--max` is
free for the next launch, so `launch; wait; launch; wait` needs nothing in
between. A machine rented by hand with `etude rent` is kept and does not hold
`wait`. A launch issued while a machine is still finishing says which one:
`at its machine limit (finishing: gpu-41840a01c3b1)`; `etude wait` clears it.
`etude wait` and the controller loop check every second after a run or machine
changes state, then back off to every 10 seconds while active state is steady,
so a finished or cancelled run can take up to 10 seconds to notice; an idle
controller loop caps its backoff at 4 seconds so newly queued runs start promptly.

`etude wait` and `etude controller run` also refresh bills at most once an hour
per process. One-shot commands read retained costs. Queued jobs reuse offers
for 60 seconds. Explicit `availability`, `--quote`, `rent` and `launch` fetch
fresh offers. If background polling receives HTTP 429, it pauses for that
provider account for one minute. Repeated refusals double the pause
up to 30 minutes. A successful background request resets it.

## Fetching a run's files

```text
$ uv run etude fetch experiment/base@0 model.json fetched
fetched/model.json
$ uv run etude fetch experiment/base@0 nope.json fetched
etude: run experiment/base@0 has no output 'nope.json'; it has: model.json, summary.json
```

`FILE` names a file the run kept: one its latest attempt wrote to
`ETUDE_OUTPUT_DIR`, or one in `run.out`, by its path below that folder (the
prototype's `coin-20.json`, for example). A name in both is
the attempt's file. Bytes are checked against the SHA256 and length the run
recorded before the file appears in `DIRECTORY`. A wrong name lists up to 20
of the names that exist. A storage failure is one line and exit status 1.

## Inputs and continuation

Declare inputs on the job rather than fetching arbitrary paths from another
host. Fingerprints verify bytes; the producer run enables host relay.
`TrainingJob(start=checkpoint)` transfers its model; `continue --run RUN --until
updates=4000` creates a new run carrying the parent's retained state and absolute
coordinates. An interrupted run retries from its latest complete save.

Use `source RUN` and `runs` for retained provenance and run history.
Run source is a git snapshot, and restarting on edited source is an explicit
resume/continuation decision. The [source reference](dev/launcher.md#a-runs-source-in-git)
explains recovery and retention.

## The controller

```sh
uv run etude controller set me@mini.local
uv run etude controller
uv run etude controller upgrade
```

The launcher belongs to the controller role. Workers run jobs with the base
install, and the shared Postgres server displays live results.

The optional SSH controller keeps the scheduler running independently of this
terminal (start its standing loop on that host with `etude controller run`).
`etude controller set ADDRESS [--startup-seconds SECONDS]` installs
`etude-sdk[controller]` on the host and saves the selection in the existing
`~/.etude/server` file. `etude controller` reports the selected controller, its
`launcher.sqlite` schema status and its last loop time. `etude controller unset`
returns to this computer, and `ETUDE_CONTROLLER_LOCAL=1` bypasses the selection
for one command.

Client calls forward to the selected controller; tracking and reports read the
chosen directory or bucket. `etude run --rent NAME` and `--pool NAME` run
through the selected controller with `--source` (a storage name from the
controller, a bucket URI or a path on this computer). To rent on the controller,
configure an on-demand and use `--rent NAME`.

The controller holds the provider credentials and spending limits. Jobs receive
only scoped grants. Set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` in the
controller's environment so launched workers push live curves, attempt status,
console tails and evaluation blocks to the shared
[Etude Server](tracking.md#etude-server). `run`, `launch`, `queue`, `continue`
and `status RUN` print the `server:` link. Follow its experiment breadcrumb to
compare runs and open the report. Use `etude machines` and `etude limits` on
the controller for machine inventory and billing.

## Upgrading Etude

Commands that add launcher records can create a missing `launcher.sqlite`,
including `limit set`, `storage add`, `provider set`, `ondemand add`,
`pool add`, `machine add`, `controller run`, `launch`, `queue` and `run` with a
launched target. Other commands that operate on existing records require an
existing database. Inspect schema status with `etude controller` and run
`etude controller upgrade` explicitly when installing a newer release against an
existing database (forwarded automatically when a remote SSH controller is
selected).
The live machine inventory adds indexes to the launcher database, and stored
experiment limits add a breaking migration that raises the reader floor so
older clients sharing `launcher.sqlite` cannot admit runs past a stored limit.
Upgrade the controller holding that database and every client that reads or
writes it. For the upgrade from `etude server run` to `etude controller run`,
stop the old loop before upgrading and start the new loop afterward.
Reads never create, migrate or silently select a backup of `launcher.sqlite`,
and ordinary opens never migrate an existing database. Mixed client/worker
releases must meet the release's reader floor. Keep the running controller's
version aligned with its database. The Etude Server's Postgres database is
upgraded separately with `etude server upgrade`.
See [upgrade and migration rules](dev/launcher.md#upgrading-etude) for active
runs and development databases.

## Launching from Python

Import `launch`, `queue`, `status`, `wait`, `logs`, `cancel`, `quote`, `limit`
and `limits` from `etude.launch.client`. They use the same selected controller as
the CLI; `limit` and `limits` are read-only, while setting or unsetting limits
uses `etude limit set`/`unset` or `Scheduler`.
`etude.spec` defines `Job`, `RunRequest`, `Input`, `Variable`, `Until` and runtime
preparation records. Machine configuration records live in `etude.launch.records`.
`etude.storage.Storage` is the tracking transport; the launcher's `Storage` is
its named bucket configuration.

For module ownership and dependencies, use the
[developer reference](dev/launcher.md#layout-and-dependency-rules).

For a bounded wait from Python, call `etude.launch.client.wait(timeout=120)`;
it uses the same 1–10 second backoff by default (`every=None`), or pass a
positive `every=` in seconds for a fixed polling interval. The CLI `etude wait`
waits until its selected runs finish and their rented machines are deleted.
