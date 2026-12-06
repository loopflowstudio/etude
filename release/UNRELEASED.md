# Unreleased

These notes help existing Etude users upgrade their experiments to the next release.

## One-command local Etude Server (`etude server up`)

```sh
uv run --extra server etude server up --join
```

Copy the printed URL and admin key exports into your client shell. Ctrl-C stops
the local server. `up` migrates the selected Postgres database and reuses its
owner-only keys across restarts. `--join` runs queued jobs on this host in pool
`local`.

For an existing database, follow the upgrade and key reissue steps below before
starting `up`, which starts the provisioner automatically. For deployments with
separate Web and provisioner credentials, keep running `etude server upgrade`,
`etude server run` and `etude server provisioner` individually.
See [Etude Server setup](../docs/tracking.md#etude-server).

## Provisioner prunes staged source archives and old transfers

**Deletion starts on the first provisioner pass after upgrade.** The default
transfer window is 720 hours (30 days). An observation expires once it reaches
that age and any associated run has been finished for at least that long.
Unfinished runs keep all their observations. Billing and rental records stay.

Run `etude server upgrade`, reissue keys as described below, then restart every
`etude server run` process before starting the upgraded provisioner. The new
Web code locks a staged archive during admission so a concurrent sweep cannot
remove bytes the run needs.
Set the window at startup, as shown here for 90 days of transfers.

```sh
uv run --extra server etude server provisioner --transfer-retention-hours 2160
```

The provisioner also deletes staged source bytes once no unfinished run
references them. Finished runs keep their digest, and relaunches can reuse
the bucket upload receipt. [Postgres retention](../docs/dev/server.md#postgres-retention)

## Admin, member, and machine issuer key roles

```sh
uv run --extra server etude server upgrade
admin_key="$(uv run --extra server etude server key create --owner alice --role admin)"
member_key="$(uv run --extra server etude server key create --owner bob)"
```

This upgrade revokes all existing issuer keys. Reissue a key for each owner
with queued runs before restarting the provisioner: a queued run whose owner
has no active key fails at dispatch, and `--resume` relaunches it once a key
exists. Rejoin owned machines with fresh join tokens.

Members can launch jobs and cancel or resume their own runs. Admins can
configure the server, set limits and manage any run or machine. Machine keys
are pinned to one host. Browser controls remain available to anyone admitted
by the proxy.

For later rotations, keep the old key active until workers using it finish
delivering evidence. See [Issuer keys](../docs/tracking.md#issuer-keys).

Cancelling a queued run releases its reservation. The experiment card and
Status tab show `cancelled`, and run details show `Cancelled before starting.`

## Cloud rentals join Etude Server over HTTPS

```sh
# Set this on Web and the provisioner. The rental must be able to reach it.
export ETUDE_SERVER_URL="https://etude.example.com"
```

**Before upgrading, let cloud rentals and storage-backed pool sessions finish.**
Their workers poll the retired bucket `inbox.json` for work, stop and finish
requests. An active rental can run to its deadline. Its delivered attempts
remain recoverable from the bucket.

1. Run `uv run --extra server etude server upgrade` before restarting Web and
   the provisioner.
2. Start the upgraded Web server before the join clients so it can acknowledge
   their transfer batches. Upgrade storage-backed pool hosts before assigning
   them more work.

All six cloud providers start `etude machine join --ephemeral` under their
existing deadline guardian. A rental exchanges a single-use session token for
a machine key held in memory. Enrollment retries connection failures and HTTP
5xx through the startup deadline. The provisioner refuses new rentals with a
missing, loopback or non-HTTPS origin. Local runs and same-host pools can still
use loopback.

Owned and rented hosts pull changed outboxes from Web (4 MiB per reply) and
push live job console to Web. S3/R2 still carries packages, bootstrap logs,
sources, outputs, checkpoints and receipts. After a Web outage the provisioner
can recover a deleted rental's delivered exit from its attempt receipt.
`etude worker DIRECTORY` replaces the former `--bootstrap`, `--root` and
`--cleanup` options.

See [Running on machines](../docs/launcher.md),
[Etude Server](../docs/dev/server.md) and
[Provider acquisition](../docs/dev/providers.md).

## Thin HTTP client CLI, joined owned-machine dispatch, and Postgres-only control plane

```sh
# 1. Start Etude Server and its provisioner on this machine
export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
uv run --extra server etude server upgrade
export ETUDE_SERVER_KEY="$(uv run --extra server etude server key create --owner alice --role admin)"
export ETUDE_SERVER_URL="http://127.0.0.1:8765"
uv run --extra server etude server run &
uv run --extra server etude server provisioner &

# 2. Create a pool and enroll this machine (zero SSH)
uv run etude pool add mini --slots 1
join_token="$(uv run --extra server etude server token create --owner alice --machine mac-mini --pool mini)"
ETUDE_SERVER_URL="$ETUDE_SERVER_URL" uv run etude machine join --token "$join_token" --label m4 &

# 3. Launch a committed file that declares training_jobs()
uv run etude limit set demo --max-usd 1.00
uv run etude launch experiment.py --experiment demo --pool mini
uv run etude wait --experiment demo
uv run etude machine off mac-mini
```

To use a separate owned host, point it at the server's HTTPS address instead
of localhost. See [Getting started](../docs/getting-started.md#run-on-an-owned-machine-or-rented-gpu)
for an example declaration.

Remote and pool CLI commands (`launch`, `run --pool/--rent/--gpu`,
`status`, `runs`, `wait`, `cancel`, `logs`, `machines`, `machine off|on`,
`terminate`, `limits`, `limit set|unset`, `pools`, `pool add|on|off|startup`,
`ondemands`, `ondemand add|max|startup|image`, `providers`, `provider set`,
`storages`, `storage add`, `default`, `rent`, `availability`, `usage`,
`source`, `fetch`) are now stateless `ControlGrant`-authenticated HTTP calls
to `ETUDE_SERVER_URL`. Standalone local commands (`check`, `smoke`, `train`,
`eval`, `report`, `guide`) work with zero server and zero database.

- **Outbound pull-dispatch for owned machines (zero SSH).** Create a pool with
  `etude pool add NAME [--slots N] [--storage STORAGE]`, mint a one-time token
  with `etude server token create --owner OWNER --pool NAME [--machine HOST]`,
  and exchange it once on the host with
  `ETUDE_SERVER_URL=... etude machine join --token TOKEN [--label TAG]`.
  Joined hosts poll outbound over HTTPS (`PUT /api/machines/{name}` every 5 s
  with a saved membership), run jobs in separate `etude worker` child
  processes with `ETUDE_SERVER_*` stripped, stream live console/metrics/inline
  eval Parquet to Etude Server, and report their real exit on the next
  heartbeat after a server outage. Move a machine to another pool with a token
  issued using `--machine NAME --pool NEW_POOL`. Rejoining revokes the prior
  keys for that name. Use `etude machine off NAME` and `etude machine on NAME`
  (or **Off**/**On** on `/machines`) to stop or restore new placement on a
  joined machine.
  In a pool without storage, checkpoints stay on the machine that trained
  them: `etude pools` says so, and a launch from elsewhere names the runs it
  cannot evaluate. Give the pool storage, or launch on that machine with
  `--source "$ETUDE_HOME/machine/track"`.
- **One scheduler for pools and rentals.** `etude server provisioner` drives
  both owned pools and cloud on-demands (placing free joined machines before
  renting). Every read command (`status`, `runs`, `logs`, `machines`, `limits`,
  `availability`, `usage`, `pools`, `ondemands`, `providers`, `storages`) is
  one HTTP request to Etude Server with no provider or bucket calls behind it.
  This includes logs for a whole experiment or job. Reads show the snapshot
  time or when their retained evidence was last observed.
  `etude availability` reads the cached offer refreshed by the provisioner;
  `etude fetch` asks the server where the latest attempt delivered its files
  and reads and verifies the named file using your laptop's own S3/R2
  credentials (pools without storage report the machine instead).
- **Restore across buckets.** A joined worker with storage can resume state or
  fetch verified inputs from a run in another provisioner-managed bucket.
  Runs with files only on a joined host wait for that host.
- **Joined job logs without a bucket.** `etude logs --run ADDRESS --job-only
  --follow` streams the console Etude Server retained and exits after receiving
  the job's final output and settlement. Startup and worker logs stay on the
  host in pools without storage.
- **One submission command.** `etude launch FILE` queues work and returns
  without waiting for placement. The provisioner records its settlement in
  Postgres, so the run page and `etude status` stay current even if Web was
  down when that attempt ended.
- **Wait for rental cleanup over HTTP.** `etude wait --timeout SECONDS`
  bounds the wait for runs and pending shutdowns without cancelling work.
  It reports an unreachable server once and keeps waiting through a restart.
  Attached `etude run` reports why the provisioner left work queued.
- **Removed dual-controller stack.** `launcher.sqlite`, `etude controller`
  (`show`, `set`, `unset`, `run`, `upgrade`), `etude machine add`,
  `etude push run` / `etude.push_run`, `etude.launch.database`, SSH host
  launching, `DirectoryJournal`, and the `etude-sdk[controller]` extra are
  removed. Only base `etude-sdk` and `etude-sdk[server]` (which now includes
  Google Colab's `websockets` dependency) remain. When `ETUDE_SERVER_URL` is
  unset, remote commands point to `etude server up` and name the URL and key
  variables to set.

### Upgrade

| Before | Now |
| --- | --- |
| `etude-sdk[controller]` | `etude-sdk[server]` (includes Google Colab) |
| `etude controller`, `controller set`, `unset`, `run`, `upgrade` | `etude server upgrade`, `etude server run`, `etude server provisioner`, and `ETUDE_SERVER_URL` + `ETUDE_SERVER_KEY` |
| `etude machine add NAME user@host --pool POOL` | `etude pool add POOL`, `etude server token create --pool POOL`, and `etude machine join --token TOKEN` |
| `etude availability NAME --timeout 30` | `etude availability NAME` (one cached read from Etude Server) |
| `etude.launch.database` (`Database`, `inspect`, `upgrade`) | removed; Postgres migrations run via `etude server upgrade` |
| `etude queue FILE`, `etude.launch.client.queue` | `etude launch FILE`, `etude.launch.client.launch` |
| `etude push run`, `etude.push_run` | removed (`etude push experiment` remains for report declarations) |

See [Running on machines](../docs/launcher.md) and
[Etude Server](../docs/dev/server.md).

## Single-file report export and live server reports

```sh
uv run etude report examples/prototype.py --open

# Update the live report on a configured server
uv run etude push experiment examples/prototype.py
```

`etude report` exports one self-contained HTML file to `SOURCE/reports/NAME.html`
for a directory source or `./reports/NAME.html` for a bucket. For live reports,
use the [Etude Server](../docs/tracking.md#etude-server). This release removes
folder reports, `index.html` generation, `--watch` and the `~/.etude/pages/` cache.

`etude run` finishes with the server report link or a command to export the
report. `etude smoke` checks report rendering in memory.

## Open-invite ladders, external entrants, public server mode, and checkpoint publishing

```python
import etude
from etude.artifacts import PinnedArtifact
from etude.eval.ladder import drain_ladder
from etude.eval.records import (
    AdaptivePairing,
    Entrant,
    EntrantMetadata,
    Ladder,
    Panel,
    Qualifying,
    ResourceLimits,
    UvRuntime,
)
from etude.eval.sandbox import open_entrants
from etude.publish import publish_checkpoint
from etude.report import BradleyTerry, Leaderboard, Report
```

```sh
# Publish a milestone checkpoint to Hugging Face Hub and get a commit-pinned artifact
uv run etude publish checkpoint weights.safetensors --to hf://org/repo/v4.safetensors --json

# Run a read-only public research portal behind a CDN (no /machines, console tails, or POST rebuilds)
uv run --extra server etude server run --public
```

- **Sandboxed external entrants (`Entrant`).** Seat external Python or container
  entrants alongside checkpoints and code baselines using `UvRuntime` or
  `ContainerRuntime` (`--network=none --read-only`), pinned `hf://owner/repo@rev/path`
  weights verified in `etude.cache`, and length-prefixed Unix-socket RPC via
  `open_entrants(match)`. Entrant identities hash only execution inputs, never
  display metadata or mirror URLs.
- **Open-invite ladders (`Ladder`, `Qualifying`, `Panel`, `Leaderboard`).**
  Declare public, semi-private, or committed private panels with `Panel`,
  qualifying gates with `Qualifying`, and anchor-first / Swiss adaptive pairing
  with `AdaptivePairing`. Drain pending work explicitly via `drain_ladder(...)`
  (zero automated compute spend), compute seat-aware regularized Bradley-Terry
  Elo ratings with whole-block bootstrap 95% intervals via `fit_bradley_terry`,
  and render them in reports with `Leaderboard(tournament=..., rating=BradleyTerry(...))`
  or CLI `etude ladder standings` and `etude entrant verify`.
- **Read-only `--public` Etude Server and public JSON API.** `etude server run --public`
  (or `ETUDE_SERVER_PUBLIC=1`) runs a strict read-only frontend serving CDN-cacheable
  `GET` views and JSON at `GET /api/public/v1/experiments` and
  `GET /api/public/v1/experiments/<name>/leaderboard` strictly from committed Postgres
  snapshots (and private servers never expose `/api/public/v1/*` or CORS headers).
  It hides `/machines`, machine hostnames, raw console tails, configs, and file lists,
  refuses browser `POST` rebuilds/controls with `403`, refuses all write/join/source/operator
  routes with `404`, and never triggers synchronous DuckDB rebuilds on anonymous `GET`s.
- **Outbound machine telemetry.** `etude machine join` samples optional CPU load,
  RAM, and GPU/VRAM utilization (`Telemetry`) at most once every 30 s (1 s probe cap,
  reusing startup total RAM) on outbound `MachineHeartbeat` updates, stored via the
  additive `machine_telemetry` Postgres migration and shown on private `/machines`
  without opening any inbound metrics port.
- **Checkpoint publishing (`publish_checkpoint`, `etude publish checkpoint`).**
  Uploads immutable weights (plus optional `.etude.json` provenance cards) to
  `hf://` (regular or LFS Hub Commit API over TLS 1.3), `r2://`, `s3://`, or
  `file://`, returning a commit-pinned `PinnedArtifact`.

## Unified TLS 1.3 S3/R2 storage without boto3

```sh
# S3 and R2 bucket access now work in the base install (no boto3)
uv add etude-sdk
uv run etude sync --directory ~/.etude/track --to s3://YOUR_BUCKET/runs
uv run etude report experiment.py --source s3://YOUR_BUCKET/runs --open
```

```python
from etude.storage import S3Storage, storage_from_uri

store = storage_from_uri("r2://YOUR_BUCKET/runs")
same = S3Storage("YOUR_BUCKET", "runs", provider="r2")
```

Tracking, reports and launching now use the same signed bucket requests. S3, R2
and Etude's AWS STS requests require TLS 1.3 and a trusted certificate. The
base install includes bucket access and the thin HTTP CLI; install
`etude-sdk[server]` for Etude Server and the provisioner (including Google
Colab). The boto3, botocore and s3transfer dependencies are gone.

- **AWS credentials.** S3 and EC2 read environment keys, static profile keys,
  `credential_process` and EC2 IMDSv2 directly. SSO, role and web-identity
  credentials require AWS CLI v2. See [credential precedence and profile
  settings](../docs/tracking.md#storage).
- **R2 credentials.** Set `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and
  `R2_SECRET_ACCESS_KEY`. Launcher grants also need `R2_API_TOKEN`.
- **Endpoints and cache.** Dotted S3 buckets use the regional host with the
  bucket name in the path. Their first read after upgrade uses the new cache
  locator. Custom endpoints set by `AWS_ENDPOINT_URL` or
  `AWS_ENDPOINT_URL_S3` are refused.
- **Timeouts and retries.** `ETUDE_STORAGE_TIMEOUT_SECONDS`,
  `ETUDE_STORAGE_BYTES_PER_SECOND` and the caller's deadline apply to
  bucket requests. Reads and repeatable uploads make up to three attempts
  on transient failures. `AWS_MAX_ATTEMPTS` no longer applies. An upload
  can outlive `finish()` without holding Python open. See [storage outages
  and recovery](../docs/dev/tracking.md#storage-outages-and-recovery).
- **Python migration.** Replace `S3Storage(client=...)` with a bucket URI or
  bucket name as shown above.

## TLS 1.3 floor, Ubuntu 26.04 stock image and SSH hardening

```sh
# Jobs that relied on PyTorch preinstalled in the old stock image can pin one:
uv run etude ondemand image gpu runpod/pytorch@sha256:4d1721e62b56d345c83b4fd6090664be6daf9312caab5b2e76f23d8231941851

# Use an Ed25519 or ECDSA public key for Lium:
export LIUM_SSH_PUBLIC_KEY="$(cat ~/.ssh/id_ed25519.pub)"
```

- **Stock image moved to Ubuntu 26.04 without PyTorch.** Rented machines now
  default to `runpod/base:2.1.1-ubuntu2604`
  (`runpod/base@sha256:7cbb0a41a8c4271a9d54dbe31753535d898fec864ec0523faa968a9807018bac`:
  Ubuntu 26.04, Python 3.12, `uv`, OpenSSL 3.5 and OpenSSH 10.2), replacing
  `runpod/pytorch`. Typed jobs continue to install their dependencies from
  `pyproject.toml`/`uv.lock`; jobs that relied on preinstalled system PyTorch
  via `Runtime(python=...)` or shell commands must declare PyTorch in their
  project or pin the previous image as shown above. It still meets the TLS
  1.3 floor; its OpenSSL 3.0 lacks only the hybrid key-exchange group.
- **TLS 1.3 required for rental and storage traffic.** Provider APIs, all S3/R2
  storage (tracking, reports, sync, launcher, workers and guardians), Etude's
  AWS STS calls, log publication, Colab WebSockets and EC2/Lambda host `curl`
  calls require TLS 1.3. Vast now
  connects to `https://cloud.vast.ai/` for TLS 1.3 support. OpenSSL 3.5 offers
  the hybrid group `X25519MLKEM768` by default. The group the TLS handshake
  selects depends on what both peers support and prefer.
- **Signed storage links and grants end with the rental.** They expire by
  the rental deadline. Download links
  previously lasted a fixed 13 hours. EC2's host boot link expires earlier
  when the startup window is shorter.
  Let rentals configured with `--delivery-seconds` finish before upgrading.
  Work added to those rentals after the upgrade can lose storage access when
  the delivery window begins.
- **SSH hardening.** RunPod serves only the Ed25519 host key, including on
  custom images that configure additional host keys. Lium refuses
  `ssh-rsa` keys in `LIUM_SSH_PUBLIC_KEY` before writing session intent. SSH
  key-exchange preference stays with OpenSSH defaults (OpenSSH 10.2 in the
  stock image prefers hybrid post-quantum key exchange).

See [rental startup and bucket retention](../docs/dev/providers.md#rental-startup).

## Scenario scorecards

Seat each checkpoint or code baseline against a scripted opponent in an
`etude.Benchmark`. Attach an `etude.Scenarios` record to the environment
with the versioned item names and categories. Etude validates rows against
the record and supplies seat 0 and the declared category.
[Scenarios](../docs/evaluation.md#scenarios)

Add `etude.report.Scorecard(details=("reason",))` to rank jobs at their latest
checkpoint that every seed scored, alongside code baselines. Unfold a job for
its checkpoint history, or open a cell for the expected items, scores and
details from the declared scenario table.
[Scenario scorecards](../docs/tracking.md#scenario-scorecards)

## Direct Lium launches, boot progress and one startup allowance

```text
$ uv run etude availability lium-4090 --timeout 30
lium-4090  RTX 4090 with at least 23 vCPUs, 111 GB at $0.46/hour (ceiling $0.80)  available  0 of 1 in use  rentable now  asked 2026-12-03 01:35:39 UTC
$ uv run etude launch examples/prototype.py --rent lium-4090 --quote
prototype/prototype@0  rent RTX 4090 with at least 23 vCPUs, 111 GB at $0.46/hour  planned rental cost $0.46
planned first-wave rental cost: $0.46; nothing rented
job rental budget: $0.60
Rental costs assume deletion on time. Provider delays can exceed the budget; external storage charges are excluded.
$ uv run etude launch examples/prototype.py --rent lium-4090
$ uv run etude wait
prototype/prototype@0  prototype@0  done: succeeded, updates 20, ~$0.05, machine lium-4090-49ec83af8749 (RTX 4090 with at least 23 vCPUs, 111 GB), 1 of 1 attempts used
```

The live run above used an on-demand configured with `--data-center US` and
a QA copy of the prototype with one attempt and a $0.60 job budget.
Two unpinned runs selected the same node and reached their rental deadlines
before boot. Etude confirmed deletion in both cases.

- **Lium quotes handle uncapped-disk nodes and name bad fields.** Nodes whose
  allocation quote returns `null` for `local_volume_gb` and `storage_gb` are
  now admitted when the node's free disk scaled by its allocation share meets
  `--disk-gb`, instead of aborting availability. Lium quotes matching nodes
  cheapest-first and stops at the first fit. Truly malformed replies raise
  `ProviderUnavailable` naming the offending field paths (such as
  `Lium reply is missing valid required fields: allocation.local_volume_gb`)
  without echoing raw provider values.
- **One startup allowance (`OnDemand.setup_seconds` removed).**
  `etude ondemand startup NAME --seconds SECONDS` sets both the reserve added to
  the job's paid window and the cutoff for an unstarted machine. With no
  setting, the reserve defaults to 30 minutes on Lium and 15 minutes on other
  providers. An unstarted machine then follows its rental deadline. With the
  reserve, a 40-minute Lium job needs two hours of `max_usd` headroom. Lium
  bills by the second. Python callers can replace `setup_seconds` with
  `startup_seconds` to set the reserve and cutoff together.
- **Lium boot progress.** `etude logs --run RUN` shows Lium's startup phase
  when available, one line per phase.
- **Per-session SSH host trust for ephemeral Lium pods.** Lium bootstrap always
  connects with `StrictHostKeyChecking=accept-new` against a private
  per-session `known_hosts` file under the session directory. Bootstrap opens a
  fresh SSH connection with agent forwarding disabled and retains sanitized
  `ssh` stderr on failure.

See [Lium](../docs/dev/providers.md#lium) and
[Startup allowance](../docs/dev/launcher.md#startup-allowance).

## Settled RunPod bills and quieter provider polling

```text
$ uv run etude machines --all
l4-41840a01c3b1  l4  deleted, NVIDIA L4 with at least 6 vCPUs, 48 GB, rented, ended 2026-12-02 09:04 UTC, $0.1400 billed
```

RunPod billing uses the pod ID and timestamps in Postgres, saving a storage
read per request. Coverage starts at the first charged hour and stops at a gap.
For a deleted rental still marked `~`, Etude totals all published charges once
six hours have passed since both the recorded end and the last billed hour.
The rental then shows its final cost and polling stops.

`etude server provisioner` refreshes bills at most hourly per process and
refreshes cached offers once they are at least 60 seconds old. One-shot CLI
reads (`status`, `availability`, `cancel`) use retained server state. A
background HTTP 429 pauses offers and billing for that provider account for one
minute, doubling on repeated refusals up to 30 minutes.

See [Launch and wait](../docs/launcher.md#launch-and-wait) and
[Limits](../docs/limits.md).

## Overlapping tournaments and report pooling

```python
from decimal import Decimal

import etude


def against_control(name: str) -> etude.Benchmark:
    return etude.Benchmark(
        name=name,
        environment=etude.environment(play),
        seatings=(
            etude.Seating(
                name="vs-control",
                players=(etude.CheckpointSlot(), etude.Code(name="control")),
                games=12,
            ),
        ),
    )


def eval_jobs(state: etude.ExperimentState) -> tuple[etude.EvalJob, ...]:
    return tuple(
        etude.EvalJob(
            tournament=against_control(name),
            play=play,
            checkpoints=state.checkpoints,
            max_hours=0.5,
            max_usd=Decimal("9.00"),
        )
        for name in ("equal-time", "equal-updates")
    )
```

With one new checkpoint, `equal-time` takes the 12 matches shared by both
tournaments. After submitting the launch, the same pass records
`equal-updates` and prints this status line.

```text
eval equal-updates: 0 new, 12 running, 0 failed, recorded
```

- **Overlapping tournaments are recorded.** Archived reports include the
  tournament record, shared results and failures. Stopped allocations leave
  matches unplayed and keep their `--retry-failed` guidance.
- **Pooled multi-opponent seated points (value change).** A seated `Curve`
  previously averaged per-opponent values across environments. Each point now
  pools its matches in the newest environment that has results, so opponents
  with unequal game counts can change the value. The value and 95% interval
  match `compare` over those matches. The interval requires two matches, and
  the tooltip shows `pooled over N` for multiple opponents.
- **Declared seatings and tags.** Panels recognize seatings and tags from
  `eval_jobs(state)` or storage before any matches are scheduled. The Matches
  control offers those tags immediately. Each panel groups its undeclared
  seating names into one note. [Reports](../docs/tracking.md#reports)

## One streaming command: `etude run`

```sh
uv run etude run examples/prototype.py

export ETUDE_STORAGE=s3://YOUR_BUCKET/etude/demo
uv run etude run experiment.py --gpu L4 --quote
uv run etude limit set experiment --max-usd 2
uv run etude run experiment.py --gpu L4
```

`etude run FILE.py` trains every available stage and evaluates saved
checkpoints. Local training needs only a records directory. On a
rental, Etude streams job output, queues evals as checkpoints arrive and
waits for confirmed machine deletion. Repeat the command to follow active
work or finish remaining matches.

- **Renting.** Set the experiment ceiling with `etude limit set`. With
  `--gpu NAME`, Etude checks providers with credentials in the environment,
  chooses the cheapest available offer and saves its configuration.
  `ETUDE_STORAGE` supplies the delivery bucket for automatic rentals.
  Existing targets work with `--rent NAME` and `--pool NAME`.
- **Records.** Bucket-backed commands accept stored storage names and use the
  region configured on the selected launcher. Local training and `check`
  interpret `--source` as a directory. Launched targets reject unknown bare
  names before admitting work.
- **Recovery.** Repeat `run` after a saved local stop. Use the printed
  `run --resume` command to retry failed or interrupted training and finish
  the experiment. With `--resume`, select a run with `--job` and `--seed`
  and extend its absolute target with `--until`. An attached `run --resume`
  streams the new attempts. `--detach` and `--timeout` print a reattachment
  command when work remains. On a launched target, Ctrl-C cancels runs
  submitted by the current invocation and waits for cleanup.
- **Training options.** `etude run FILE --help` shows the file's own flags,
  including authored `config`, `seconds` or `json` options.
- **Watching an experiment.** Use `etude run` to stream progress and submit
  eval passes as checkpoints land. The `--watch` flag was removed.
- **Spend.** Positive sub-cent costs stay visible in run, machine and limit
  output when a late finish revises the running estimate.
The prototype includes the update count in checkpoint filenames so an extended
run keeps its earlier checkpoints. The getting-started guide shows the
declarations and budgets to add before running it on a rental.

The launcher guide covers GPU names, placement, exit codes and recovery.
[Running an experiment](../docs/launcher.md#running-an-experiment)

## Short evaluation declarations

`import etude` gives access to the common author API. A benchmark against a
baseline can now declare its opponent and game count directly.

```python
import etude


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(
        play=play,
        checkpoints=state.checkpoints,
        vs=etude.Code(name="fair"),
        games=8,
        max_hours=0.01,
    )
```

`vs=etude.CheckpointSlot()` creates a seating named `self`. Keep an explicit
`tournament=` for custom seating names or a custom game environment.
Use `etude.environment(play)` to keep the short benchmark's environment when
expanding it to an explicit `Benchmark`.
Use `environment=` on the job to set process variables.

## Imperative `Experiment` and `Arena` API removed

`etude.Experiment`, `etude.Arena`, `etude.MatchScore`, and
`etude.reconciler.inline` are removed, along with `examples/curriculum.py`.

- **Training.** Declare training in an experiment file (`train(config)` or
  `training_jobs()`) and run it with `etude train`, `etude run`, or
  `etude launch`. `TrainingJob` accepts `start=` and named
  `parents={"teacher": checkpoint}` checkpoints, read via `run.input(role)`.
- **Script-driven evaluation.** Replace `Arena.score` with `evaluating(...)`
  from `etude.eval.tournament` — `run.play` and `run.play_batch` return
  `played` and `skipped` counts in place of `MatchScore`. Query results with
  `etude.statsdb(NAME)` and `etude.compare`. Export the default report with
  `etude report --experiment NAME`. Reports
  still include stored matches outside tournaments. With `checkpoint=` or
  `enter=`, pass `resume=True` to reuse matches in the same run. Batch
  benchmarks with `checkpoints=` also reuse deliveries from other runs in
  the environment.
  See [Owning the loop](../docs/evaluation.md#owning-the-loop).
- **Author exports.** `etude.TrainingRunSummary`, `etude.Environment`,
  `etude.Composition` and `etude.Seat` are available from `import etude`.

**Checkpoint return type change.** `run.checkpoint(...)` returns a
`CheckpointRecord` that can be passed to `run.tag` or seated in a tournament.
Replace `ref.uri` with `ref.artifact.uri` to read the byte location. The
returned URI points to the local copy when available. Check for `None` when
recording can fail in non-strict mode.

Ctrl-C during `etude eval` now exits 75 and keeps completed matches available
on the next run.

An experiment file declares training with `training_jobs()`, evaluation with
`eval_jobs(state)` and optional report panels with `report()`. Return every
job that should have run by now. Local training can call `train(config)`
directly through `etude train FILE`.

```python
import etude


def training_jobs() -> etude.TrainingJob[TrainConfig]:
    return etude.TrainingJob(
        name="base", train=train, config=TrainConfig(), seeds=(0, 1, 2), max_hours=2
    )


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    return etude.EvalJob(play=play, tournament=ladder, checkpoints=state.checkpoints, max_hours=1)
```

`etude train FILE` and `etude eval FILE` do the work on this computer.
`etude launch FILE` reads both declarations and queues missing work,
printing a decision for every declared run and tournament. Running it again
submits only what is new.

Eval-only files can seat checkpoints from any experiment, in benchmark
`checkpoints=` or round-robin `enter=`. Local evals fetch and verify their
checkpoint inputs too; local eval inherits this computer's environment. Eval-only
files smoke their declared evals and report against outside checkpoints. Different
artifacts under one checkpoint key are refused, including delivered matches.
Unselected local training passes report existing runs and train new stages with
their verified inputs and environment. Typed jobs select project dependency
extras with `extras=("cuda",)`; remove command rewrites and `UV_NO_SYNC=1`.
A failed launched eval holds only its undelivered
matches: the pass hands down unaffected work and prints all decisions before
returning `launched_pass_failed`. `--quote` reports the hold without failing.

Launching has four ownership boundaries: the **reconciler**
makes that pass over an experiment file, the **scheduler** queues runs and
starts each on a machine with room, the **provisioner** rents and terminates
machines, and the **worker** executes delivered packets independently of
placement. Limits sit on a job, on a pool or on-demand, and on the experiment;
cohorts, which sat between, are removed.

### Upgrade

| Before | Now |
| --- | --- |
| `etude.declarations.read_job_file` | `etude.reconciler.declarations.read_training_jobs` |
| `def runs(...)` | `def training_jobs(...)` |
| `def eval(state)` | `def eval_jobs(state)` |
| `training(train, config=c, ...)` | `TrainingJob(name="...", train=train, config=c, ...)`; `name` is required |
| `evaluation(benchmark, play=play, ...)` | `EvalJob(play=play, tournament=benchmark, ...)` |
| `evaluation(arena, config=c, play=play, ...)` | `EvalJob(play=play, tournament=arena(c), ...)` |
| a standalone `evaluation(...)` returned beside training jobs | an `EvalJob` returned from `eval_jobs(state)` |
| `Job(command=...)` returned from the file | `launch` from `etude.launch.client`, or a typed job |
| `etude eval FILE --pool P`, `--rent R`, `--queue` | `etude launch FILE --pool P --rent R` |
| `etude eval FILE --rent R --smoke` | `etude launch FILE --rent R --smoke` |
| `--cohort NAME`, `--parallel N` | removed; room is the pool's machines, the on-demand's `--max` and `--slots` |
| `launch_cohort(name, runs, ...)`, `queue_cohort(name, runs, ...)` | `launch(runs, ...)` returns a tuple of run addresses |
| `etude status COHORT`, `wait`, `cancel`, `logs --cohort` | `--experiment E`, `--job J`, or run addresses |
| `etude continue --run COHORT --cohort NEXT` | `etude continue --run RUN`, one run at a time |
| `ETUDE_COHORT`, `track(cohort=...)` | removed |
| `etude launch/queue FILE --max-usd D` | `etude limit set EXPERIMENT --max-usd D` (stored in Postgres on Etude Server) |
| `etude database status`, `etude database upgrade` | `etude server upgrade` |

- **Old names are refused, not aliased.** Every command that reads the file
  stops at an old declaration whose replacement is absent, before anything
  runs or is stored: `job.py: rename runs() to training_jobs()`,
  `job.py: rename eval() to eval_jobs()`. `from etude.jobs import training`
  is an `ImportError`. Update Python calls such as `capacity.runs(hidden=512)`
  too. If both an old and a new declaration exist, only the new one is used.
- **Each declaration returns its own kind.** `training_jobs` returns
  `TrainingJob`s and `eval_jobs` returns `EvalJob`s; anything else is refused
  naming the declaration and its type. A command job is launched from Python.
- **Jobs are named where they are written.** An unnamed `TrainingJob` is
  refused; the file's stem no longer names a sole job. An `EvalJob` is named
  by its tournament.
- **Addresses are always `EXPERIMENT/JOB@SEED`.** A sole job or seed is no
  longer left out, so adding one never renames a run. Stored runs keep their
  addresses and need no conversion: a run stored as `ppo` or `ppo@1` is
  recognised by the job name and seed it recorded, so name the job as it was
  named (`name="ppo"` for a job the file's stem named) and it is not trained
  again. A plain `train(config)` file trained with `etude train` is still
  addressed `EXPERIMENT`.
- **`etude eval` only plays here.** Renting and queueing evals moved to
  `etude launch`, which takes `--source` and
  `--retry-failed`. Without `--source` they read state where the target's
  machines deliver.
- **`training_jobs` may take `state`**, and `ExperimentState.eval_runs` lists
  the experiment's eval runs beside `runs`. A parameter named `state` is no
  longer a launch flag.
- **Cohorts are gone.** A launch queues its runs. The provisioner places them
  as room appears, up to the on-demand's `--max` machines. Select several
  runs with `--experiment` and `--job`.
- **Experiment spending limits live in Postgres on Etude Server.** Set a
  label's ceiling once with `etude limit set EXPERIMENT --max-usd D`, list
  limits with `etude limits`, and remove one with `etude limit unset
  EXPERIMENT`. The limit holds across every launch under that label on the same
  server (`launch`, `continue`, `--resume`, `--quote`, and Python
  `launch`/`quote`), including runs recorded before the limit was set.
  Unfinished runs with a rental target commit `max(spent, max_usd)`. Finished
  runs and runs on owned pools count any attributed rental spend. Owned-pool
  launches ask for `$0`, and `--max-usd 0` freezes new paid commitments.
  `--max-usd` is removed from `etude launch FILE` and is
  refused with a hint to run `etude limit set`.
- **`~/.etude/experiments/launched.json` is gone.** In-flight eval matches
  are read from the server's run records; delete the file.

Unchanged: `Job.runs(...)`, `ExperimentState.runs`, the `etude runs` command,
`report()`, typed flags on `training_jobs`, a job's command and
identity, and everything already stored.

## Eval as two synchronous functions on a routed worker pool

```python
from collections.abc import Sequence

import etude


def play_batch(matches: Sequence[etude.Match[Deal]], emit: etude.Emit[Deal]) -> None:
    # Persistent eval worker: keep models and vectorized engine warm in module state.
    for match, outcome in run_homogeneous(matches):
        emit(match, outcome)


def play(match: etude.Match[Rules]) -> etude.Tables:
    # Simple one-match eval: load checkpoints from match.players, restore wrappers with etude.restore().
    ...


def eval_jobs(state: etude.ExperimentState) -> list[etude.EvalJob]:
    ...
    return [
        etude.EvalJob(play_batch=play_batch, tournament=ladder, checkpoints=rated, max_hours=1),
        etude.EvalJob(play_batch=play_batch, tournament=gauntlet, checkpoints=large, max_hours=1),
    ]
```

```text
$ etude launch capacity.py --rent l4
...
eval ladder: 48 new, 0 running, 0 failed, running capacity/evals-1a2b3c4d5e6f
eval gauntlet: 24 new, 0 running, 0 failed, running capacity/evals-1a2b3c4d5e6f
```

A pass hands down compatible eval jobs as one run on one machine. Etude spawns a
persistent pool of `K` eval workers (`2` on Metal, `max(1, min(4, cpus // 3))`
on CUDA, `available_cpus()` on CPU and for code-only groups, capped by pending
matches and host memory; override with `workers=N` or `ETUDE_EVAL_WORKERS`) and
routes homogeneous buckets of matches sharing the same function, environment and
checkpoint set to workers with the fewest cold checkpoint loads. Your code owns
model loading, device placement, batching and sampling inside each worker.
Etude stages outcomes as they arrive and delivers packed blocks after five
minutes or 256 MiB of blobs, and on failure, finish or `SIGTERM`.

Cross-process inference serving (`Agents`, `Forward`, `ModelForward`,
`ForwardError`, `MatchStream`, `async def play`, `play_many`, the shared agent
process, forward transports, import probes and `artifacts/agents/` reports) is
removed. See [Evaluation](../docs/evaluation.md).

### Upgrade from 0.5.0

| Before (0.5.0) | Now |
| --- | --- |
| `async def play(match, agents)` | `def play(match: Match[Rules]) -> Tables` |
| `async def play_many(matches: MatchStream[Deal])` | `def play_batch(matches: Sequence[Match[Deal]], emit: Emit[Deal]) -> None` |
| `EvalJob(..., play_many=..., agents=Agents(load=..., build=...))` | `EvalJob(..., play_batch=play_batch)` (or `play=play`, optional `workers=N`) |
| `EvalRun.play_many(...)` | `EvalRun.play_batch(play_batch, workers=None)` |
| `Agents(build=build)` reconstructing wrappers | `restore(player)` from `etude.eval.records` inside `play`/`play_batch` |
| `ForwardError`, `ModelForward`, `Forward` from `etude.eval.agents` | removed; own model loading and inference errors in your eval module |
| `MatchStream` from `etude.eval.game` | `Emit` from `etude.eval.result` |

- **Synchronous functions only.** `async def play`, `play_many=`, and `agents=`
  are refused by `etude check` and at declaration time with a fix line showing
  the new signature.
- **Load checkpoints from `match.players` and cache in module state.** Every
  checkpoint leaf arrives with its verified local `checkpoint.path`. Call
  `restore(player)` to reconstruct composed frozen Pydantic records. Etude sets
  `ETUDE_EVAL_WORKERS`, `ETUDE_EVAL_WORKER_INDEX`, `ETUDE_EVAL_DEVICE`,
  `ETUDE_EVAL_CPUS`, `ETUDE_EVAL_HOST_MEMORY_MB`, `ETUDE_SCRATCH_DIR`, `TMPDIR`
  and BLAS thread limits (`1` on Metal/CUDA, `cpus // K` on CPU) before
  importing your module.
- **Optional `workers=N` override.** Omit `workers` to share one machine-wide
  pool across compatible eval jobs; setting `workers=N` groups only with jobs
  that set the same value.
- **Stored 0.5.0 results stay readable and are not replayed.** Historical
  queued launcher records strip retired `agents` and `streaming` fields on
  decode; queued 0.5.0 jobs naming `async def play` or `play_many` fail at
  worker startup (`eval_startup_failed`) with the new signature.
- **Failure and retry semantics.** `emit(match, exc)` or an ordinary exception
  from `play` fails one match (`retry=False`). An uncaught exception escaping
  `play_batch` or returning with un-emitted matches fails those un-emitted
  matches and recycles the worker while later waves continue. A crashed worker
  preserves every already-emitted match and marks only its un-emitted matches
  `retry=True`. Raising or emitting `RetryRequested` interrupts the group and
  marks unfinished matches `retry=True`.
- **Guard Python scripts that play.** Keep `run.play(...)` and
  `run.play_batch(...)` under `if __name__ == "__main__":`; eval workers run
  in fresh spawned processes.
- **A launched eval run is `EXPERIMENT/evals-DIGEST`** with summed `max_hours`
  and `max_usd` across grouped jobs, and each tournament's tables live beneath
  that folder. `--min-eval-hours` and `etude.jobs.with_matches` are removed.

Checkpoint seats play directly: `CheckpointSlot()` replaces a bare inference
seat; relative seats take no `inference=`. Author records wrap seats to describe
search or other composition. `compose(record)` preserves the wrapper type and
fields in identity, replacing every leaf with its resolved checkpoint key, and
names the player by them, such as `game:Sampled(over=small, temperature=0.5)`.
Qualified type names distinguish wrappers from different modules. Resuming a run
accepts relocated checkpoints throughout player trees and relative pairings,
while still checking their fingerprints and authored settings. Released
inference-configured results retain their keys and stay delivered.
## Policies by name

A policy, what one run of a job trained, has a name, and a seat can name one
in any experiment:

```python
from etude.checkpoints import PolicyKey

PolicyKey(experiment="tla-frontier", job="small", seed=0, role="policy")
PolicyKey(experiment="tla-frontier", job="small")  # the same policy, by the defaults

Final(experiment="tla-frontier", job="small")  # every seed of the job
Final(policy=PolicyKey(experiment="tla-frontier", job="small"))  # one
```

Every part of a key has a default: this file's experiment, the experiment's
only training job, the job's lowest seed, the run's only role. Relative seats
(`Final`, `At`, `Earlier`, `Aligned`, `Fraction`) take `experiment=`, `seed=`
and `role=` beside `job=`, or `policy=` a key; with no seed a seat still fills
from every seed. `state.policy(key).checkpoints` is `Checkpoints` of records,
with the same `every`, `at`, `tagged` and `last` selectors as a run.
`EvalJob(checkpoints=...)` takes records; held records without an experiment
are refused. Reports resolve other experiments' seats from the same source;
smoke names those seats as not smoked. A run publishes a second policy with
`run.checkpoint(..., role="exploiter")`.
See [Policies](../docs/evaluation.md#players-and-composition).

A checkpoint's key now includes its experiment:
`EXPERIMENT/RUN/checkpoints/NAME` (nondefault roles add `/roles/ROLE`
after the run). Two experiments' `base@0` are different
checkpoints and are seated together, and the same players meeting under the
same config are one match in every experiment that seats them.

Use `key.checkpoint(name=n, artifact=saved)` to name a checkpoint from a
`PolicyKey`. References take the key's fields flat, with the same defaults;
`policy=` and `key=` are no longer constructor arguments. Outside references
may supply `line=`; policy references derive it. Released records stay readable.

### Upgrade

| Before | Now |
| --- | --- |
| `CheckpointRef(key=checkpoint_id(...), artifact=saved)` | `CheckpointRef(experiment="ppo", job="base", seed=1, name=n, artifact=saved)`; `.policy` owns identity and `.key` is derived |
| `CheckpointRef(key=checkpoint_id(address=url), artifact=saved)` | `CheckpointRef(address=url, artifact=saved)` |
| `Final(job="small", inference=direct)` beside `direct` | `Final(job="small")`; wrap the seat in an author record to compare different play |
| `EvalJob(..., experiment="other")` | removed and refused; seat the other experiment's runs with `experiment=` or `policy=` on a seat, or with checkpoints read by `observe` |
| `evaluating(..., lines=observe(source, e).lines)` | the same, plus the lines of every other experiment a seat names |

- **Stored results keep counting.** Eval runs that recorded keys without an
  experiment are read as their own experiment's runs: the same points, and
  the next pass plays nothing again. Nothing stored is rewritten.
- **A kept `statsdb` database rebuilds once** from storage on its first
  read.
- **Queries that match on the key text** (`players.player`, `seats.player`
  or a checkpoint key compared with a literal) see the longer spelling for
  every checkpoint, old or new.
- **A hand-built key for a run of another experiment**, seated before this
  change, is read as the evaluating experiment's run. Seat it again by its
  full key if that matters.


## Package levels and supported Python imports

```python
import etude
from etude.launch.client import launch, wait
```

Use `etude.TrainingJob`, `etude.EvalJob` and `etude.Tables` for common
author code. Defining-module imports such as `etude.jobs` and
`etude.eval.result` remain supported. Supported modules list their public
names in `__all__`. See [the author guides](../docs/getting-started.md).

Scripts using moved implementation modules must update their imports directly:

| Previous module | Module to use |
| --- | --- |
| `etude.controller` (`advance`) | `etude.reconciler.advance` |
| `etude.declarations` | `etude.reconciler.declarations` |
| `etude.smoke` | `etude.reconciler.smoke` |
| `etude.local` | `etude.reconciler.local` |
| `etude.launch.scheduler` (`Scheduler`) | `etude.launch.scheduler.loop` |
| `etude.launch.images` | `etude.launch.provisioner.images` |
| `etude.launch.machines` | `etude.launch.provisioner.machines` |
| `etude.launch.providers.*` | `etude.launch.provisioner.providers.*` |

There are no forwarding aliases at replaced paths. If an import fails after
upgrading, update that source import, including module names in your own scripts
or test fixtures. `Scheduler`, executor and reconciler helpers remain internal;
image preparation functions remain supported in `etude.launch.provisioner.images`. See
[launcher ownership](../docs/dev/launcher.md#ownership-and-failure-behavior) for the
four boundaries and shared modules.

This reorganization changes Python source paths, not CLI spellings, run
identities, stored records or database schemas. It requires no data conversion.
`etude.call` and the job commands retain their entry paths.

## Indexed evaluation matches

Use `Seating(config=..., base_seed=42, games=100)` to generate one match per
seed index. Seeds depend only on the base and index, shared across players and
seat orders. Increasing the count preserves completed match keys. Existing
multi-game/config-panel records remain readable under their original keys; use
a fresh tournament name when changing those panels to the indexed format.

`CheckpointSlot()` replaces `Held()` for generator placeholders. Use
`checkpoint_player(ref)` to seat a fixed checkpoint. Composed players retain
whole-player result identity; checkpoint leaves are loading details.

The [first experiment](../docs/getting-started.md) now runs training, eval and
reporting from one complete file. Author guides cover usage and limits;
implementation and persistence references live under `docs/dev/`.

## Removed transitional Python APIs

The adapters previously marked for 0.5 removal are deleted now. Import training
from `etude.train.tracking`; `etude.train.run` and `local_launch` are gone.
Use `evaluating(...)` and `run.play(...)` instead of `evaluate` or `hold`.
Import `Tables`, `Result` and `EvalResult` from `etude.eval.result`.
Use `CheckpointPlayer`, `CheckpointRef` and `RunRequest` from their defining
modules, `TrainingRunSummary` from `etude.jobs`, `RunData.writers` and
`RunData.outcome`, `checkpoint_player(checkpoint.ref)`, and `run.checkpoints()` for this run's published models.
Continuation code restores registered state or reads its assigned start input;
checkpoints() does not claim the parent's models as newly published by the child.
Count clocks are declared by use (or explicit `Clock` records); `Step` is gone.
Use config/configs fields directly instead of conditions properties.
Readers for released record formats remain, including conditions, legacy player
keys, old worker journals and already queued evaluations.

`track` now records only an Etude-assigned run inside train(config). Run identity,
seed, source, continuation and paths come from `etude train` or the launcher;
standalone `track(experiment=..., run=...)` is removed.

Eval declarations stay as Python objects through match selection. Only the
selected matches, tournament provenance and verified artifact inputs enter the
worker payload. Grouping combines those payloads rather than resolving another
checkpoint/entrant selection on the worker. Previously queued payloads normalize
at their reader boundary. Remote administration and continuation run the same
CLI over SSH; Python submissions and verified file transfers keep their wire
envelopes. All providers and the optional SSH scheduler remain supported.

Tracking's queue/block sizing and metric-name limit are implementation policy;
`track` no longer exposes those tuning parameters. Rental attribution always
uses retained billed coverage; its unused alternate arithmetic switch is gone.

## Etude Server and role-based packaging

```sh
# On the server host, install etude-sdk[server].
# Omit ETUDE_SERVER_DATABASE_URL for local Postgres under ~/.etude/postgres
# (Python 3.12 on macOS and Linux x86_64), or point it at a shared Postgres.
export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
uv run --extra server etude server upgrade
issuer_key="$(uv run --extra server etude server key create --owner alice --role admin)"
# Save the encryption key and issuer_key in your secret store.
uv run --extra server etude server run

# Submitting terminal
export ETUDE_SERVER_URL=http://127.0.0.1:8765
export ETUDE_SERVER_KEY=etudekey_...:...  # inject issuer_key from your secret store
uv run etude run examples/prototype.py
```

`etude server run` serves one Postgres-backed Etude Server
for both solo local development and shared team deployments, receiving live
curves, attempt state, console tails, checkpoint descriptors and evaluation
files over HTTP with attempt-scoped HMAC-SHA384 grants.
When `ETUDE_SERVER_DATABASE_URL` and `--database-url` are omitted,
`etude server upgrade` creates and migrates a private Unix-socket Postgres
database at `$ETUDE_HOME/postgres`. Other server commands attach after the first
upgrade. The bundled database is available with Python 3.12 on macOS and Linux
x86_64. Set `ETUDE_SERVER_DATABASE_URL` to use external Postgres.
`etude server key create` prints a 384-bit issuer key once for the issuer's
`ETUDE_SERVER_KEY`. Keys default to the `member` role; pass `--role admin` for
server administration or `--role machine --machine NAME` for a heartbeat-only
key pinned to `NAME`.
`etude server key list` shows each key's role and pinned machine.
Postgres stores keys with AES-256-GCM
encryption under `ETUDE_SERVER_ENCRYPTION_KEY`. The server validates that it can
unwrap every active issuer key before listening. A run belongs to the key's
owner. Rotate an issuer key by creating one for the same owner and revoking the
previous key; rotate `ETUDE_SERVER_ENCRYPTION_KEY` without downtime by passing
comma-separated `NEW_ENC,OLD_ENC`, running
`etude server encryption-key rewrap`, and dropping `OLD_ENC`.
Run `etude server upgrade` to apply its Alembic migrations
before starting a release. A server bound beyond loopback requires
`ETUDE_SERVER_URL`, its public HTTPS origin, and accepts only grants for it;
setting `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` where you train or launch makes both local CLI runs
(`etude run`, `etude train`, `etude eval`) and launched workers push live runs
and print `server:` links.

Run `uv run --extra server etude server provisioner` in a separate process to
advance rentals admitted through the control-plane API. It uploads staged sources,
dispatches workers, settles cancellations and terminations, and retains hourly
bills in Postgres. Give that process the provider and bucket credentials and
set `ETUDE_SERVER_URL` so it can sign worker grants for the run's owner. See
[Etude Server deployment](../docs/dev/server.md).

- **Hosted spending and controls.** The experiment Status tab shows the
  spending ceiling and in-flight commitments from the moment a run is queued.
  Each run's billed spend reduces its outstanding reservation. Queued runs
  show why their on-demand is waiting as of the last provisioner pass.
  Cancel records a request for the provisioner. Machines lists active rentals
  with Terminate, which also cancels the rental's unfinished managed runs.
  The rental stays visible until the provider confirms deletion.
- **Bounded server requests.** Configure simultaneous requests and read
  timeouts with `--request-limit` and `--request-timeout`. Browser report
  refresh uses the server's origin. Charts update in the background after
  a successful push. Remote Postgres requires `sslmode=verify-full`.
  HTTPS responses carry HSTS, and all responses include browser security headers.
- **Push an experiment declaration.** Run `etude push experiment FILE`
  after editing `report()`, including after every run has finished. The issuer
  signs the declaration's exact bytes with a short-lived experiment grant and
  posts directly to `POST /api/experiments`. Local commands send a capture
  before starting work. `etude launch` includes it with its submission. Use `--timeout SECONDS` to bound the wait, or call
  `etude.push_experiment(file, timeout=seconds)`. The newest capture wins
  across issuers and redraws changed training charts. **Report from** shows who
  captured the declaration and when. The server builds from Postgres with the
  server extra and encryption key. Your checkout and bucket credentials stay
  with the processes running or submitting jobs.
- **Shared run addresses.** Each independent run has its own `/runs/UID`
  link, even when several runs use the same experiment, job and seed. A run
  keeps its link across resumes and storage moves. A continued run links to
  the parent that supplied its checkpoint. Reports count independent learner
  lines as runs. To select one repetition in Python, use `state.run(uid)`
  or `read(source, experiment, run, uid=uid)`.
  `etude.train.read.lines(data)` maps each run key to its learner-line key.
- **Evaluation after retries.** Reports keep sealed results when a replacement
  starts and show its current outcome when it arrives. Historical seats resolve
  the retained checkpoint they played by key and digest, even if a later
  checkpoint reused its ordinal. The checkpoint list shows the latest save
  by wall time for each ordinal. Coverage credits the same sealed play as the
  report.
- **Role-based extras.** `etude-sdk` base includes DuckDB, the S3/R2 storage
  client, workers and the stateless HTTP CLI. Install `etude-sdk[server]` on
  the server and provisioner hosts (Postgres, Alembic and Google Colab, with
  DuckDB and S3/R2 from base). The old `s3`, `eval`, `train`, `hanabi` and
  `controller` extras are removed. Supply example libraries such as PyTorch and
  OpenSpiel in your project or via `uv run --with`.
- **Etude Server replaces `etude view`.**
  `uv add etude-sdk` gives terminal progress, local records and `etude report`
  exports. Live browser views, owned-pool dispatch, cloud rentals and spending
  limits live on Etude Server (`etude server run` + `etude server provisioner`).
- **Machines on Etude Server.** Run `etude server upgrade` to enable machine
  heartbeats and one-time join tokens. Create a token on the server with
  `etude server token create --owner OWNER [--machine NAME] [--pool POOL] [--hours 1]`
  (Postgres stores only its SHA-384 digest) and exchange it once on an owned
  host with `ETUDE_SERVER_URL=... etude machine join --token TOKEN`. A pinned
  token supplies the machine name. The command prints `joined as NAME` and
  saves the machine's HMAC-SHA384 key in `$ETUDE_HOME/machine.json` (mode
  `0600`), so later `etude machine join` runs and boot services need no token
  or `ETUDE_SERVER_*` variables. Set
  `ETUDE_MACHINE` on local runs when the joined name differs from the hostname
  so they share a row. The server's **Machines** page shows hardware, heartbeat
  age and active run links. After 14 days without a heartbeat, a host appears
  only while its runs are active. [Machine setup](../docs/tracking.md#machines)
- **Inline evaluation tables.** Local and launched evaluations push Parquet
  tables and block indexes directly to Postgres, up to 32 MiB per file.
  Oversized files produce a diagnostic and their block stays in the portable
  record. Replay packs (`blobs.zip`) stay in canonical storage. The server
  updates the report and its evaluation curve on the home page as blocks
  arrive. Hosted reports use the data in Postgres.
- **Evaluation SQL.** The `run` columns join by UID, or by the full address
  for historical records. Use `runs.name` for display. When one run seals a
  match twice, success comes first and the latest portable block name breaks
  ties. The same block supplies scores, seats, blobs and rollups. The local
  `statsdb` cache rebuilds from storage if a tracked folder disappears or
  changes identity, or a retained outcome or checkpoint descriptor changes.
- **Bucket delivery and liveness.** The scheduler numbers launched attempts,
  and Postgres numbers local CLI attempts on first contact. The greatest
  accepted number owns the live stream. The server rejects pushes from
  superseded attempts.
  A bucket courier publishes live curves, run metadata, attempt state and
  console during uploads. Outcomes follow bucket delivery. A successful exit reads **finished**. A failed or stopped outcome
  can refine the process exit for the same attempt.
  Once tracking or evaluation reports progress, 10 minutes with unchanged clocks
  or tally while heartbeats continue reads **stalled**; 10 silent minutes with
  no exit reads **no end recorded**.
- **Continuations, pace and reports.** Run Overview shows mean pace, **Ends
  about** ETA and a parent link when an `etude continue` run has one
  matching parent. Each experiment card on `/` shows one unified chart—the
  primary evaluation curve once its report builds, or matching training runs
  grouped by job—with the current value, measured metric key and an **Update
  report** notice when evaluation runs are ahead of the built report, redrawing
  only changed cards on live polls. Reports draw
  baselines from `Report(include=...)` and rebuild on the next visit when
  inputs change, retaining the last successful report on error. Startup
  reconciles charts in the background. **Refresh report** redraws the
  experiment's charts after a panel edit.

### Upgrade

| Before | Now |
| --- | --- |
| `etude-sdk[eval]` | `etude-sdk` (DuckDB is in base) |
| `etude-sdk[s3]` | `etude-sdk` (S3/R2 bucket access is in base) |
| `etude-sdk[train]`, `etude-sdk[hanabi]` | project dependencies or `uv run --with` |
| `etude database status` / `etude database upgrade` | `etude server upgrade` |
| `etude server set`, `unset`, `ETUDE_SERVER_LOCAL` | `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` |
| `etude view` | `etude server run` |

If you ran a Postgres preview with `etude-sdk[hosted]`, install
`etude-sdk[server]` and follow the setup above with a fresh database and new
issuer keys. See the [Etude Server guide](../docs/tracking.md#etude-server) and
[limits](../docs/limits.md).

## Offline validation and guide

```sh
uv run etude check experiment.py
uv run etude guide
```

`etude check FILE` validates an experiment file offline before launching or
spending money, running the runtime's own checks across `training_jobs()`,
`eval_jobs(state)`, `report()`, and `train(config)`. It reports errors as
`FILE:LINE: error: ...` with inline `fix:` lines (exit `1`), or prints the
planned runs, budgets and tournaments as a first launch sees them (exit `0`). Pass `--source DIR` to count remaining
runs and matches against local results, or `--format json` for machine-readable
output. JSON issue paths are relative inside the working directory, as in text
output. Exit `2` means nothing was checked.

`etude launch`, `etude eval` and `etude smoke` print the same `FILE:LINE` and
`fix:` lines on declaration refusals. Job-intrinsic limits (`max_hours > 0`,
`max_usd > 0`, `max_attempts >= 1`) are now enforced on `Job` at declaration
time when supplied. Both `TrainingJob` and `EvalJob` can omit `max_hours` for
direct local execution and for any rental target (`--gpu` or `--rent`) when
`max_usd` is set; owned pools still require `max_hours`.
`etude guide` prints Etude's conventions, workflow, a minimal experiment file
and the generated command list without touching a database or network. See
[Checking an experiment](../docs/launcher.md#checking-an-experiment).

## Dollar-only rental jobs

```python
from decimal import Decimal

import etude


def training_jobs() -> etude.TrainingJob:
    return etude.TrainingJob(name="base", train=train, config=Config(), max_usd=Decimal("5.00"))
```

```text
$ uv run etude check exp.py
...
  exp/base@0  no max_hours: rentals only  max_usd 5.00
...
GPU quote: etude run exp.py --gpu NAME --quote
$ uv run etude run exp.py --gpu L4 --quote
...
exp/base@0  rent NVIDIA L4 at $0.43/hour  planned rental cost $5.00, up to 11.6 hours
planned first-wave rental cost: $5.00; nothing rented
...
```

`TrainingJob`, `EvalJob` and `Job` can omit `max_hours` on any rental when
`max_usd` is set. Owned pools still require hours, including with a rental
fallback. Grouped evaluations keep hours unset if any member omits them.

The cap pays for boot and execution. Each quote shows what the run's share
buys at the quoted rate, within the storage grant and any whole-hour
reservation. Queued runs can share the time left on a live rental.

At the attempt limit, a dollar-only run ends `over_budget` if its balance
cannot fund another second or the provider's minimum reservation. Otherwise
it can retry from its latest checkpoint. A later join can lower an earlier
run's cost enough for it to restart on the same machine. Each such stop counts
toward `max_attempts` (default 3), so allow for retries when sharing a machine
or spanning rental windows. See [Dollar-only jobs](../docs/launcher.md#dollar-only-jobs).

On Colab the rate can become known at assignment. Status reports
`CU rate unobserved: max_usd not enforced` while a priced account's rate is
unknown. At `$0/CU` the CU balance limits renting. See
[Google Colab](../docs/dev/providers.md#google-colab).

## Removed commands, options and helpers

These had no caller in Etude and are outside what the guides teach. Each line
names what to use now.

| Removed | Use |
| --- | --- |
| `etude --profile FILE COMMAND`, `ETUDE_SPANS` | `uv run python -m cProfile -m etude COMMAND` |
| `etude status RUN --phases` | `etude logs --run RUN`; a prepared environment's outcome is on the attempt record |
| `etude runs --contains REV`, `--pool`, `--rent` | `etude runs --experiment E --job J` |
| `etude machines --images` | the image selection is in the machine's bootstrap log |
| `etude image prepare REF` | `etude ondemand image NAME REF`, or `resolve_image(REF)` |
| `prepare_pytorch(...)`, `PreparedRuntime` | `resolve_image("pytorch/pytorch:TAG")` and an explicit `Runtime(...)` |
| `Usage.estimate(rates)`, `Rates`, `S3_US_WEST_2`, `R2` | price `Usage.received_bytes` and `Usage.requests` yourself |
| `standings(db, ...)`, `Standing`, `Standings` | `compare(db, table=..., value=...)` |
| `evaluating(..., share=Share(...))` | removed; eval runs play a whole hold. Stored shares still read |
| `read_batches(...)`, `Batch` | `read(source, experiment, run).points(metric, clock)` |
| `launch(..., smoke=True)`, `queue(..., smoke=True)` in Python | `etude launch FILE --smoke` |
| `run.untag(checkpoint, ...)` | tags are added with `run.tag` and at `run.checkpoint(tags=...)` |
| `run.checkpoint_due(every)` | compare `run.at("running_hours")` with your own next mark |
| `rent`, `terminate`, `availability`, `diagnostics` in `etude.launch.client` | the `etude rent`, `terminate` and `availability` commands; `logs(...).diagnostics` |
| `Planned`, `PlannedPoint` report panels | removed; plot a schedule as a logged metric with `Series` |
| `etude report FOLDER`, `etude report --watch`, `etude report --serve` | `etude server run` and `etude push experiment FILE` for live reports |
| `etude run --open` | `etude run FILE`, then `etude report FILE --open` |
