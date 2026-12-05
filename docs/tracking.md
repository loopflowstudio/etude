# Tracking and reports

This guide is for authors recording metrics, reading results, running the Etude
Server and choosing a report; [training](training.md) owns learning state and
checkpoints.

```python
import etude

with etude.track(config=config) as run:
    run.log({"loss": 0.42, "entropy": 1.3}, updates=1, learner_transitions=128)
    run.log_table("episodes", [{"reward": 4.0}, {"reward": 7.0}])
```

Call `track` inside `train(config)`, run through `etude train`, `etude run`, or
`etude launch`. Etude supplies experiment, job, seed and output paths. A
process without an Etude assignment is refused; standalone tracking is not a
supported entry point.

## Rows and clocks

Metrics go in the mapping; clock values are keyword arguments. `run.steps`
declares and fills its clock. New log keywords declare other count clocks.
Use `Time` from `etude.train.records` only for a clock measured in seconds.
Keep optimizer updates, learner transitions and training steps distinct.

Every row gives every used clock. Metrics can be sparse: absence is missing,
not zero or the previous value. `strict=True` turns validation warnings into
errors. Logging queues rows without network I/O; a slow writer can lose rows
when its bounded queue fills, reported by the run's incomplete counter.

`log_table` attaches a JSON row table to the current training point. It is for
collections such as episode outcomes; eval results belong to the separate
match table path in [evaluation](evaluation.md).

## Storage

For R2, inject `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY`
from your secret store before syncing.

```sh
uv run etude sync --directory /data/retained-runs --to r2://bucket/runs
```

For S3 with an IAM Identity Center (SSO) profile, sign in with AWS CLI v2.

```sh
aws sso login --profile work
AWS_PROFILE=work uv run etude report --experiment prototype --source s3://bucket/runs
```

Tracking, reports and launching share bucket credentials. For S3 and EC2,
Etude checks these sources in order.

1. `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with optional
   `AWS_SESSION_TOKEN`. Partial environment keys fail immediately.
2. The active profile (`AWS_PROFILE`, `AWS_DEFAULT_PROFILE`, or `default`)
   in `~/.aws/credentials` and `~/.aws/config`. Override the file paths
   with `AWS_SHARED_CREDENTIALS_FILE` and `AWS_CONFIG_FILE`. Etude reads
   static keys and runs `credential_process` directly. IAM Identity Center
   (SSO), IAM role and web-identity profiles use AWS CLI v2 to export
   credentials from the selected profile.
3. Web identity configured in the environment (`AWS_WEB_IDENTITY_TOKEN_FILE`
   and `AWS_ROLE_ARN`), through AWS CLI v2.
4. An EC2 instance role via IMDSv2. Set `AWS_EC2_METADATA_DISABLED=true`
   to skip it. The probe shares one second by default, configurable with
   `AWS_METADATA_SERVICE_TIMEOUT`.

S3 uses an explicit region, then `AWS_REGION`, `AWS_DEFAULT_REGION`, the
profile's `region`, or `us-east-1`. It follows bucket-region hints. Dotted
bucket names use the regional AWS host and put the bucket name in the path.

S3 rejects `AWS_ENDPOINT_URL_S3` and `AWS_ENDPOINT_URL` with a diagnostic
naming the variable.

The R2 signing region is `auto`. R2 launcher rental grants also need
`R2_API_TOKEN`.

Local results live below `~/.etude/track`. `ETUDE_HOME` relocates Etude's home.
Add bucket destinations in Python with
`storages=[storage_from_uri("s3://bucket/runs")]` (from `etude.storage`).
Commands that read results, including `etude checkpoints --source`, accept
either bucket URI. S3 and R2 access requires TLS 1.3 and a trusted certificate
and works in the base `etude-sdk` install.

Storage writes files, not an Etude-hosted database. A launched run's courier
carries those files to its bucket. Readers see only delivered results. Sync is
repeatable and delivers retained local files after an outage; it cannot recover
a lost disk. `run.finish(timeout=10)` bounds final delivery to ten seconds (an
upload already in progress can outlive that wait without holding process exit
open). See [limits](limits.md) and the developer
[storage reference](dev/tracking.md#storage-outages-and-recovery).

## Reading

```python
from etude.storage import default_root
from etude.train.read import read_all

runs = read_all(default_root(), "prototype")
for run in runs:
    print(run.name, run.reached, len(run.checkpoints))
```

`read` and `read_all` read directories or buckets directly;
there is no launcher in this path. A later attempt replaces earlier metrics
from its first resumed coordinate, while old files remain inspectable.
Copies with the same UID are read together. If independent runs share an
address, pass `uid=...` to `read` or read from the specific directory or bucket.
`etude.experiment.observe(storage, experiment)` supplies the `ExperimentState`
used in declarations. Use `state.run(uid)` to select one repetition and
`state.checkpoint(key, uid=uid)` when several producers recorded the same
checkpoint key. For a large S3 or R2 source, Etude remembers key boundaries in
its local cache to divide later listings into parallel requests across reports,
`read_all` and `statsdb` reads. [Evaluation](evaluation.md#querying) owns match
SQL.

## Reports

```python
import etude
from etude.report import Curve, Series


def report() -> etude.Report:
    return etude.Report(
        score=etude.Score(table="scores", value="won", reference=0.5),
        evals=(
            Curve(title="Win rate"),
            Curve(
                title="Actions taken",
                score=etude.Score(table="actions", value="taken", per="offered"),
            ),
        ),
        ml=(Series(title="Loss", keys=("loss",)),),
    )
```

```sh
uv run etude report examples/prototype.py --open
uv run etude report --experiment coin --source s3://bucket/runs
uv run etude push experiment examples/prototype.py
uv run etude push experiment examples/prototype.py --name coin
```

`etude report` exports one self-contained HTML file. Pass a directory or
bucket URI with `--source` to read stored results. For a directory source the
file goes to `SOURCE/reports/NAME.html`. For a bucket source it goes to
`./reports/NAME.html`. Use `--out DIR` to choose the output directory or
`--open` to show the exported file in your browser. Pass `--experiment NAME`
without a Python file to draw the default report for stored runs.

`report()` declares the panels the [Etude Server](#etude-server) draws at
`/experiments/NAME/report` and summarizes on `/` and `/reports`. `etude run`,
`etude train`, `etude eval`, `etude launch` and `etude queue` capture and push
the declaration automatically when `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` are
set. After editing `report()`, run `etude push experiment FILE` to update the
hosted report without re-running training or evaluation. Experiments without a
pushed declaration use the default report. `etude smoke FILE` validates
`report()` and renders it in memory before spending money.

The report joins training progress with eval results. `Score` names the table
and value; add `per="opportunities"` for a sum(value)/sum(per) rate.
Each curve or scorecard can pin its own score; panels without one use the report
score. Curves draw training progress. `Scorecard(details=...)` uses the
scenario declaration for categories and items. `Matrix(rows=..., columns=...)`
and `Ranking(by=...)` use your table columns. `Matches(tournament=..., seating=...)`
selects a panel's matches; `tag=` selects tagged seatings. Omit seating to show
scores for any player chosen in the report. A composed player remains a whole
player, even if its leaves share models with another composition.

```python
from etude.report import Curve, Matches

Curve(
    title="Standing control",
    matches=(
        Matches(tournament="equal-time", seating="vs-seed-0"),
        Matches(tournament="equal-time", seating="vs-seed-1"),
    ),
)
```

Passing a tuple of `Matches(seating=...)` to `Curve` unions those seatings on
one chart. Each point draws a checkpoint's score at its clock position; when a
seated point meets more than one opponent, its value and 95% interval pool its
matches against those opponents in the newest environment that has them—matching
`compare` over those matches, with no interval below two matches—and its tooltip
labels the opponent count `pooled over N`. Points played in older environments
are counted in the panel's "also played in" note, as for cells.

Players in eval matches take three roles. A **placed checkpoint** has a clock
position (`at`, from its seat or a training run of the experiment) and draws on
curves and crosstables. An unplaced player — code, or an outside checkpoint
seated without `at` — is an **opponent** when placed checkpoints play it (in the
Opponent control and seating tooltips). It is an **anchor** when the `Anchors`
panel shows its strength or a matchup it played, or when a curve without
`seating=` draws its score against the selected opponent as a reference line.
For example, on a curve against a frozen checkpoint, a heuristic's score
against that checkpoint can supply an anchor line. The `Anchor lines` control
appears when a curve has a reference against its selected opponent. Top-of-page
notes cover unplaced outside checkpoints drawn as anchors, drawn values played
in more than one environment (each shown from the environment whose latest
match is newest), and panel `Matches` with unknown tournament, tag or seating
names. Seatings and their tags are known as soon as a tournament declares them
in `eval_jobs(state)` or in storage. The Matches control offers those tags even
before matches are scheduled.
Undeclared seating names in one panel join into a single note (for example,
`A Curve panel names seatings 'vs-typo', 'vs-b' and 3 more, which no tournament declares.`).

Use `perf` and `ml` to choose metric panels for your own learning system.
`Report()` defaults assume RL metric names; absent data leaves gaps, not invented
measurements. See the [report declarations](../src/etude/report.py) for the
supported panel fields and [record semantics](dev/tracking.md) when developing
Etude itself.

### Scenario scorecards

In the experiment file that declares `TACTICS`, use `TACTICS.name` to select
the current [scenario benchmark](evaluation.md#scenarios) for both
`Curve` and `Scorecard`.

```python
import etude
from etude.report import Curve, Matches, Scorecard


def report() -> etude.Report:
    tactics = etude.Score(
        table="tactics",
        value="solved",
        per="trials",
        range=(0.0, 1.0),
        unit="trials",
    )
    matches = Matches(tournament=TACTICS.name)
    return etude.Report(
        score=etude.Score(table="scores", value="won", reference=0.5),
        evals=(
            Curve(title="Win rate"),
            Curve(
                title="Tactics solve rate",
                score=tactics,
                matches=matches,
            ),
            Scorecard(
                title="Tactics competency",
                details=("reason",),
                score=tactics,
                matches=matches,
            ),
        ),
    )
```

The scorecard ranks jobs and code baselines by Overall score. Category
headers count items, and each theme uses a sequential colour scale.

- **Policies.** Each job shows its latest checkpoint that every seed scored.
  The rate averages seed rates and the fraction shows the reported totals.
  Select **▸** to unfold its history, newest first, followed
  by individual seeds at the ranked checkpoint. A checkpoint scored by fewer
  seeds shows “k of n seeds”. Baselines are marked in the rankings. Job visibility
  and `Report.labels` apply.
- **Items.** Click a cell or focus it and press Enter to see its solved,
  partial, missed, unscored and not reported items. The environment's
  `Scenarios` declaration supplies every expected item, including categories
  with no reported rows. **Missed** filters to scores of zero or less.
  `details=` shows extra columns with a value in the visible items.
- **Missing results.** A policy with a failed match and no delivered results
  shows the first error line in its row. The full error is on hover and in
  **Failed matches**. If the selected matches have no scenario declaration for
  the score's table, the panel names the missing declaration. Missing score
  columns also appear on the panel.
  Each checkpoint uses its newest environment with a score, or its newest
  items if all are unscored. The report lists other environments in the
  “also played in” note.
- **Curve.** The curve uses each checkpoint's Overall score against the
  scripted opponent. For a multi-seed job, it draws the mean once every seed
  has a score for that checkpoint. Dashed baseline anchors remain visible
  while the curve is waiting for checkpoint scores.

## Etude Server

Etude's three roles share the same workflow locally and in a team. The
controller on your laptop or SSH host launches jobs. Workers on local or
rented compute run jobs with the base install and push live observations.
The shared server serves curves, consoles, checkpoint metadata and reports
from evidence pushed to Postgres.

```text
# On the server host, install etude-sdk[server].
# Omit ETUDE_SERVER_DATABASE_URL to use a local Postgres under ~/.etude/postgres,
# or set it to your team's Postgres URL.
$ export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
$ uv run --extra server etude server upgrade
created local Postgres at /Users/alice/.etude/postgres
$ issuer_key="$(uv run --extra server etude server key create --owner alice)"
# Save both keys in your secret store. Give the issuer only issuer_key.
$ uv run --extra server etude server run
http://127.0.0.1:8765/  (local Postgres: /Users/alice/.etude/postgres)

# In another terminal, or in a remote `etude controller` environment
$ export ETUDE_SERVER_URL=http://127.0.0.1:8765
$ export ETUDE_SERVER_KEY=etudekey_...:...   # inject issuer_key from your secret store
$ uv run etude run examples/prototype.py
...
server: http://127.0.0.1:8765/runs/5f0c9e2a41d34b8f9a6e17c2d08b3e55
```

`etude server run` listens on `127.0.0.1:8765` by default and prints its origin
beside the database it opened. Use `--host` and `--port` to change the listener.
It handles up to eight HTTP requests at once (`--request-limit`) and allows ten
seconds of socket idle time or total evidence body read time (`--request-timeout`).
With `ETUDE_SERVER_DATABASE_URL` and `--database-url` omitted,
`etude server upgrade` creates and migrates a local Postgres database at
`$ETUDE_HOME/postgres` over a private Unix socket and prints the path.
`server run`, `server key *`, `server token *` and `server encryption-key rewrap`
attach to that database after the first upgrade. Local Postgres comes with
`etude-sdk[server]` on macOS and Linux x86_64 with Python 3.12. Run it under
your regular user account and choose an `ETUDE_HOME` path without spaces.
On other platforms or for an external database, set
`ETUDE_SERVER_DATABASE_URL` or pass `--database-url`. Run
`etude server upgrade` before starting a new release. Before listening, the
server checks the schema revision and uses `ETUDE_SERVER_ENCRYPTION_KEY` to
unwrap all active issuer keys. It then serves health checks at `/healthz`
and reconciles chart projections in the background.
When restarting the server or creating another issuer key, set
`ETUDE_SERVER_ENCRYPTION_KEY` to the server's saved key. A newly generated key
cannot read existing issuer keys.

Install `etude-sdk[server]` on the server host. It includes the Postgres
client and Alembic, with DuckDB from the base package. Keep your project
checkout where you run or submit experiments. Only the processes that
write or replay the portable bucket record need bucket credentials.

Set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` together wherever you run or
launch experiments. Each issuer, such as a person or controller, signs its
grants with its own 384-bit HMAC-SHA384 key. Run `etude server key create --owner OWNER`
on the server host with `ETUDE_SERVER_ENCRYPTION_KEY` set (and
`ETUDE_SERVER_DATABASE_URL` when using an external database). It prints the
issuer key once and stores it in Postgres encrypted with AES-256-GCM. Keys
default to the `operator` role, which can push runs, experiment declarations and
machine heartbeats. Pass `--role machine --machine NAME` to create a key that
may only heartbeat `NAME`. The server returns `403` for well-formed evidence
writes outside the key's scope. Inject the same 256-bit encryption key into
every server replica and keep it in your secret store alongside your database
backup procedures.

A run belongs to the owner whose key created it. To rotate an issuer key, create
a key with the same owner, switch the issuer to it, then revoke the old key.
`etude server key list` shows each key's ID, owner, role, pinned machine (if
any) and status. `etude server key revoke KID` refuses its grants from the next
request on, across replicas. Allow up to five seconds for a new key to be
recognized.

To rotate the wrapping key, start with the server's current
`ETUDE_SERVER_ENCRYPTION_KEY` in your environment.

```bash
export NEW_ENC="$(uv run --extra server etude server encryption-key generate)"
export ETUDE_SERVER_ENCRYPTION_KEY="$NEW_ENC,$ETUDE_SERVER_ENCRYPTION_KEY"
# Deploy this list to every replica and every command that creates issuer keys.
uv run --extra server etude server encryption-key rewrap
# After rewrap succeeds, deploy just the new key.
export ETUDE_SERVER_ENCRYPTION_KEY="$NEW_ENC"
```

The first key wraps new issuers. Both keys can unwrap existing issuers during
the rollout. Rewrap updates all active rows in one transaction and skips
revoked rows. If it fails, keep both keys configured.

Remote Postgres URLs require `sslmode=verify-full` and a trusted CA.
Localhost and Unix sockets work with local defaults. See the
[deployment guide](dev/server.md#deployment) for TLS setup.

Each attempt receives a private grant scoped to its run, attempt and server
origin, for at most 30 days. A server bound beyond loopback needs
`ETUDE_SERVER_URL` set to its public HTTPS origin, including behind a reverse
proxy, and then accepts only grants for that origin; an unpinned loopback server
accepts only loopback origins. Job child processes never receive `ETUDE_SERVER_*`, and pushes refuse
HTTP redirects. Protect the UI with an authentication proxy or private network
when sharing it beyond loopback.

With `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` set, every CLI run pushes
and prints a `server:` link:

- Local `etude run FILE`, `etude train` and `etude eval` sign their own attempt
  grant in the parent process and stream state, curves and run files.
  Local evaluations push their scores directly from the run directory to a
  loopback or remote server, with or without a bucket.
- Launched `etude run` (`--gpu`, `--rent`, `--pool`), `etude launch`,
  `etude queue`, `etude continue` and `etude status RUN` inherit the
  controller's `ETUDE_SERVER_URL` (including over SSH) and print the link.

`train --json` prints the link on stderr. `quote` prints no link. A declared
run uses `EXPERIMENT/JOB@SEED` (such as `prototype/prototype@0`), and a plain
`train(config)` file uses `EXPERIMENT` (such as `prototype`).

`etude run` closes with a link to the experiment report on the configured
server. Without a server, it prints an `etude report` export command, which
also works with earlier stored runs. To add earlier runs to a running server,
push each one with `etude push run` or `etude push run --root PATH_OR_URI`.

Each run link uses the run's UID, which it keeps across retries and
resumes, even after moving to another bucket. Runs with the same address from
different checkouts or records directories are separate runs on the server:
the experiment lists each under its address with its first push time
and machine, and each link opens its own run. A run whose link has received no
evidence yet says so. The controller's attempt number orders launched retries
even when pushes arrive out of order. For local CLI runs, the server numbers
attempts in the order it first sees them. Once a replacement pushes, earlier
attempts stop pushing.

| Path | What you see |
| --- | --- |
| `/` | Experiment cards, Open before Completed, with one chart per experiment, run states and freshness |
| `/experiments/NAME` | Run table (including queued runs), spending, Cancel controls and selected run detail on Status, with a separate Report tab |
| `/experiments/NAME/report` | The same report pane, opened on its own |
| `/runs/UID` | Training Overview (with Cancel control for managed runs), or an evaluation's status and link to its report |
| `/runs/UID?tab=charts` | All training charts. The URL also selects Console, Config, Checkpoints or Files. |
| `/reports` | Experiment states and the reports built on this server |
| `/machines` | Joined machines, active cloud rentals and hosts running active jobs, with pool or on-demand assignment, hardware, liveness, Terminate controls and run links |
| `/healthz` | HTTP process health check |

The breadcrumb above an experiment, run or report links back to Experiments.
The side rail switches between Experiments, Reports and Machines and lists open
experiments. Below 700 px it becomes a scrollable top row; printing omits it.
Local or SSH controller runs keep their rentals and spending in
`launcher.sqlite` (`etude machines`, `etude limits`); server-managed spending
limits, queued runs and rentals appear directly on `/experiments/NAME`,
`/runs/UID` and `/machines`.

**Experiments.** A card on `/` shows one metric, its current value or range
(such as `0.42–0.61 nats`), its clock and any log scale. Its tag tells you
where the chart came from.

- **Evaluation** shows the report's first drawable evaluation curve, including
  its score key, reference, range and dotted baseline when declared. The footer
  shows the build time in UTC and includes the date for earlier days.
- **Training** shows one line per matching run until the report has an evaluation
  curve. Etude picks the first drawable ML series and key in report order, then
  falls back to the ungrouped metric shared by the most runs. The newest first
  push breaks a tie. Seeds share their job's colour and legend entry. Hover to
  see each run's name. A plain `etude train` run gets its own entry.

Above six jobs, the legend shows five and `+N more`. Every line still plots.
Cards omit the chart and tag until a metric is drawable.

**Update report** opens the Report tab when a report is missing evaluation
evidence, including a first evaluation run. The cached chart and its
**Evaluations as of** time stay visible until the report builds. A training
push leaves this notice unchanged.

The server queues a report build when it accepts an evaluation block.
Below each chart, run-state dots show push and progress ages. Open
`/experiments/prototype?run=UID&tab=curves` to inspect a run's **Console**,
**Curves**, **Config** or **Checkpoints** beside the run table, or copy the URL
to share that selection. Click a command to copy it for your terminal.

**Runs.** Open the printed `/runs/UID` link for **Overview**: clock, **Latest metric**,
mean pace, **Ends about** (UTC ETA for a running job with a target and positive
pace), assigned machine and last push, beside the first two report panels with
data, checkpoints and console tail. Mean pace divides the change in the
displayed clock between the first and latest sealed training rows of the
current process by their elapsed seconds, so a resumed run's pace excludes the
time between its attempts. A continued run (`etude continue`) shows
**Continued from PARENT at CLOCK VALUE**, linked to the exact parent run once
that run has pushed (another run sharing its name never takes the link); both runs
belong to one learner line while the child adds its own sealed points toward
its target. Reports count learner lines as runs, so two independent
repetitions of seed 0 count as two runs. **Charts** shows all recorded series,
counters and diagnostics in `ml` then `perf` order, followed by ungrouped metrics.
**Console** shows up to 500 lines of retained output for launched runs. Live
pushes retain up to 1 MiB of text. Stored-run replay reads the last
1 MiB of log bytes. Plain `etude train` writes its console to your terminal.
**Files** lists committed run records, metric blocks, checkpoint descriptors,
JSON row tables and evaluation Parquet tables, refreshing as evidence commits. Changing
a clock or smoothing preserves the choice in the URL across refreshes.

**Reports.** Open **Report** on an experiment or browse `/reports`. The server
updates the report and home card in the background when evaluation blocks or
report edits arrive. Reports include baselines named by `Report(include=...)`.
The Reports index summarizes the primary curve or scorecard at each job's or
external line's latest evaluated checkpoint. Different values appear as a range.
To update a finished experiment after editing its Python file, run:

```bash
etude push experiment prototype.py
```

Use `--name` if the experiment was run under a different name, and `--source`
if `eval_jobs(state)` needs runs from an explicit directory or bucket.
The command sends the report settings from your current checkout and waits for
the server to acknowledge them. Use `--timeout SECONDS` to bound the wait.
An SSH controller that holds the server key sends the update even when its
loop is stopped. If delivery fails, the controller retries when its loop runs.

```python
from etude import push_experiment

experiment = push_experiment("prototype.py", timeout=30)
```

Local `etude run`, `etude train` and `etude eval` try once from the parent before
starting work, and again before playing new matches so the report wants the
checkpoints they evaluate. Work continues if delivery fails. `etude launch` and `etude queue`
save the report settings with the submission. The controller retries failed
pushes even after jobs finish. A continuation uses the experiment's current
settings.

Everyone pushing to the same experiment name shares a report. The settings
prepared most recently win, whoever sent them. Retrying an older push preserves
newer settings.
The server also redraws affected training charts. The run list and run pages
show each run's owner. **Report from** on `/reports` shows who sent the current
settings and when they prepared them. Opening a report brings it up to date
with new data. **Refresh report** forces a rebuild. The server uses the
default report when you supply no settings and keeps the last successful
report through build errors and restarts.

**Liveness and outages.** Visible pages poll every 5 seconds, updating
timestamps and any **Update report** notice in place without redrawing charts.
A run page reloads when its details or chart inputs change; on `/`, only
experiment cards whose chart inputs changed redraw in place, keeping unchanged
cards and active hover tooltips intact.
The run page waits for the first push. The latest accepted attempt owns the
live stream, and the server rejects pushes from superseded attempts. A
successful exit reads **finished**. A failed or stopped outcome from the
same attempt can refine the process exit.

- **Stalled and silent runs.** Once a training writer registers or evaluation
  reports its initial match tally, a running attempt reads **stalled** after 10
  minutes with unchanged clocks or tally while heartbeats keep arriving
  (showing **Last progress** beside **Last push**) and keeps its experiment
  Open; setup, non-tracking scripts and console output alone do not trigger or
  clear `stalled`. After 10 minutes without any push, an unfinished attempt
  reads **no end recorded** and stops holding its experiment Open.
- **Inline evaluation results.** Each pushed file can be up to 32 MiB.
  Runs send Parquet tables before their block index. If a file is
  oversized, the run logs the skipped file and leaves that block out
  of the hosted report. The complete portable record, including replay packs
  (`blobs.zip`), model weights and `out/`, stays in your bucket or run directory
  and remains readable locally with `etude.statsdb` and `etude.train.read`.
- **Outage resilience.** During a server outage, training and bucket delivery
  continue unaffected. A live or resumed worker catches up from local files,
  including compacted blocks. The bucket courier retries its closing push for
  up to 5 seconds within its remaining delivery allowance. When the controller
  settles an attempt, it sends the recorded exit, even if the machine was lost.
  If a machine exits before a push succeeds, use `etude push run` (or
  `etude push run --root PATH_OR_URI`) to catch up from the retained run into a
  running server. Files over 32 MiB are skipped on push and do not appear in
  hosted reports; read the complete retained record with `etude.statsdb` and
  `etude.train.read`.
  Projection errors keep the last complete chart visible beside the error.

See [the server architecture reference](dev/server.md) for the storage tiers,
protocols and roadmap.

### Control plane

Run the server as two separate processes when it manages shared spending
limits, queued runs and cloud rentals. The internet-facing web process holds no
cloud provider or bucket credentials; a separate headless provisioner process
reads those secrets from files and talks to cloud providers and Postgres.

```text
# Process 1 — Web/API/UI (etude-sdk[server]; zero cloud or bucket keys)
$ export ETUDE_SERVER_DATABASE_URL="postgresql://etude@db.example/etude?sslmode=verify-full"
$ export ETUDE_SERVER_ENCRYPTION_KEY="etudeenc_..."
$ export ETUDE_SERVER_URL="https://etude.example.com"
$ uv run --extra server etude server upgrade
$ uv run --extra server etude server run
http://127.0.0.1:8765/  (external Postgres)

# Process 2 — Provisioner (separate container or shell; no HTTP port; add --extra controller for Colab)
$ export ETUDE_SERVER_DATABASE_URL="postgresql://etude@db.example/etude?sslmode=verify-full"
$ export ETUDE_SERVER_ENCRYPTION_KEY="etudeenc_..."
$ export ETUDE_SERVER_URL="https://etude.example.com"
$ export ETUDE_SECRETS_DIR="/run/secrets/etude"   # e.g. RUNPOD_API_KEY, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
$ uv run --extra server etude server provisioner
```

`etude server provisioner` binds no HTTP listener and polls Postgres
(`--poll-seconds` sets the interval; `--once` runs a single pass). Set
`ETUDE_SERVER_URL` to the same worker-reachable origin in both processes.
The provisioner reads
cloud provider and bucket keys fresh on each client build from `<NAME>_FILE`,
`$ETUDE_SECRETS_DIR/<NAME>`, environment variables, or the
[AWS credential sources](#storage) Etude uses for S3 and EC2, and never stores
them in Postgres. Replacing a mounted secret file takes effect automatically on
the next pass without restarting.

Operators configure storages, providers, on-demands and spending limits,
request quotes, submit runs with bounded source archives (staged in Postgres and
uploaded to the target bucket by the provisioner so laptops and
`etude server run` need no bucket write keys) and inspect status through the
`/api/*` control-plane routes authenticated by short-lived `OperatorGrant`
tokens from an `operator` key; see the
[control-plane API reference](dev/server.md#control-plane-api). When
`ETUDE_SERVER_URL` is configured, the provisioner unwraps the run owner's active
`operator` issuer key to sign worker `AttemptGrant`s. Dispatch fails if the
run owner has no active operator key. Queued runs can use a replacement key
issued to the same owner.

What appears in the browser:

- **`/experiments/NAME` (Status tab)** shows committed and in-flight spending
  (`$3.00 of $5.00 committed ($3.00 in flight)` with a limit, or
  `$3.00 committed ($3.00 in flight), no limit`), lists queued runs
  before any worker pushes evidence, and provides **Cancel** while a managed
  run is queued or active.
- **`/runs/UID`** shows the scheduler's state for a managed run, including
  dispatch failures before a worker starts. While the run is queued, it shows
  why its on-demand is waiting as of the last completed provisioner pass
  (`Waiting · at its machine limit`); the reason clears when the wait does.
  **Cancel** records a request for the provisioner to handle.
- **`/machines`** lists each machine's pool or on-demand assignment and active
  cloud rentals alongside joined hosts. **Terminate** requests deletion and
  shows how many managed runs it targets for cancellation. Runs that report
  success or failure before deletion keep their outcome. The rental stays
  listed until the provider confirms deletion.
- **Provisioner liveness.** When queued or active work is waiting and no
  provisioner pass has completed in 30 seconds, `/experiments/NAME` and
  `/machines` display a warning (`work is waiting and no pass has completed in
  30 seconds`).

Browser **Cancel** and **Terminate** buttons check same-origin headers and rely
on the deployment's authentication proxy or private network: on a shared
deployment, anyone who passes the proxy can cancel runs and terminate rentals
from the UI, while `/api/*` routes require an `operator` issuer key.

### Machines

```bash
# On the controller, use the name assigned to runs on this host.
etude machine add mini me@mini.local

# On the server host, create a one-time join token (default lifetime: 1 hour).
join_token="$(uv run --extra server etude server token create --owner alice --machine mini)"

# On mini, exchange the token once. It saves ~/.etude/machine.json (mode 0600),
# prints "joined as mini" and starts heartbeating.
ETUDE_SERVER_URL=https://etude.example.com \
  etude machine join --token "$join_token"

# On every later start, no token or ETUDE_SERVER_* environment is needed.
etude machine join
```

`etude machine join` runs on the host, including when an SSH controller is
selected. It connects over outbound HTTPS or loopback HTTP.

A token's `--machine NAME` pin sets the joined name. With an unpinned token,
the host uses positional `NAME`, then `ETUDE_MACHINE`, then its hostname.
Set `--hours` to change the one-hour lifetime or `--pool` to record a pool
label. Postgres stores the SHA-384 digest. `etude server token list` shows
each token's owner, pin, pool, expiry and state.

The command chooses credentials in this order.

1. With `--token`, it contacts `ETUDE_SERVER_URL` and saves the returned
   name, origin and heartbeat-only HMAC-SHA384 key in
   `$ETUDE_HOME/machine.json` (mode `0600`). A successful exchange replaces
   the prior membership. Use a fresh token to rename a host, move servers or
   replace a revoked key. Reusing a token returns HTTP 401.
2. With a saved membership, it heartbeats under the joined name even when
   the shell has an operator key. After a token replay on a joined host,
   restart with plain `etude machine join`.
3. Otherwise, set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` together. Use an
   operator key or a machine key pinned to the heartbeat name.

Controller-launched runs use the machine name assigned by the controller.
Local `etude run` invocations still identify the host with `ETUDE_MACHINE` or
the hostname; if a joined host's pinned name differs from its hostname and you
also run local jobs there, set `ETUDE_MACHINE` for those runs so they share one
row on `/machines`. Hosts using the same name share a row.

Open **Machines** to see detected CPU, memory and GPU hardware, labels,
heartbeat age and active run links. A machine is **busy** while a run is
active under its name. Otherwise it is **online** while heartbeats arrive,
**stale** after 120 seconds without a heartbeat, or **offline** after a clean
stop. Hosts with active runs and no recent heartbeat appear as **seen through its runs**.

`join` sends a heartbeat every 30 seconds. Repeat `--label` to add labels. It retries
outages with exponential backoff up to 30 seconds. On `SIGINT` or `SIGTERM`
it has 5 seconds to record the end time.
After 14 days without a heartbeat, a machine appears only while it has active
runs, and its next heartbeat restores its hardware and heartbeat age.

#### Start join at boot

Join the host once as the service account `me`
(`ETUDE_SERVER_URL=https://etude.example.com etude machine join --token "$join_token"`)
so `~me/.etude/machine.json` exists with mode `0600`. No secret-bearing
environment file is needed at boot. Substitute your service account for `me`
and the absolute path of your installed Etude executable for
`/opt/etude/bin/etude` in the examples below (add `--label` arguments if you
tag the host, or set `ETUDE_HOME` if the membership record lives elsewhere).

On macOS, save the following as
`/Library/LaunchDaemons/com.etude.machine-join.plist`, owned by `root:wheel`
with mode `0644`.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.etude.machine-join</string>
  <key>UserName</key>
  <string>me</string>
  <key>ProgramArguments</key>
  <array>
    <string>/opt/etude/bin/etude</string>
    <string>machine</string>
    <string>join</string>
  </array>
  <key>KeepAlive</key>
  <true/>
</dict>
</plist>
```

```bash
sudo launchctl bootstrap system /Library/LaunchDaemons/com.etude.machine-join.plist
```

On Linux with systemd, save this as `/etc/systemd/system/etude-machine-join.service`.

```ini
[Unit]
Description=Etude machine heartbeat
After=network.target

[Service]
User=me
ExecStart=/opt/etude/bin/etude machine join
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now etude-machine-join.service
```

### Recover a run after a server outage

```bash
# On the controller, use the bucket or local pool folder recorded for this run.
etude push run prototype/prototype@0

# For a run that wrote to an SSH host's disk, supply its retained directory.
etude push run prototype/prototype@0 --root /path/to/run

# For a standalone local run, use the directory containing its run.json.
etude push run --root ~/.etude/track/prototype
```

Use a server key for the original run owner. For a launched run,
the controller looks up the last attempt for that address and finds its
files in the configured bucket or local pool folder. If you supply
`--root`, use the location recorded for that attempt. The command checks
that any retained `run.json` belongs to the selected run.

The controller can send the recorded exit even if the run ended before
writing `run.json`. When available, the push also sends the start time and
console tail. The server refuses a replay of an older attempt once it has
accepted a newer one. You can repeat the command as more files arrive. To restore
the report settings from your current checkout, run `etude push experiment FILE`.

For a standalone run, pass the directory containing `run.json`. The command
uses the attempt saved by the local CLI or imports the run identified by
its UID. It sends tracking files and evaluation tables. Weights and outputs
stay in the bucket or run directory. Use `--timeout SECONDS` to bound the wait.

```python
from etude import push_run

uid = push_run("prototype/prototype@0", timeout=30)
```

See the [server architecture reference](dev/server.md#push-protocol) for how
the controller retries pushes and the server orders attempts.
