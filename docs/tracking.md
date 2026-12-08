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
`etude train`, `etude eval` and `etude launch` capture and push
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

```text
$ uv run --extra server etude server up --join
server: http://127.0.0.1:8765/  (local Postgres: /Users/alice/.etude/postgres)
keys: /Users/alice/.etude/server
processes: web, provisioner, machine (alice-laptop, pool local)  (Ctrl-C to stop)
export ETUDE_SERVER_URL=http://127.0.0.1:8765
export ETUDE_SERVER_KEY="$(cat /Users/alice/.etude/server/admin.key)"

# In another shell, paste the two exports above, then run the experiment
$ uv run etude run examples/prototype.py
...
server: http://127.0.0.1:8765/runs/5f0c9e2a41d34b8f9a6e17c2d08b3e55
```

Install `etude-sdk[server]` on the server host. Clients and workers use base
`etude-sdk`. The `up` command migrates Postgres and runs Web (`etude server run`)
and the scheduler (`etude server provisioner`) in the foreground. It prefixes
each child's output with its name on stderr. Ctrl-C, SIGTERM or closing the
terminal stops the children and releases local Postgres (under `nohup`, a
closed terminal is ignored). A second Ctrl-C kills the children at once. If a child exits unexpectedly, `up` stops
the others and exits with status 1. Only one `up` can run per `$ETUDE_HOME`.

| Option | Effect |
| --- | --- |
| `--join` | Creates pool `local` if absent, sets it as the default target when none is set, and runs `etude machine join` with `[machine]` output. A new membership uses `ETUDE_MACHINE` or the hostname. Use a fixed `--port` to reuse membership across restarts. Unset `ETUDE_SERVER_URL` if it points anywhere other than this listener. |
| `--host HOST`, `--port PORT` | Listener address for `web` (defaults `127.0.0.1` and `8765`; `--port 0` picks a free port). |
| `--database-url URL` | Migrates this database, then uses it. Defaults to `ETUDE_SERVER_DATABASE_URL` or local Postgres in `$ETUDE_HOME/postgres`. |
| `--owner OWNER` | Owner for the generated `admin` key (defaults to the OS user name). |
| `--poll-seconds N` | Provisioner polling interval in seconds (default `5`). |
| `--startup-seconds N` | Time for Web and optional machine readiness, after database setup (default `30`). |
| `--shutdown-seconds N` | Total time for graceful child shutdown before forced cleanup (default `16`). |

`--join` refuses to replace a membership for another server origin. It stops
the local heartbeat process on shutdown. Work already dispatched to the host
can finish independently and report back when the host rejoins.

`up` keeps its keys in the owner-only `$ETUDE_HOME/server/` directory (mode `0700`).

- **`$ETUDE_HOME/server/encryption.key` (`0600`).** Generated on first start.
  When `ETUDE_SERVER_ENCRYPTION_KEY` is already set in the environment, `up`
  uses it and neither reads nor writes `encryption.key` (also how to adopt an
  existing manually configured database). If neither exists and the database
  already holds issuer keys or open outboxes, `up` refuses and names
  `ETUDE_SERVER_ENCRYPTION_KEY`.
- **`$ETUDE_HOME/server/admin.key` (`0600`).** Created once under `--owner`
  and reused while active. The printed export reads this file, so the key stays
  out of terminal scrollback and logs. If the database was recreated empty, `up` re-inserts
  the saved key so exported `ETUDE_SERVER_KEY` values keep working. If the file
  holds a revoked or mismatched key, `up` refuses; remove the file to mint a
  new key. Key files that are symlinks or readable by group or others are
  refused (`chmod 600`).

All processes under `etude server up` run as your local user in one trust domain
(inheriting the shell's environment minus `ETUDE_SERVER_KEY` and
`ETUDE_JOIN_TOKEN`; `machine` also drops `ETUDE_SERVER_DATABASE_URL` and
`ETUDE_SERVER_ENCRYPTION_KEY`). It does not isolate cloud or bucket credentials
from `web`. With `--join`, jobs run as your user and can read these files, so
let only people you trust with the server submit to this host. Enroll a worker
under another account or machine for anyone else. The other `etude server` commands (`run`, `provisioner`, `upgrade`,
`key *`, `token *`, `encryption-key *`) never read `$ETUDE_HOME/server/`; to
run `etude server key create` against an `up`-managed local database, pass
`ETUDE_SERVER_ENCRYPTION_KEY="$(cat "${ETUDE_HOME:-$HOME/.etude}/server/encryption.key")"`.

For separate credentials or a shared deployment, manage keys, migrations and
the two server processes explicitly (see [Control plane](#control-plane) for
remote Postgres and mounted secrets):

```text
# On the server host, install etude-sdk[server].
# Omit ETUDE_SERVER_DATABASE_URL to use local Postgres under ~/.etude/postgres,
# or set it to your team's Postgres URL.
$ export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
$ uv run --extra server etude server upgrade
created local Postgres at /Users/alice/.etude/postgres
$ admin_key="$(uv run --extra server etude server key create --owner alice --role admin)"
$ member_key="$(uv run --extra server etude server key create --owner bob)"
# Save the encryption key and issuer keys in your secret store. Give clients only their own issuer key.
$ uv run --extra server etude server run
http://127.0.0.1:8765/  (local Postgres: /Users/alice/.etude/postgres)

# In a second shell (or container), start the scheduler/provisioner
$ export ETUDE_SERVER_URL=http://127.0.0.1:8765
$ uv run --extra server etude server provisioner
```

In the client shell, set `ETUDE_SERVER_URL` to the server's reachable origin
and inject your own `admin` or `member` key as `ETUDE_SERVER_KEY`.

`etude server run` listens on `127.0.0.1:8765` by default and prints its origin
beside the database it opened. Use `--host` and `--port` to change the listener.
It handles up to eight HTTP requests at once (`--request-limit`) and allows 60
seconds of socket idle time or total body read and control-plane request time
(`--request-timeout`). Raise `--request-timeout` when submitting large source
archives over slow uplinks.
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

### Issuer keys

Set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` together wherever you run or
launch experiments. On the server host, `etude server key create --owner OWNER`
prints a 384-bit HMAC-SHA384 signing key once. Postgres stores it encrypted
with AES-256-GCM. Inject the same `ETUDE_SERVER_ENCRYPTION_KEY` into every Web
and provisioner replica and key-management command. Keep it in your secret
store for database recovery.

| Create option | Access |
| --- | --- |
| `--role member` (default) | Read status, runs, logs, outputs, usage, limits and machines. Quote and launch jobs, push evidence and experiment declarations, and cancel or resume runs belonging to the key's owner. |
| `--role admin` | All member actions, plus server configuration, spending limits, machine rental and controls, cancellation or resume for any owner, and heartbeats and source downloads for joined machines. |
| `--role machine --machine NAME` | Send heartbeats and download assigned sources for that machine. |

Upgrading to the three-role schema revokes all existing issuer keys. Create
an admin key for setup and reissue keys for each run owner before restarting
the provisioner. Dispatch needs an active admin or member key for that owner:
a queued run whose owner has none fails with `run owner has no active admin or
member key` (see `etude logs --run RUN`). Create the key, then relaunch the run
with `--resume`. Rejoin owned machines with fresh join tokens. If `up --join`
finds a revoked membership, start `up` without `--join` and rejoin explicitly
before using `up --join` again.

For routine rotation or a role change, create the replacement key first.
The provisioner signs each new worker's grant with the owner's newest active
admin or member key. Let workers using the old key finish before revoking it
so they can deliver their evidence.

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
  `etude continue` and `etude status RUN` talk to
  `ETUDE_SERVER_URL` and print the link.

`train --json` prints the link on stderr. `quote` prints no link. A declared
run uses `EXPERIMENT/JOB@SEED` (such as `prototype/prototype@0`), and a plain
`train(config)` file uses `EXPERIMENT` (such as `prototype`).

`etude run` closes with a link to the experiment report on the configured
server. Without a server, it prints an `etude report` export command, which
also works with earlier stored runs.

Each run link uses the run's UID, which it keeps across retries and
resumes, even after moving to another bucket. Runs with the same address from
different checkouts or records directories are separate runs on the server:
the experiment lists each under its address with its first push time
and machine, and each link opens its own run. A run whose link has received no
evidence yet says so. The scheduler's attempt number orders launched retries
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
| `/machines` | Joined machines, active cloud rentals and hosts running active jobs, with pool or on-demand assignment, hardware, liveness, Off/On and Terminate controls and run links |
| `/healthz` | HTTP process health check |

The breadcrumb above an experiment, run or report links back to Experiments.
The side rail switches between Experiments, Reports and Machines and lists open
experiments. Below 700 px it becomes a scrollable top row; printing omits it.
Spending limits, queued runs, joined machines and cloud rentals all live in
Postgres and appear on `/experiments/NAME`, `/runs/UID` and `/machines`.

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
The command sends the report settings from your current checkout directly to
`POST /api/experiments` and waits for the server to acknowledge them. Use
`--timeout SECONDS` to bound the wait.

```python
from etude import push_experiment

experiment = push_experiment("prototype.py", timeout=30)
```

Local `etude run`, `etude train` and `etude eval` try once from the parent before
starting work, and again before playing new matches so the report wants the
checkpoints they evaluate. Work continues if delivery fails. `etude launch` includes the report settings
with its submission to Etude Server.
A continuation uses the experiment's current settings.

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
  continue unaffected. `etude machine join` retries heartbeats with exponential
  backoff up to 30 seconds while `etude worker` and its local bucket courier
  keep running, and reports the real job exit on the next heartbeat once the
  server returns. A live or resumed worker catches up from local files,
  including compacted blocks, and retries its closing push for up to 5 seconds
  within its remaining delivery allowance. On an owned host, the session folder
  remains on disk until the server returns. On a rented machine that is deleted
  at its deadline before the server recovers, `etude server provisioner`
  recovers each delivered exit from the bucket's attempt record
  (`<run>/attempts/<attempt>.json`), so finished work is not lost or rented
  again. Console written after the last accepted push is lost, but bootstrap
  can still send its log directly to the bucket. Files over 32 MiB are skipped on
  push and do not appear in hosted reports; read the complete retained record
  with `etude.statsdb` and `etude.train.read`.
  Projection errors keep the last complete chart visible beside the error.

See [the server architecture reference](dev/server.md) for the storage tiers,
protocols and roadmap.

### Control plane

Run the server as two separate processes to manage spending limits, owned pools,
queued runs and cloud rentals. The internet-facing web process holds no cloud
provider keys and no `R2_API_TOKEN`—only optional object-only S3/R2 bucket
environment variables when serving storage-backed targets so it can presign
direct source archive uploads. A separate headless provisioner process runs the
one scheduler for both owned pools and cloud rentals, reads cloud and bucket
secrets from files, and talks to cloud providers and Postgres.

```text
# Process 1 — Web/API/UI (etude-sdk[server]; no cloud provider keys or R2_API_TOKEN)
$ export ETUDE_SERVER_DATABASE_URL="postgresql://etude@db.example/etude?sslmode=verify-full"
$ export ETUDE_SERVER_ENCRYPTION_KEY="etudeenc_..."
$ export ETUDE_SERVER_URL="https://etude.example.com"
# Required when launching to S3/R2-backed pools or rentals (env-only; never ~/.aws, CLI or IMDS):
$ export R2_ACCOUNT_ID="..." R2_ACCESS_KEY_ID="..." R2_SECRET_ACCESS_KEY="..."
# (or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY for S3; omit for storage-less pools)
$ uv run --extra server etude server upgrade
$ uv run --extra server etude server run
http://127.0.0.1:8765/  (external Postgres)

# Process 2 — Provisioner (separate container or shell; no HTTP port; includes Colab)
$ export ETUDE_SERVER_DATABASE_URL="postgresql://etude@db.example/etude?sslmode=verify-full"
$ export ETUDE_SERVER_ENCRYPTION_KEY="etudeenc_..."
$ export ETUDE_SERVER_URL="https://etude.example.com"
$ export ETUDE_SECRETS_DIR="/run/secrets/etude"   # e.g. RUNPOD_API_KEY, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
$ uv run --extra server etude server provisioner
```

`etude server provisioner` binds no HTTP listener and polls Postgres
(`--poll-seconds` sets the interval, `--transfer-retention-hours` sets the
window for pruning old `transfers`, and `--once` runs a single pass). It places
both owned-pool and rented work (pools first, so a free owned machine is used
before anything is rented). See [Postgres retention](dev/server.md#postgres-retention)
for archive and transfer lifetimes. Set `ETUDE_SERVER_URL` to the same worker-reachable
origin in both processes: `etude server provisioner` requires `ETUDE_SERVER_URL`
to rent cloud machines (refusing before any provider call if unset), and cloud
rentals connect outbound to that HTTPS origin via
`etude machine join --ephemeral`. The provisioner reads cloud provider and bucket keys
fresh on each client build from `<NAME>_FILE`, `$ETUDE_SECRETS_DIR/<NAME>`,
environment variables, or the [AWS credential sources](#storage) Etude uses for
S3 and EC2, and never stores them in Postgres. Replacing a mounted secret file
takes effect automatically on the next pass without restarting.

For storage-backed targets, the CLI asks Web (`POST /api/source-uploads`)
whether the compressed source archive is already in the target bucket. Repeat
launches of the same commit upload zero bytes; on a miss, Web returns a
short-lived presigned `PUT` link, the CLI uploads the raw `.tar.gz` bytes
directly to S3 or R2, and `POST /api/launch` sends only the digest and byte
length—so laptops still need no bucket write keys and Postgres stores no
archive bytes. For storage-less pools (or older servers), the CLI sends the
archive inline in `POST /api/launch` and Web stages it in Postgres. A pool
without bucket storage or a rental fallback needs no bucket credentials.
See the [control-plane API reference](dev/server.md#control-plane-api).

What appears in the browser:

- **`/`** shows experiment cards with live managed run states—including
  `cancelled` when a queued run is cancelled before starting.
- **`/experiments/NAME` (Status tab)** shows committed and in-flight spending
  (`$3.00 of $5.00 committed ($3.00 in flight)` with a limit, or
  `$3.00 committed ($3.00 in flight), no limit`), lists queued runs
  before any worker pushes evidence, shows the selected queued run's
  `Waiting · ...` reason, and provides **Cancel** while a managed run is queued
  or active.
  Cancelling a queued run before it starts releases
  its reservation, marks it `cancelled` in the run table, and shows
  `Cancelled before starting.` on its Console, Config and Curves tabs.
- **`/runs/UID`** shows the scheduler's state for a managed run, including
  dispatch failures before a worker starts. While the run is queued, it shows
  why its target is waiting as of the last completed provisioner pass
  (`Waiting · at its machine limit`); the reason clears when the wait does.
  A run cancelled before any attempt starts shows `Cancelled before starting.`
  on Overview, Console and Config instead of waiting for output. **Cancel**
  records a request for the provisioner to handle.
- **`/machines`** lists each joined machine's pool, state (`online`, `off`,
  `busy`, `stale`, `offline`) and **Off**/**On** controls alongside active cloud
  rentals (showing observed hardware once booted, falling back to offer hardware
  before boot) and their **Terminate** controls. **Terminate** requests deletion
  and shows how many managed runs it targets for cancellation. Runs that report
  success or failure before deletion keep their outcome. The rental stays
  listed until the provider confirms deletion.
- **Provisioner liveness.** When queued or active work is waiting and no
  provisioner pass has completed in 30 seconds, `/experiments/NAME` and
  `/machines` display a warning (`work is waiting and no pass has completed in
  30 seconds`).

Browser **Cancel**, **Terminate**, **Off** and **On** buttons check same-origin
headers. Anyone with access through the authentication proxy or private network
can use these controls. Issuer roles apply to signed API requests.

### Machines

```bash
# 1. Create the pool on Etude Server (add --storage NAME for S3/R2 bucket delivery)
uv run etude pool add mini

# 2. On the server host, create a one-time join token pinned to that pool (default lifetime: 1 hour)
join_token="$(uv run --extra server etude server token create --owner alice --machine mini --pool mini)"

# 3. On mini (behind NAT, zero SSH), exchange the token once.
# Saves ~/.etude/machine.json (mode 0600), prints "joined as mini", and polls for work.
ETUDE_SERVER_URL=https://etude.example.com \
  uv run etude machine join --token "$join_token" --label m4

# 4. On every later start, no token or ETUDE_SERVER_* environment is needed.
uv run etude machine join
```

`etude machine join` connects over outbound HTTPS (or loopback HTTP), polls for
work placed on the machine by `etude server provisioner`, runs assigned jobs in
isolated `etude worker` child processes with `ETUDE_SERVER_*` stripped, and
streams live console, metrics and evaluation Parquet back to Etude Server.

A token's `--machine NAME` pin sets the joined name. With an unpinned token,
the host uses positional `NAME`, then `ETUDE_MACHINE`, then its hostname.
Set `--hours` to change the one-hour lifetime and `--pool NAME` to assign the
machine to an existing pool (`token create --pool` fails if the pool does not
exist, and joining never creates a pool). To replace a machine's membership or
move it to another pool, issue a fresh token with `--machine NAME` and the
desired `--pool`. The exchange revokes prior machine keys for that name.
Postgres stores only the token's
SHA-384 digest. `etude server token list` shows each token's owner, pin, pool,
expiry and state.

The command chooses credentials in this order.

1. With `--ephemeral`, it requires `ETUDE_SERVER_URL` and a single-use
   session-scoped join token (`--token` or `ETUDE_JOIN_TOKEN`). It never reads
   or writes `$ETUDE_HOME/machine.json` or `ETUDE_SERVER_KEY`, holds the issued
   machine key in memory only, and exits `0` once the server closes its session
   and final delivery finishes. Cloud rental boot uses this mode; the server
   refuses mismatched token and flag combinations (`403`) without burning the
   token. Rental boot retries connection failures and HTTP 5xx within its
   startup deadline. A refused token ends enrollment immediately.
2. With `--token` (or `ETUDE_JOIN_TOKEN`), it contacts `ETUDE_SERVER_URL` and
   saves the returned name, origin and machine-scoped HMAC-SHA384 key in
   `$ETUDE_HOME/machine.json` (mode `0600`). A successful exchange replaces
   the prior membership. An unpinned token can only enroll an unused name.
   Reusing a token returns HTTP 401.
3. With a saved membership, it polls under the joined name even when
   the shell has an `admin` or `member` key. After a token replay on a joined
   host, restart with plain `etude machine join`.
4. Otherwise, set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` together. Use an
   `admin` key or a `machine` key pinned to the machine name.

Use `etude machine off NAME` and `etude machine on NAME` (or **Off**/**On** on
`/machines`) to stop a joined machine from taking new work while letting active
attempts finish. Local `etude run` invocations still identify the host with
`ETUDE_MACHINE` or the hostname; if a joined host's pinned name differs from its
hostname and you also run local jobs there, set `ETUDE_MACHINE` for those runs
so they share one row on `/machines`.

Open **Machines** to see detected CPU, memory and GPU hardware, pool, labels,
heartbeat age and active run links. An owned machine is **busy** while a run is
active under its name, **off** when marked off for new work, **online** while
heartbeats arrive, **stale** after 120 seconds without a heartbeat, or
**offline** after a clean stop. Rented cloud machines do not expire on the
120-second heartbeat window; their liveness follows provider status, startup
deadline and rental deadline. Hosts with active runs and no recent heartbeat
appear as **seen through its runs**.

`join` polls every 5 seconds with a saved membership (30 seconds with an
environment key). Repeat `--label` to add labels. It retries outages
with exponential backoff up to 30 seconds. On `SIGINT` or `SIGTERM` it has 5
seconds to record the end time. If a job finishes while the server is
unreachable, the host keeps its session folder on disk and reports the exit on
the next heartbeat. After 14 days without a heartbeat, a machine appears only
while it has active runs, and its next heartbeat restores its hardware and
heartbeat age.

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
Description=Etude joined machine worker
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

See the [server architecture reference](dev/server.md) for the dispatch
protocol, attempt ordering and storage tiers.
