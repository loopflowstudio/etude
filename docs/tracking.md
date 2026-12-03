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

Call `track` inside `train(config)`, run through `etude train`, `etude launch`,
or `Experiment.train`. Etude supplies experiment, job, seed and output paths. A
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

Local results live below `~/.etude/track`; `ETUDE_HOME` relocates Etude's home.
Add destinations with
`storages=[storage_from_uri("s3://bucket/runs")]` (from `etude.storage`).
Install `etude-sdk[controller]` for S3 or R2 bucket access—including
`storage_from_uri`, `etude sync`, `etude report --source` and launching. S3
uses normal AWS configuration; R2 uses `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and
`R2_SECRET_ACCESS_KEY`. Inject secrets from your secret store; never put them
in a declaration or checkpoint.

Storage writes files, not an Etude-hosted database. A launched run's courier
carries those files to its bucket. Readers see only delivered results. Retain
local files when delivery fails, then retry:

```sh
uv run etude sync --directory /data/retained-runs --to s3://bucket/runs
uv run etude checkpoints --source s3://bucket/runs
```

Sync is repeatable and delivers retained files; it cannot recover a lost disk.
`run.finish(timeout=10)` allows final delivery ten seconds; an active network
request can outlive that wait. See [limits](limits.md) and the developer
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
checkpoint key. [Evaluation](evaluation.md#querying) owns match SQL.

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
uv run etude report --experiment coin --open
uv run etude report examples/prototype.py --source s3://bucket/runs
uv run etude report examples --open
```

`etude report` writes a self-contained, printable HTML page you can archive or
commit to git, and is how you read stored runs that predate the Etude Server or
were missed during an outage. Omit the file path and pass `--experiment NAME` to
build the default report for an experiment driven by `etude.Experiment(NAME)`.
For a folder, it writes one page per experiment file and an `index.html` with
their scores. `--watch SECONDS` rewrites on change. Passing a bucket `--source`
uses `etude-sdk[controller]` for S3 or R2 access.

Each build lists the source once. Training, tournaments and the evaluation database
share that listing across the reports in the build. For a large S3 or R2 source, Etude
remembers key boundaries in its local cache to divide later listings into
parallel requests across reports and `statsdb` reads.
Added, replaced and deleted records show up on the next build.

The report joins training progress with eval results. `Score` names the table
and value; add `per="opportunities"` for a sum(value)/sum(per) rate.
Each curve can pin its own score. Curves without one use the report score.
Curves draw training progress; `Matrix(rows=..., columns=...)` and `Ranking(by=...)`
use your table columns. `Matches(tournament=..., seating=...)` selects a panel's
matches; `tag=` selects tagged seatings. Omit seating to show scores for any
player chosen in the report. A composed player remains a whole player, even if
its leaves share models with another composition.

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

## Etude Server

Etude's three roles share the same workflow locally and in a team. The
controller on your laptop or SSH host launches jobs. Workers on local or
rented compute run jobs with the base install and push live observations.
The shared server serves curves, consoles, checkpoint metadata and reports
from Postgres and registered evaluation tables.

```text
# Start a local Postgres (or point ETUDE_SERVER_DATABASE_URL at your team's Postgres)
$ docker run -d --name etude-pg -e POSTGRES_PASSWORD=etude -e POSTGRES_DB=etude -p 127.0.0.1:5432:5432 postgres:17

# On the server host, install etude-sdk[server] (plus your project for custom report() panels)
$ export ETUDE_SERVER_DATABASE_URL=postgresql://postgres:etude@127.0.0.1:5432/etude
$ export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
$ uv run --extra server etude server upgrade
$ issuer_key="$(uv run --extra server etude server key create --owner alice --root '*')"
# Save both keys in your secret store. Give the issuer only issuer_key.
$ uv run --extra server etude server run --experiments examples/prototype.py
http://127.0.0.1:8765/

# In another terminal, or in a remote `etude controller` environment
$ export ETUDE_SERVER_URL=http://127.0.0.1:8765
$ export ETUDE_SERVER_KEY=etudekey_...:...   # inject issuer_key from your secret store
$ uv run etude run examples/prototype.py
...
server: http://127.0.0.1:8765/runs/5f0c9e2a41d34b8f9a6e17c2d08b3e55
```

`etude server run` listens on `127.0.0.1:8765` by default and prints its origin.
Use `--host` and `--port` to change the listener. It handles up to eight HTTP
requests at once (`--request-limit`) and allows ten seconds of socket idle
time or total evidence body read time (`--request-timeout`).
`--experiments PATH` is an optional Python file or folder containing
experiment `report()` declarations; omit it to use the built-in default report.
Both `server run` and `server upgrade` require a Postgres URL via
`ETUDE_SERVER_DATABASE_URL` or `--database-url`, failing if absent. Run
`etude server upgrade` before starting a new release. Before listening, the
server checks the schema revision and uses `ETUDE_SERVER_ENCRYPTION_KEY` to
unwrap all active issuer keys. It then serves health checks at `/healthz`
and reconciles chart projections in the background.

Install `etude-sdk[server]` on the server host (it brings Postgres, Alembic and
the S3/R2 client, alongside DuckDB from the base package for evaluation
reports). When rendering custom experiment reports, install your project beside
`etude-sdk[server]` in the server's environment. To serve bucket-backed
evaluation results, supply read-only bucket credentials in the server's
environment (`AWS_*` and `AWS_REGION`/`AWS_DEFAULT_REGION` for S3, or
`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` for R2).

Set `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` together wherever you run or
launch experiments. Each issuer, such as a person or controller, signs its
grants with its own 384-bit HMAC-SHA384 key. Run `etude server key create` on
the server host with `ETUDE_SERVER_DATABASE_URL` and `ETUDE_SERVER_ENCRYPTION_KEY` set.
It prints the issuer key once and stores it in Postgres encrypted with
AES-256-GCM. Inject the same 256-bit encryption key into every server replica
and keep it in your secret store alongside your database backup procedures.

A run belongs to the owner whose key created it. To change an issuer's
storage scope or rotate a key, create a key with the same owner and the
desired roots, switch the issuer to it, then revoke the old key.
The local example uses `--root '*'` to read its evaluation tables.
On a shared server, scope the key to a literal prefix such as
`--root s3://runs/alice`. Repeat `--root` to allow multiple prefixes.
Omit it to allow training curves, console tails and run files with no
evaluation storage access. `etude server key list` shows each key's ID,
owner, status and roots. `etude server key revoke KID` refuses its grants
from the next request on, across replicas. Allow up to five seconds for a new key
to be recognized.

Remote Postgres URLs require `sslmode=verify-full` and a trusted CA.
Localhost and Unix sockets work with local defaults. See the
[deployment guide](dev/server.md#deployment) for TLS setup.

Each attempt receives a private grant scoped to its run, attempt and server
origin, for at most 30 days. A server bound beyond loopback needs
`ETUDE_SERVER_URL` set to its public HTTPS origin, including behind a reverse
proxy, and then accepts only grants for that origin; an unpinned loopback server
accepts only loopback origins. Grants for an HTTPS origin cannot name local file
roots. Job child processes never receive `ETUDE_SERVER_*`, and publishers refuse
HTTP redirects. Protect the UI with an authentication proxy or private network
when sharing it beyond loopback.

With `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` set, every CLI run publishes
and prints a `server:` link:

- Local `etude run FILE`, `etude train` and `etude eval` sign their own attempt
  grant in the parent process and stream state, curves and file metadata.
  Evaluation uses files in the run directory when the server URL and bind
  address are both loopback. The quickstart's `--root '*'` covers that
  directory; a narrower key needs a `file://` root covering it to show local
  evaluation scores. A remote server reads objects
  in the supplied bucket. If the key's roots exclude the objects, the run page
  shows `server_storage_root_refused` and the publisher continues with inline
  evidence.
- Launched `etude run` (`--gpu`, `--rent`, `--pool`), `etude launch`,
  `etude queue`, `etude continue` and `etude status RUN` inherit the
  controller's `ETUDE_SERVER_URL` (including over SSH) and print the link.

`train --json` prints the link on stderr. `quote` prints no link. A declared
run uses `EXPERIMENT/JOB@SEED` (such as `prototype/prototype@0`); a plain
`train(config)` file uses `EXPERIMENT` (such as `prototype`). Without a
configured server, runs write files locally or to your bucket as usual, and
`etude report` builds offline static HTML reports—including for stored runs
that predate the server or were missed during an outage.

The link names your run by its UID, which it keeps across retries and
resumes, even after moving to another bucket. Runs with the same address from
different checkouts or records directories are separate runs on the server:
the experiment lists each under its address with its first publication time
and machine, and each link opens its own run. A run whose link has received no
evidence yet says so. The controller's attempt number orders launched retries
even when pushes arrive out of order. For local CLI runs, the server numbers
attempts in the order it first sees them. Once a replacement pushes, earlier
attempts stop publishing.

| Path | What you see |
| --- | --- |
| `/` | Experiment cards, Open before Completed, with live curves, run states and latest push |
| `/?observe=1` | Current card status and the version of the charts shown on `/` |
| `/status` | The experiment list with its charts |
| `/experiments/NAME` | Run table and selected run detail on Status, with a separate Report tab |
| `/experiments/NAME/status` | The table and URL-selected detail used to refresh Status |
| `/experiments/NAME/report` | The same report pane, opened on its own |
| `/experiments/NAME/report?observe=1` | Whether the waiting report can load |
| `/runs/UID` | Training Overview, or an evaluation's status and link to its report |
| `/runs/UID?tab=charts` | All training charts. The URL also selects Console, Config, Checkpoints or Files. |
| `/runs/UID?observe=1` | Current push/progress ages and the version of the run shown in the tab |
| `/reports` | Experiment states and the reports built on this server |
| `/reports/status` | The rows used to refresh the reports index |
| `/healthz` | HTTP process health check |

The breadcrumb above an experiment, run or report links back to Experiments.
The side rail switches between Experiments and Reports and lists open
experiments. Below 700 px it becomes a scrollable top row; printing omits it.
Machine inventory and spending live on the controller (`etude machines` and
`etude limits`); the server shows each attempt's assigned machine and reported
hardware without reading `launcher.sqlite`.

**Experiments.** Each card at `/` shows the primary evaluation curve once its
report builds. Until then it shows the first drawable ML series in report order,
or each run's first drawable ungrouped metric when no authored series has data.
Cards include hover readouts and run-state dots showing push and progress ages.
Open `/experiments/prototype?run=UID&tab=curves` to inspect a run's
**Console**, **Curves**, **Config** or **Checkpoints** beside the run table, or
copy the URL to share that selection. Click a command to copy it for your
terminal.

**Runs.** Open the printed `/runs/UID` link for **Overview**: clock, **Latest metric**,
mean pace, **Ends about** (UTC ETA for a running job with a target and positive
pace), assigned machine and last push, beside the first two report panels with
data, checkpoints and console tail. Mean pace divides the change in the
displayed clock between the first and latest sealed training rows of the
current process by their elapsed seconds, so a resumed run's pace excludes the
time between its attempts. A continued run (`etude continue`) shows
**Continued from PARENT at CLOCK VALUE**, linked to the exact parent run once
that run has published (another run sharing its name never takes the link); both runs
belong to one learner line while the child adds its own sealed points toward
its target. Reports count learner lines as runs, so two independent
repetitions of seed 0 count as two runs. **Charts** shows all recorded series,
counters and diagnostics in `ml` then `perf` order, followed by ungrouped metrics.
**Console** shows up to 500 lines of retained output for launched runs. Live
publication retains up to 1 MiB of text. Stored-run replay reads the last
1 MiB of log bytes. Plain `etude train` writes its console to your terminal.
**Files** lists committed run records, metric blocks, checkpoint descriptors,
JSON row tables and registered evaluation
Parquet tables and `blobs.zip` packs, refreshing as evidence commits. Changing
a clock or smoothing preserves the choice in the URL across refreshes.

**Reports.** Open **Report** on an experiment (or browse `/reports`) to view
the experiment report. The first visit and visits after new evidence arrives
build from a Postgres snapshot and registered evaluation tables fetched from
storage by exact key, including baselines named by `Report(include=...)`. The
server verifies each table's byte length and SHA256 before caching it, with
zero bucket `LIST` calls. The server renders the experiment declarations
installed with it (`--experiments PATH`), not your local copy: an edit to
`report()` reaches the server when you redeploy or update that path, after which
**Refresh report** rebuilds at once from the browser on the server's configured
public origin (or its printed local origin). Unchanged tables stay cached, and
the last successful report survives declaration errors, storage faults and
server restarts.

**Liveness and outages.** Visible pages poll every 5 seconds, updating
timestamps in place. Charts update in the background after the server accepts
evidence. A run page reloads when its published details or charts change, and
the experiment cards redraw in place.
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
- **Bring your own bucket.** Each inline file can be up to 32 MiB. Model
  weights and `out/` stay in canonical storage. Evaluation `*.parquet` tables
  and `blobs.zip` stay in the run's bucket (or local run directory on a
  loopback server) without a 32 MiB cap and are registered by exact key, byte
  length and SHA256. Training metric blocks are pushed inline. The server
  reads 1 byte of each evaluation object directly from storage
  before committing the seal. If storage cannot be read, the run notes
  the error until the current attempt publishes a block whose objects pass
  the storage probe or a newer attempt starts. A run without a shared bucket
  pushing to an HTTPS server publishes curves, console and state and notes
  that its evaluation tables remain on its machine.
- **Outage resilience.** During a server outage, training and bucket delivery
  continue unaffected. A live or resumed worker catches up from local files,
  including compacted blocks. The bucket courier retries its closing push for
  up to 5 seconds within its remaining delivery allowance. When the controller
  settles an attempt, it sends the recorded exit, even if the machine was lost.
  If a machine exits before a push succeeds, use `etude server publish` to
  catch up from the retained run. Read that record offline with `etude report`.
  Projection errors keep the last complete chart visible beside the error.
  Use **Refresh report** to redraw the experiment's charts after editing or
  repairing `report()`.

See [the server architecture reference](dev/server.md) for the storage tiers,
protocols and roadmap.

### Recover a run after a server outage

```bash
# On the controller, use the bucket or local pool folder recorded for this run.
etude server publish --run prototype/prototype@0

# For a run that wrote to an SSH host's disk, supply its retained directory.
etude server publish /path/to/run --run prototype/prototype@0

# For a standalone local run, use the directory containing its run.json.
etude server publish ~/.etude/track/prototype
```

Use an issuer key for the original owner.
Its roots must cover the bucket prefix for the server to read evaluation tables.
For launched runs, `--run` uses the latest allocation in this controller's
`launcher.sqlite`. Bucket-backed allocations use the configured bucket root,
and local pool allocations use the controller's `track` folder. If you also
supply a root, it must match.
Publication checks the UID in any retained `run.json` before sending evidence.
The controller's ledger supplies the exit after the attempt settles. Retained
worker receipts can add a console tail and start time. A newer hosted attempt
fences the repair. You can repeat the command as more files arrive.
If the job exited before writing `run.json`, publication can record the
controller's retained exit alone.

Standalone publication uses the attempt identity saved by the local CLI, or
imports a previously unpublished run with a UID. Its tracking files describe
the job's results. For evaluation, use a bucket the server can read or a
directory accessible at the same path on a loopback server. Publication
lists just the selected root and leaves weights and outputs in canonical
storage. Use `--timeout SECONDS` to bound the wait.
