# Etude Server

```bash
uv run --extra server etude server upgrade
uv run --extra server etude server run --experiments examples/prototype.py
```

Set the Postgres URL and enroll each issuer's public key
(`etude server key add`) before starting the server. The
[tracking guide](../tracking.md#etude-server) covers deployment settings and
the live pages.

## Roles

- The **controller** launches work, owns budgets and attempt ordering in
  `launcher.sqlite`, and issues grants. It runs on your laptop or an SSH host
  with `etude-sdk[controller]`.
- The **worker** runs training or evaluation with the base install. It delivers
  the portable record to your bucket and publishes live attempt evidence.
  `etude machine join` also uses the base install to announce a machine outbound
  to the server.
- The **server** uses `etude-sdk[server]` and Postgres to serve run state, curves,
  console tails, reports and live machine inventory (`/machines`). Shared
  deployments put the UI behind an authentication proxy or on a private network.

The controller signs an Ed25519 grant (`ServerGrant`) for one origin, run UID,
attempt, issue time and expiration, with an optional storage root, using the
private key in `ETUDE_SERVER_KEY`. Local CLI runs sign their own grants in the
parent process. The grant names its key by fingerprint (`kid`). The server
caches enrolled public keys and rereads `signing_keys` for an unknown `kid` at
most every five seconds, so unauthenticated requests cannot hold Postgres
connections. Run writes check revocation, the key's allowed storage roots and
the run's `owner` in the accepting transaction. Controller grants carry the
allocation's attempt number.
Postgres assigns local attempts a number on their first accepted push. The run row lock
fences writes to the highest accepted number. A superseded publisher stops on
`409 superseded_attempt`. Registering a new attempt clears the preceding
attempt's run and member outcomes. Previous sealed results stay available.
The run UID keeps `/runs/UID` stable across attempts and storage roots.

## Push protocol

`etude.push` defines the grants, evidence keys and request bodies shared by the
publisher, `etude machine join` and the server. Each route requires a bearer grant. Local file roots
require a loopback grant origin; a server bound beyond loopback must pin its
HTTPS origin with `ETUDE_SERVER_URL`.

| Route | Body |
| --- | --- |
| `POST /api/attempts` | `AttemptObservation` JSON with the producer sequence, execution state, progress, display context and sanitized console tail. |
| `POST /api/attempts/exit` | Controller `AttemptExit` JSON for one numbered attempt, with its recorded exit and separately confirmed delivery. The repair grant signs the body's SHA256. |
| `POST /api/files` | Bounded binary run files, including declarations, outcomes, sealed metrics and checkpoint descriptors. Headers give the run-relative key, SHA256 and modification time. |
| `POST /api/blocks` | `SealedBlock` JSON for evaluation blocks, with the index and every object's exact key, SHA256 and byte length under the grant's storage root. |
| `PUT /api/machines/{name}` | `MachineAnnouncement` JSON (up to 64 KiB) with labels, `MachineHardware` (from `etude.hardware`) and `ended`, set only by the final announcement of a clean shutdown. |

Attempt routes accept `ServerGrant`. A machine signs a fresh `MachineGrant`
for its name and server origin on each request. Its signature uses a distinct
domain. The server returns `401 invalid_server_grant` for an attempt token and
`403 server_grant_refused` for an expired grant or an origin or name mismatch.

The upsert checks key revocation, replaces the named machine's hardware and
labels, and records the heartbeat time. A clean stop also records the end
time. The next live heartbeat clears it and starts a new join. If the row
was deleted, the heartbeat recreates it.

Each attempt has one publisher. Local commands and directory or SSH workers
publish directly from the run folder. Bucket couriers publish evaluation seals
and outcomes after successful bucket delivery. The courier clears inherited
root and group member outcomes after restore, before handing over the attempt.
Directory and SSH workers clear them before starting. The last push prioritizes
the terminal observation and root outcome ahead of buffered files, and retries
within five seconds of the remaining delivery allowance.

`etude server publish ROOT --run RUN` is an explicit wait on the controller.
It reads the last allocation from `launcher.sqlite`, verifies the canonical
`run.json` UID, issues a fresh scoped repair grant, and replays retained evidence
for that allocation. A bucket exit receipt can arrive before the controller
settles the allocation or the courier finishes delivery. The exit endpoint
keeps the terminal facts separate from worker sequence and console cursors.
When a job exits before declaring a run, the same command can record the
exit retained in the controller ledger.
Existing ownership and attempt fencing apply to all repair writes. The only
storage listing happens on the publishing client for its chosen root.

## Storage and reads

The bucket holds the portable scientific record, including checkpoints, raw
Parquet and replay packs. The server uses the signed root and reads evaluation
objects by exact key with its own credentials. On ingest it probes each
object with a one-byte read outside the run lock, then commits the index and
object locators together. A report verifies each table's SHA256 and byte length
through the shared cache. These paths make zero bucket listing requests.

| Postgres table | Contents |
| --- | --- |
| `runs` | Run identity, active attempt, state, liveness and projection diagnostics |
| `attempts` | Ordered worker observations and optional repaired controller exits |
| `run_files` | Validated run files and sealed training metrics |
| `run_objects` | Evaluation object locators and fingerprints |
| `run_charts` | Projected training series |
| `reports` | Cached HTML, evaluation card chart and input revisions |
| `machines` | Each joined machine's latest announcement (labels, hardware) with its join, heartbeat and end times |

`http.py` owns the routes. `store.py` owns attempt ingest and snapshots,
`machines.py` owns machine upsert, snapshots and `/machines` rendering,
`pages.py` renders the live UI, and `schema.py` applies Alembic revisions from
`migrations/`. The server derives progress time on its own clock, projects the
receiving run after ingest and reconciles charts at startup. A custom report
loads the trusted Python declarations under `--experiments` on the server;
pushed eval blocks contribute rows, and only the declaration's rollups run as SQL.
Report builds release the Postgres snapshot before fetching registered tables
or opening DuckDB. A failed rebuild retains the last successful report.
Experiment cards read the cached chart from Postgres. Polls read its build
timestamp with the run summaries and load the chart when that version changes.

Hardware detection lives in the shared standard-library `etude.hardware` module
(used by both the eval pool and `etude machine join`, reporting
accelerators as `cuda`, `metal` or `cpu`). On `/machines`, state is derived on
read: `busy` (an active run whose `runs.machine` equals the name, whatever the
heartbeat says) → `offline` (`ended_at` set) → `stale` (`seen_at` ≥ 120s old)
→ `online`. Active runs
use the same 10-minute silent window as open experiments. Active runs whose
host matches no joined name appear in the same table as `busy`, with
`seen through its runs` under **Heartbeat**.
`/machines`, `/machines/status` and `/machines?observe=1` each read the snapshot
clock, open experiment names, machine announcements and active run summaries
in four `SELECT`s.

## Deferred

Pushed report declarations, controller machine, queue and spend updates,
server-to-worker dispatch, standalone SDK push, evaluation rollup projections
and replay serving, and workspace authorization are future work.
