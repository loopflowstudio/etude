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
publisher, `etude machine join` and the server. All four routes require a bearer
grant. Local file roots require a loopback grant origin and listener. A server
bound beyond loopback must pin its public HTTPS origin with `ETUDE_SERVER_URL`.

| Route | Body |
| --- | --- |
| `POST /api/attempts` | `AttemptObservation` JSON with the producer sequence, execution state, progress, display context and sanitized console tail. |
| `POST /api/files` | Bounded binary run files, including declarations, outcomes, sealed metrics and checkpoint descriptors. Headers give the run-relative key, SHA256 and modification time. |
| `POST /api/blocks` | `SealedBlock` JSON for evaluation blocks, with the index and every object's exact key, SHA256 and byte length under the grant's storage root. |
| `PUT /api/machines/{name}` | `MachineAnnouncement` JSON (up to 64 KiB) with labels, `MachineHardware` (from `etude.hardware`) and `ended`, set only by the final announcement of a clean shutdown. |

Attempt routes accept `ServerGrant`. `PUT /api/machines/{name}` requires
a `MachineGrant` signed per request with the machine's enrolled Ed25519 key.
The grant names the machine and uses a distinct signing domain from attempt
grants. The upsert checks key revocation in its transaction. The name is the
machine's key. Every announcement is
an idempotent upsert of `machines(name, labels, hardware, joined_at, seen_at,
ended_at)` that sets `seen_at`, sets `ended_at` only when `ended` is true, and
restarts `joined_at` after an end, so a server restart or
wiped `machines` table recovers on the next heartbeat with no 404 re-register
branch. `ServerGrant` tokens are rejected with `401 invalid_server_grant`;
expired grants or origin/name mismatches return `403
server_grant_refused`.

Each attempt has one publisher. Local commands and directory or SSH workers
publish directly from the run folder. Bucket couriers publish evaluation seals
and outcomes after successful bucket delivery. The courier clears inherited
root and group member outcomes after restore, before handing over the attempt.
Directory and SSH workers clear them before starting. The last push retries for
up to five seconds within the remaining delivery allowance. Use `etude report`
to read canonical evidence for a run that finished during a server outage.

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
| `attempts` | Ordered attempt records with the latest progress and console |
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
loads the trusted Python declarations under `--experiments` on the server.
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

Stored-run publishing, pushed report declarations, controller machine/queue/spend
updates, server-to-worker dispatch, standalone SDK push, evaluation rollup
projections and replay serving, and workspace authorization are future work.
