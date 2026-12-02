# Etude Server architecture and protocols

This reference covers the shared Etude Server, its protocols and the roadmap
for the research layer. Authors start with
[tracking](../tracking.md) and [launcher](../launcher.md).

## Three roles

The same three roles serve a team deployment or a local setup.

1. **Controller (your laptop or SSH host).** Holds provider keys, bucket write
   credentials, spending limits and launch authority (`launcher.sqlite`,
   `etude run`, `etude launch`, `etude controller`). Provider credentials never
   reach the shared server.
2. **Server (a shared Postgres web service in the cloud or locally).** Serves
   live run state, curves, console tails and reports. It reads evaluation tables
   from the team's bucket by registered key. The research layer builds on the
   same service and database.
3. **Worker (local or rented compute).** Runs training and evaluation on the
   base install, delivers bulk artifacts to the bucket, and pushes observations
   and object locators to the server.

The Etude Server runs via `etude server run` (with schema migrations via
`etude server upgrade`) and receives pushes at `ETUDE_SERVER_URL`. The SSH
controller role uses `etude controller` (`controller set`, `unset`, `run`,
`upgrade`).

Solo development runs the same server binary against a local Postgres instance
(`ETUDE_SERVER_URL=http://127.0.0.1:8765`), with no separate SQLite
bucket-scanning view. A team deploys the same server to a shared host (for
example Fly.io + Neon Postgres) and points every controller and workstation at
its HTTPS origin.

`src/etude/server/http.py` serves HTTP. `store.py` owns ingest and committed
snapshots, and `pages.py` renders the live pages. `schema.py` applies Alembic
revisions from `migrations/`. Create a fresh development database for this
UID-keyed revision of the unreleased `observation_store`. Live pages and
offline reports share the packaged charts and styles in `src/etude/page_assets/`.
The server commands in `src/etude/cli.py` are the only entry points into
`etude.server` from the rest of the package.

The baseline serves one shared workspace. Put an authentication proxy or
private network in front of it for team access, including for report refresh.
The planned spaces model extends this to private workspaces and public
read-only runs, reports, leaderboards and replays.

### Fundamental commitments

1. **Bring Your Own Bucket (BYOB).** Canonical bulk artifacts — checkpoints,
   raw `TABLE.parquet`, and `blobs.zip` — stay in the team's S3 or R2 bucket.
   The server never forces terabytes into Etude-managed storage,
   avoids cross-cloud bulk copies, and leaves every artifact readable without
   Etude.
2. **Same binary hosted or self-hosted.** One server binary and Postgres schema
   serve local and shared deployments. The same design carries forward to
   multi-tenant hosted Etude and self-hosted deployments inside a team's VPC.

## Three-tier storage and Parquet/DuckDB layer

Per-laptop bucket scans and local
`~/.etude/statsdb/*.duckdb` caches break down as buckets grow: listing hundreds
of thousands of keys delays first paint by minutes, and downloading raw eval
Parquet and blob packs fills developer disks. At the same time, copying raw
evaluation tables into Postgres `BYTEA` rows does not scale to tens of
thousands of games.

The roadmap builds on three storage tiers. The baseline commits observations
and training evidence to Postgres and uses DuckDB to build reports from
registered Parquet tables. Incremental rollup digestion, replay reads,
compaction and the research layer are planned work.

| Tier | Owns | Contract |
| --- | --- | --- |
| **Object store (R2 / S3)** | Model checkpoints and weights, `out/`, eval `blobs.zip` (replays), raw eval `TABLE.parquet`, canonical training `.blk` backups. | Portable scientific record. The server uses exact keys for evaluation objects and retains training metric blocks for projection. |
| **Postgres** | **Catalog and live relational truth:** spaces (`public`/`private`), author and human/agent provenance, runs, attempts, stall-aware liveness (`phase`, `last_progress_at`), console tails, checkpoint URIs and digests, precomputed training chart projections, incrementally digested eval rollups and tournament tables, `etude gate` verdicts, cached reports, and the research ontology (Inquiries, Control Cohorts, Findings, Recommendations). | Sub-50 ms page reads and atomic per-run fencing (`FOR UPDATE`). Stores exact object-store keys and `(offset, size_bytes)` blob spans for every sealed eval block. |
| **Server-side DuckDB** | **Analytical digestion and ad-hoc SQL** inside or beside the Etude Server, backed by a bounded, self-evicting disk cache. | Reads object storage **only by exact keys from Postgres** (zero bucket `LIST` calls) for deep SQL over raw `TABLE.parquet` and optional post-run compaction of a finished run's small `blocks/*/TABLE.parquet` files into one sorted Parquet shard. |

### Why `eval/block.py` maps cleanly to push digestion

Etude's evaluation writer ([evaluation.md](evaluation.md)) already writes
disjoint, lock-free `blocks/WRITTEN.WRITER/` folders that separate small
pre-aggregated totals from bulk rows and replays:

- **`block.json` (small index):** committed to Postgres `run_files` in the
  same transaction as the block's `run_objects` rows, once each object is
  verified readable in storage (one 1-byte range read per object).
- **`*.parquet` (`TABLE.parquet` and `ROLLUP.parquet`) + `blobs.zip` (bucket
  objects):** uploaded once by the courier to the object store and recorded
  in Postgres `run_objects` by exact key, SHA256 and byte length against the
  grant's signed `storage_root`. Every row belongs to a committed block. Normal page loads never touch them. Baseline
  reports fetch registered Parquet tables on demand by exact key with SHA256
  verification and local caching (zero bucket `LIST` calls). In Phase 1, the
  server digests `ROLLUP.parquet` from the object store by exact key into
  Postgres summary tables (deduplicating retried matches by newest block and
  folding `partial_totals` for millisecond scorecards and gate verdicts),
  serves single game replays via one HTTP Range read against `blobs.zip`, and
  runs ad-hoc SQL in server-side DuckDB over indexed `TABLE.parquet` keys.

Lock-free block writers stay untouched (no single-file CAS contention on eval
workers). When a finished eval run accumulates many small blocks, an optional
server background task compacts its `TABLE.parquet` files into a single sorted
shard and updates the run's Postgres pointer.

## Actor protocols

All writes are unidirectional and idempotent. A server outage must never abort
training, block canonical bucket delivery, or delay machine cleanup.
The diagram includes the planned controller pushes and research layer.

```text
  Controller (keys, budgets, launcher.sqlite)
       │  intent, visibility, provenance, spend, grants
       ▼
  ┌──────────────────────────────────────────────────────────┐
  │                      Etude Server                        │
  │   HTTP Ingest ──► Postgres (catalog, charts, rollups,    │
  │                   gates, inquiries, findings, reports)   │
  │                        │                                 │
  │                        ▼ (key-addressed, on demand)      │
  │                  Server DuckDB ──► Object Store (R2/S3)  │
  └──────────────────────────────────────────────────────────┘
       ▲                                       ▲
       │ scoped push (observations,            │ canonical bulk
       │ metrics, block.json, object locators) │ (weights, .blk,
       │                                       │  *.parquet, blobs.zip)
  Worker / Eval Runner / Standalone track() ───┘
       ▲
       │ pure Python (train(config) / play(match) / play_batch(matches, emit))
  Author Training & Eval Job Code
```

### Controller -> Server

The controller signs an attempt-scoped grant for each launched worker.
The parent of a local CLI run signs its own grant and starts the same
publisher against its run directory. The publisher waits for `run.json` to
carry the granted UID. The server verifies the grant before reading any
evidence. The signed `run_uid` identifies the run from its first push.
Retries and resumes retain it across storage roots. The UID keys the run's
rows, evidence, projections and `/runs/UID` links; the address is display,
declaration checks and storage layout, and two UIDs may share it. The grant
also signs the attempt's allocation number (`RunAttempt.number`, or the local
parent's durable count under the run-directory claim). Under the run row lock
the greatest accepted number owns console, liveness, mutable files and outcome.
A lower number may add immutable sealed evidence and fill what that evidence
needs when it is missing: the run's or a declared member's declaration,
environment and tournament records, its own writer record and unseen
checkpoint descriptors. Clock definitions merge by name across every
declaration of a UID, whichever allocation or copy sent it, so retained rows
keep their axes; a known clock redeclared with a different kind is a
conflict. The current declaration owns every other field. Training readers order
writers by the allocation number recorded on each `RunWriter`. Legacy writers
come first in start order. Curves stay consistent across host clocks and
delivery orders. The checkpoint descriptor records the allocation that saved
it. At a reused ordinal, selection uses the greatest producer allocation,
with wall time ordering older records without a number. Historical eval seats
can resolve any retained descriptor by checkpoint key and digest. Coverage
and report rows use the same winning seal for each match.
File roots require both a loopback grant origin and a
loopback listener. Set `ETUDE_SERVER_URL` on a shared server to pin the
accepted origin. The controller keeps provider credentials and answers
launcher queries from its own database.

Phase 2 adds controller-to-server pushes for experiment and run intent,
queue, placement and spend. Later phases add users, provenance and spaces.

### Worker (training) -> Object Store and Server

- **Object store:** `Courier` delivers canonical checkpoints, save-state and
  sealed `.blk` files unchanged.
- **Server (attempt-scoped `ServerGrant`, with optional signed `storage_root`):**
  - `POST /api/observations` — coalesced `AttemptObservation`: `phase`,
    `started_at`, `progress_idle_seconds`, `clocks`, `tally`, `outcome`, `cause`,
    `exit_code`, display `AttemptContext` and incremental sanitized console tail.
    The worker measures idle time with its monotonic clock from the first
    tracking report in `etude-result.json` or the latest clock or tally change.
    Postgres derives `last_progress_at` on its own clock and uses it with the last
    push to distinguish `stalled` from `no end recorded`. A replacement attempt
    starts with no progress timestamp. A successful exit reads `finished`.
    The publisher's closing observation carries its evidence selection and
    any retryable or refused seals. Postgres retains that delivery fact on
    the signed attempt and resolves it against admitted seals, including a
    metric block that covers the same writer and sequences. The run page,
    poll and report use the same projection. A successful run's evidence is
    complete when every attempt the server has seen confirms its own
    selection and every known gap is resolved; a replacement's receipt never
    accounts for its predecessor's files. An allocation number the server
    never saw is not flagged. A refusal shows **Evidence incomplete**. A successful
    outcome received without its closing observation leaves delivery
    unconfirmed. On the run page, delivery in progress becomes unconfirmed
    after ten minutes of silence.
  - `POST /api/observations/file` — allowlisted portable evidence (`run.json`,
    `outcome.json`, writer records, sealed `.tail`/`.blk` metric blocks,
    checkpoint *descriptors* with URI and SHA256; never model weights or
    Parquet bytes).
  - `POST /api/observations/block` — a metric block above the inline limit
    carries its exact key, byte length and SHA256 under the signed storage root.
    The server reads and verifies it through the shared cache outside the run
    lock. Postgres retains only its locator and coverage metadata. The same
    endpoint accepts a sealed eval block as a
    `BlockObservation`: the exact `block.json` text with its `key`, `sha256`
    and `modified_at`, and each `blocks/NAME/*.parquet` and
    `blocks/NAME/blobs.zip` it names (`key`, `sha256`, `size_bytes`,
    `modified_at`) under the grant's signed `storage_root`. The server checks
    the objects against the index's own file list (422 on mismatch), probes
    storage outside the run lock, then takes the lock once to commit the
    index and its `run_objects` rows together. One lookup reads the prior
    file receipt and the prerequisites, including the root declaration for a
    group member. The publisher retries while a declaration, environment or
    required tournament record is missing. When the current attempt re-sends a
    sealed block from a new root, the server verifies every replacement against
    the retained SHA256 and byte length before it changes the locators together.
- **Standalone SDK (`track()`, Phase 3):** will use the same HTTP push protocol
  with a scoped project/run token for schedulers and notebooks that run outside
  the Etude CLI.

### Eval Job <-> Eval Runner -> Object Store and Server

- **Eval Job (author code):** synchronous `play(match)` or
  `play_batch(matches, emit)` with zero knowledge of object storage, DuckDB,
  Postgres or HTTP.
- **Eval Runner:** owns the persistent eval worker pool, stages matches locally,
  computes `partial_totals`, and seals immutable blocks:
  1. Uploads `blobs.zip`, `*.parquet` (`TABLE.parquet` and `ROLLUP.parquet`)
     and `block.json` to the object store through the courier.
  2. In a bucket session, the courier sends each delivered block in one
     `POST /api/observations/block` after each successful delivery pass. It
     sends delivered member outcomes, including members without new blocks,
     before the root outcome. The root outcome must match the delivered
     snapshot. The attempt journal identifies its writer. The courier
     remembers acknowledgements for the attempt and retries its last push
     for up to 5 seconds, within the remaining delivery allowance. Directory
     sessions publish directly from the worker. Publishers resolve the host's
     tracking directory. Publishers and the loopback server open regular files
     without following symlinks inside a run. The server reads 1 byte of
     each object directly from storage before committing the block. It
     returns 409 while an object is missing, which the publisher retries,
     and leaves no rows. A storage fault such as missing credentials or SDK
     support is logged, answered with 503 and kept in `runs.block_error`,
     shown on the run until the current attempt publishes a block whose
     objects pass the storage probe or a newer attempt starts.
  3. (Phase 1) Digests `ROLLUP.parquet` from the object store by exact key into
     Postgres summary tables and evicts local scratch and delivered blocks
     immediately after canonical upload and server acknowledgement so
     evaluation hosts do not fill disk.

### Server -> Object Store

- Read-only and strictly key-addressed via Postgres metadata (zero `LIST`
  operations), using credentials from the server's environment.
- Touched only for: (1) one-byte range probes when committing `block.json`, (2)
  verified, locally cached reads of oversized metric blocks and registered
  `*.parquet` tables for reports, plus `ROLLUP.parquet` digestion (Phase 1), (3)
  single-replay HTTP Range reads from `blobs.zip`, and (4) ad-hoc DuckDB SQL
  queries over raw `TABLE.parquet` and optional post-run Parquet compaction.

## Custom dashboards: static-bundle applets

Coding agents make domain-specific viewers (game replay browsers, blind A/B
arenas, model family trees, one-off investigation dashboards) cheap to build,
without turning the Etude Server into a multi-tenant Python PaaS:

- **Static bundles only.** A custom applet is a versioned static bundle
  (`dist/` HTML, JS and CSS) uploaded to object storage and indexed in Postgres
  (`etude app publish`), served in a sandboxed iframe at `/apps/<name>/` or
  embedded inside an Experiment or Inquiry page. Publishing or rolling back an
  applet requires no server redeploy and executes no arbitrary Python on the
  server.
- **Read-only data API.** Applets inherit the viewer's space authorization and
  read exclusively through the server's HTTP API: Postgres summaries/charts,
  single-blob HTTP Range reads from `blobs.zip`, and memory/time-bounded
  read-only DuckDB SQL over that space's indexed Parquet tables.
- **External compute stays external.** Interactive features that need live
  server-side compute (such as live policy inference to play against a bot) run
  as separate services that call Etude's API rather than inside the Etude
  Server process.

## Server report reads

The `server` extra includes Postgres, Alembic and the S3 client for bucket
probes; DuckDB is in the base package for building evaluation reports. The
server shares a client per bucket and resolves each grant's signed run prefix
before reading the object. A build copies the report's evidence and registered
object locators from a Postgres snapshot. Evaluation groups supply their
member folders from their run declarations. JSON row tables are immutable and
are read by their stored digest on demand. The build releases the snapshot
connection before fetching tables or opening DuckDB.
The scope includes the experiment, its `Report.include` experiments and the
run and checkpoint records needed to resolve relative seats. A saved report
records the revisions of its inputs. The next visit after any input changes
builds again and retains the last successful page if that build fails.
Only the current allocation's outcome can close a run in the report. Each
evaluation outcome records the allocation that produced it; a group member's
outcome carries its group's allocation, and a training outcome's allocation
is that of the writer it names. Registering a replacement clears the
previous outcome while preserving its sealed results, and an earlier
allocation's outcome republished by a retry never closes the replacement.
Chart projections have their own revisions, so a panel refresh leaves saved
reports that include that experiment cached.
An explicit refresh returns 404 while waiting for run files, 500 on a
declaration or render error, and 503 when Postgres or registered evaluation
storage cannot serve the evidence.

Each attempt has one publisher. The session worker publishes from disk for
directory and SSH work. In bucket sessions the courier starts bootstrap
publishers after storing the start receipt and spawning the worker. Each
session publisher waits for its attempt to start, including for work placed
through the inbox. It then streams state, console, metadata and sealed training
metrics from disk. Evaluation blocks, oversized training blocks and outcomes
follow successful bucket delivery. Local CLI commands use the same publisher,
with progress from the job's output directory and a short-lived grant signed
in the parent process.
The final flush sends the root outcome and confirms which required seals arrived.

The publisher signs the allocation number. The server registers it under the
run's row lock and uses the greatest number it has accepted. An older attempt
can still send sealed evidence even if its first push follows a retry. The
server refuses a second attempt ID at the same number.

Ingest projects the receiving run and queues a background refresh for
siblings with changed panels or unfinished projections. Startup reconciles
projections in the background. **Refresh report** reconciles synchronously.

## Baseline status and phased roadmap

| Phase | Scope | Status |
| --- | --- | --- |
| **Baseline (`fdba33`)** | One Postgres-backed Etude Server (`src/etude/server/`, `etude server run`/`upgrade`) for both solo and team setups with `ChartIndex` and `etude view` retired; 6-table push store (`runs`, `run_files`, `run_objects`, `run_charts`, `attempts`, `reports`); signed attempt ordering for both local CLI (`etude run`/`train`/`eval`) and launched runs; offline HMAC `ServerGrant` with signed `storage_root`; one `AttemptPublisher` per attempt; probe-gated BYOB `run_objects` locators with verified cached bucket reads for reports; `last_progress_at` for stall liveness; role-based packaging (base + `[controller]` + `[server]`) and `etude controller` commands. | Target baseline for PR #140. |
| **Phase 1: Eval rollup digestion & R2-indexed DuckDB** | Digest `ROLLUP.parquet` from the object store by exact key into Postgres summary tables for instant scorecards; add bounded-cache server-side DuckDB for ad-hoc SQL, Range-read replays and post-run Parquet compaction; evict local eval scratch after ack. | Follow-up task (`etude`). |
| **Phase 2: Controller intent & spend push** | Push controller intent, queue/placement/spend updates, pushed report declarations and controller-side replay (including stored-run publishing) to the server; restore the Machines view from pushed controller state. | Follow-up task (`etude`). |
| **Phase 3: Standalone SDK push & `etude gate`** | Direct `track()` push with project/run tokens for external schedulers; frozen Control Cohorts, typed metric roles (`objective`, `guard`, `requirement`, `invariant`), noise-calibrated verdicts (`PASS`/`FAIL`/`INVALID`), mid-flight annotations and forecast overlays. | Follow-up task (`etude`). |
| **Phase 4: Unified research app & community spaces** | Spaces with `public`/`private` visibility and per-space BYOB bucket config, author/agent provenance and `users/<handle>/` namespaces, Inquiry DAG (`refines`), Curated Findings, Recommendation ledger, community policy submissions and static-bundle plug-in applets over the read-only data API. | Follow-up task (`b7b06c` / Studio convergence). |
| **Deployment (`manabot`)** | Provision Fly.io + Neon Postgres for the shared Manabot server, update `manabot/pyproject.toml` to role extras, configure `ETUDE_SERVER_URL`/`ETUDE_SERVER_SECRET`, run `etude server upgrade`, verify live Colab L4 runs pushing curves and evals, and measure Neon warm/cold latency. | Follow-up task (`manabot`). |
