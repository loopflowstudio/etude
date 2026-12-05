# Plan: Thin HTTP Client CLI, Outbound Machine Pull-Dispatch, and Removal of `launcher.sqlite`

Slice 4 of the Server-as-Control-Plane architecture. Turns `etude` into a stateless thin HTTP client against `ETUDE_SERVER_URL`, adds outbound HTTPS pull-dispatch for joined owned machines (`etude machine join`) with zero SSH, and deletes `launcher.sqlite`, `etude controller`, SSH launching, `DirectoryJournal`, and `etude.recovery`.

---

## Outcome & Demo

**User-visible outcome:**
1. Owned hosts (such as a Mac Mini behind NAT) enroll via one-time token (`etude server token create --pool NAME` + `etude machine join --token ...`), poll outbound over HTTPS, claim queued work matching their pool, labels, and hardware, run jobs in an isolated child process with `ETUDE_SERVER_*` stripped, stream live console/metrics/inline eval Parquet to Etude Server, and obey server cancel and drain directives returned on heartbeats — zero SSH required.
2. Remote and pool CLI commands (`launch`, `queue`, `run --pool/--rent/--gpu`, `status`, `runs`, `wait`, `cancel`, `logs`, `machines`, `terminate`, `limits`, `limit set|unset`, `pools`, `pool add|on|off|startup`, `ondemands`, `ondemand add|max|startup|image`, `providers`, `provider set`, `storages`, `storage add`, `default`, `rent`, `availability`, `usage`, `source`, `fetch`) are thin `OperatorGrant`-authenticated HTTP calls to `ETUDE_SERVER_URL`. When `ETUDE_SERVER_URL` is unset, remote commands guide cleanly to the local embedded-Postgres `etude server`. Standalone local `etude train`, `etude eval`, `etude smoke`, `etude check`, `etude report`, and `etude guide` work with zero server and zero database.
3. The dual-controller stack (`launcher.sqlite`, `etude controller`, `[controller]` extra, SSH host launching, `DirectoryJournal`, `etude.recovery`) is deleted whole. Only base `etude-sdk` and `etude-sdk[server]` remain.

**Concrete headless acceptance check (end-to-end demo):**
```bash
# 1. Start local embedded-Postgres Etude Server (Process 1, zero cloud/bucket keys)
export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
uv run --extra server etude server upgrade
export ETUDE_SERVER_KEY="$(uv run --extra server etude server key create --owner alice)"
export ETUDE_SERVER_URL="http://127.0.0.1:8765"
uv run --extra server etude server run &

# 2. Configure pool, spending limit, and enroll a joined host behind NAT (zero SSH)
uv run etude pool add mini --slots 1
uv run etude limit set demo --max-usd 1.00
join_token="$(uv run --extra server etude server token create --owner alice --machine mac-mini --pool mini)"
ETUDE_HOME="$tmp/worker-home" ETUDE_SERVER_URL="$ETUDE_SERVER_URL" \
  uv run etude machine join --token "$join_token" --label m4 &

# 3. Launch a training + eval experiment via thin HTTP CLI, wait, verify Status tab & limits
uv run etude launch examples/prototype.py --experiment demo --pool mini
uv run etude wait --experiment demo
uv run etude status --experiment demo
uv run etude logs --experiment demo
uv run etude machines
# Verify experiment Status tab (/experiments/demo) shows the stored $1.00 limit,
# current commitment (including admitted/queued work before evidence arrives),
# run state, and streamed console/metrics/eval results; verify child job saw zero ETUDE_SERVER_* vars.

# 4. Verify standalone local commands with ETUDE_SERVER_URL/ETUDE_SERVER_KEY unset
env -u ETUDE_SERVER_URL -u ETUDE_SERVER_KEY uv run etude check examples/prototype.py
env -u ETUDE_SERVER_URL -u ETUDE_SERVER_KEY uv run etude smoke examples/prototype.py
```

---

## Source of Truth & Affected Surfaces

**Canonical store:** Postgres (managed by `etude server upgrade` via Alembic migrations under `src/etude/server/migrations/versions/`). New forward migration `owned_machine_dispatch.py` (`down_revision = "control_plane"` — `control_plane.py` is already merged and frozen):
- `machines.drain_requested_at timestamptz` — per-machine drain flag (mirrors `cancel_requested_at` / `terminate_requested_at`).
- `pools.storage text REFERENCES storages(name)` — optional S3/R2 bucket for durable checkpoints/outputs on an owned pool.
- `launcher_runs.required_labels text[] NOT NULL DEFAULT '{}'` — label selector for owned-pool placement.
- `launcher_attempts.storage_grant bytea` and `launcher_attempts.dispatched_at timestamptz` — AES-256-GCM wrapped bucket `Grant` minted by the provisioner for storage-backed pools without exposing bucket keys to Web.

**Process split (preserved strictly):**
- **`etude server run` (Web):** Holds only `ETUDE_SERVER_DATABASE_URL` (or local `$ETUDE_HOME/postgres`) and `ETUDE_SERVER_ENCRYPTION_KEY`. Zero cloud or bucket credentials. Serves UI, evidence ingest, `OperatorGrant` control-plane API, and `MachineGrant` pull-dispatch.
- **`etude server provisioner` (Provisioner):** No HTTP listener. Sole composition point for all 6 cloud drivers (`runpod`, `vast`, `lambda`, `lium`, `ec2`, `colab`) and bucket credentials (`etude.server.secrets` / `etude.aws`). Drives `Scheduler` against `PostgresLauncherStore` for `kind='rented'` sessions only, refreshes cached offers, settles `billing_hours`, and mints encrypted `storage_grant`s for claimed owned attempts in storage-backed pools.
- **`etude machine join` (Owned host):** Holds only `$ETUDE_HOME/machine.json` (`0600`, `role=machine` key). Polls outbound over HTTPS: `PUT /api/machines/{name}`, `POST /api/machines/{name}/claim`, `GET /api/machines/{name}/sources/{sha256}`, `POST /api/machines/{name}/attempts/{attempt_id}/finish`. Spawns isolated `[sys.executable, "-m", "etude", "worker", str(session_dir)]` child processes with `ETUDE_SERVER_*` stripped; the child reads only its scoped `AttemptGrant` from `session/.server/<attempt>.json` and streams live evidence/inline eval Parquet via `AttemptPublisher`.
- **CLI (`etude` / `etude.launch.client`):** Stateless `ServerClient` making `OperatorGrant`-signed requests (`GET`, `POST`, `PUT`, `DELETE`, signing full path + query string + body SHA256). Imports zero cloud providers, zero `Scheduler`, zero Postgres/SQLite, zero SSH.

**New & extended HTTP routes on `etude server run`:**

| Route | Auth | Purpose & key error/absent states |
| --- | --- | --- |
| `POST /api/machines/join` | `Bearer etudejoin_…` | Redeems token, mints `role=machine` key, binds `join_tokens.pool` onto `machines.pool` (auto-creating missing `Pool(name)` with `slots=1`; `409 machine_name_in_use` if rented). |
| `PUT /api/machines/{name}` | `MachineGrant` | Accepts `MachineHeartbeat` (with optional `active_attempts: tuple[str, ...] \| None`), settles missing/ended attempts on `{name}` as `lost/machine_lost`, returns JSON `MachineDirectives(pool, slots, drain, cancel_attempts, work_waiting)`. |
| `POST /api/machines/{name}/claim` | `MachineGrant` | Atomically locks `machines` + claims one queued `launcher_runs` row matching `pool`, `required_labels <@ labels`, CUDA hardware (`runtime.cuda` requires `accelerator == 'cuda'`), `not pool.off`, `drain_requested_at IS NULL`, `open_attempts < pool.slots` via `FOR UPDATE SKIP LOCKED`. Unwraps run owner's active `operator` key to mint `AttemptGrant` (records dispatch diagnostic and returns empty claim if missing). Returns `ClaimResponse(assignment, pending)`. |
| `GET /api/machines/{name}/sources/{sha256}` | `MachineGrant` | Streams `source_archives.body` only if `{name}` holds an open attempt referencing `sha256` (`403` otherwise, `404` if absent). |
| `POST /api/machines/{name}/attempts/{id}/finish` | `MachineGrant` | Idempotently settles an owned attempt owned by `{name}` when a worker exits abnormally before `AttemptPublisher` flushes terminal `phase="done"` (`403` on machine mismatch, `404` if unknown). |
| `POST /api/attempts` (extended) | `AttemptGrant` | For `kind='joined'` machines, mirrors `started_at`, `clocks`, `tally`, and terminal `phase="done"` (`outcome`, `cause`, `exit_code`, `finished_at`) onto `launcher_attempts`, closing `sessions.ended_at` when no open attempts remain on that machine. |
| `GET /api/status` (extended) | `OperatorGrant` | Adds `default_target`, `pools` (with member machines & `off`), and `machines` (joined + active rentals) alongside existing `storages`, `providers`, `ondemands`, `spending`, `runs`, `rentals`, `diagnostics`. |
| `PUT /api/pools/{name}` | `OperatorGrant` | Create/update `Pool` (`slots`, `off`, `storage`, timing allowances; `404 storage_not_found`, `409` on on-demand name clash). |
| `PUT /api/default` | `OperatorGrant` | Set `default_pool` / `default_rent` (`Target`). |
| `DELETE /api/limits/{experiment}` | `OperatorGrant` | Remove spending ceiling (`404 limit_not_found`). |
| `POST /api/machines/{name}/drain` & `/undrain` | `OperatorGrant` (+ UI `POST /machines/{name}/drain\|undrain`) | Set/clear `machines.drain_requested_at` (`404 machine_not_found`, `409 machine_not_joined`). Browser form checks same-origin + `Sec-Fetch-Site`. |
| `PUT /api/machines/{name}/pool` | `OperatorGrant` | Server-authoritative pool assignment for a joined machine (`404` if machine or pool absent, `409` if rented). |
| `POST /api/ondemands/{name}/rent` | `OperatorGrant` | Record manual kept rental (`hours`, optional `max_usd`) using cached offer for provisioner acquisition. |
| `POST /api/quote` & `POST /api/launch` (extended) | `OperatorGrant` | Accept `pool`, `rent`, or both (resolving `default_target` when omitted), `queued`, `labels`, `declaration`, and `resume=True` runs. Enforce `max_hours` for pools and `max_usd` + spending limit for rentals. |
| `GET /api/runs` | `OperatorGrant` | Filtered `RunStandings` (`experiment`, `job`, `done`, `ids`) returning `Standing` (`RunRecord` + `Status`) and `finishing` run IDs. |
| `GET /api/logs` | `OperatorGrant` | Filtered `LogSnapshot` (`run`, `machine`, `experiment`, `job`) merging `log_streams`, `attempts.observation->console`, and `diagnostics`. |
| `GET /api/usage` | `OperatorGrant` | Filtered `Usage` (`run`, `machine`) from Postgres `transfers`. |
| `GET /api/machines` | `OperatorGrant` | Full machine status list (`all=0\|1`) covering joined hosts and active/ended rentals. |

**Key consumers & behavior when server is absent:**
- `etude.launch.client`: Thin `ServerClient` + module functions (`queue`, `launch`, `quote`, `status`, `wait`, `cancel`, `logs`, `fetch`, `usage`, `standing`, `limit`, `limits`, `default`). `standing()` returns `()` when `ETUDE_SERVER_URL`/`ETUDE_SERVER_KEY` are unset so `etude.experiment.observe()` works offline. All other remote client calls raise a `LauncherError` with a tailored `fix=` pointing to local embedded Postgres (`etude server upgrade` / `run` / `provisioner`, inspecting whether `$ETUDE_HOME/postgres` exists) or a hosted `ETUDE_SERVER_URL`.
- `etude.launch.rental`: `AutomaticRental` (`etude run --gpu MODEL`) matches against the server's configured `ondemands` and cached offers via `GET /api/status` (using `canonical_gpu`/`gpu_for`), auto-registering an on-demand via `PUT /api/ondemands/{name}` when a matching provider exists, with zero direct cloud API calls from the laptop.
- `etude.launch.smoke`: `smoke_train()` runs `etude.launch.worker.attempts.run()` directly in a temporary session directory inside `smoke_home`, with zero database and zero server.
- `etude.reconciler.*` (`advance.py`, `complete.py`, `declarations.py`, `source.py`): Submit declarations via `POST /api/experiments` (or inline in `/api/launch`), poll `GET /api/runs` + `GET /api/logs` during `etude run`, resolve bare `--source NAME` via server only when `ETUDE_SERVER_URL` is configured.
- `etude.server.pages` & `etude.server.machines`: `/machines` renders joined machine state (`online`, `draining`, `busy`, `stale`, `offline`), pool, and Drain/Resume controls. `/experiments/NAME` Status tab displays spending limit and current commitment including queued/admitted runs before worker evidence arrives.

---

## Boundaries & Security

- **Security review required:** Run `lf security-review` before publishing. This change adds `role=machine` pull-dispatch routes, unwraps owner `operator` keys in Web to sign `AttemptGrant`s, hands off encrypted bucket `Grant`s from Provisioner through Postgres to Web, extends `OperatorGrant` with `DELETE` + signed query strings, adds browser Drain/Undrain forms, and isolates job subprocess environments.
- **Least-privilege machine isolation:**
  - `role=machine` keys authorize only `PUT /api/machines/{name}`, `POST /api/machines/{name}/claim`, `GET /api/machines/{name}/sources/{sha256}`, and `POST /api/machines/{name}/attempts/{id}/finish` for their pinned `machine_name`, checking revocation in Postgres on every request.
  - Pool membership is strictly server-authoritative (`join_tokens.pool` or `OperatorGrant` `PUT /api/machines/{name}/pool`); a joined host cannot self-assign its pool.
  - Source archive downloads verify the requesting machine currently holds an open attempt for that exact `sha256`.
  - Joined hosts strip all `ETUDE_SERVER_*` variables before spawning `etude worker` (in addition to `attempts._lay_out()` allowlisting job env vars). Child workers receive only the per-attempt `AttemptGrant` at `session/.server/<attempt>.json` (`0600`).
- **Two-process secret boundary:** `test_layout.py` continues enforcing that Web modules (`http.py`, `store.py`, `pages.py`, `machines.py`, `control.py`) never transitively import `secrets.py`, `provisioner.py`, `etude.launch.provisioner.providers.*`, or `websockets`. For storage-backed pools (`pools.storage IS NOT NULL`), the provisioner mints the scoped S3/R2 `Grant`, wraps it with `EncryptionKeyring` (AAD `[attempt_id, machine, storage]`), and stores ciphertext in `launcher_attempts.storage_grant`; Web unwraps and delivers it on claim without ever holding bucket credentials. Pools without `storage` dispatch in 1 round-trip with no provisioner needed.
- **Recovery & liveness bounds:**
  - Heartbeat interval: 5s while running attempts or actively polling a pool (bounded cancel latency <= 5s), 30s when idle without a pool.
  - Stale joined-machine sweep: open `launcher_attempts` on joined hosts whose `seen_at < now - 120s` (or `ended_at IS NOT NULL`, or omitted from `heartbeat.active_attempts` after a 15s claim grace window) settle as `outcome='lost', cause='machine_lost'` so retryable runs re-queue automatically even when `etude server provisioner` is not running.
  - `PostgresLauncherStore.unsettled_sessions()` filters `m.kind = 'rented'` so `Scheduler.tick()` never invokes cloud drivers on joined machines.
- **Payload & startup pins:**
  - `POST /api/launch` stays capped at 32 MiB; `POST /api/quote` at 1 MiB; machine/config requests at 64 KiB; `source_archives` at 32 MiB.
  - Worker startup import pin (`etude worker <dir>`) stays <= 41 `etude.*` modules (zero `etude.server`, `scheduler`, `client`, `numpy`, `duckdb`, `websockets`, `cryptography`). Thin CLI (`etude pools`) drops from 77 modules to ~20 modules; new layout test enforces `etude.launch.client` never transitively imports `scheduler`, `providers`, `etude.server`, `psycopg`, `websockets`, or `sqlite3`.

---

## What Goes

**Deleted source files & directories:**
- `src/etude/launch/database.py`
- `src/etude/launch/migrations/` (all `.sql` files and `released.json`)
- `src/etude/launch/remote_controller.py`
- `src/etude/launch/ssh.py`
- `src/etude/launch/ssh_boot.py`
- `src/etude/launch/openssh.py` (inline the 10-line ephemeral rented-pod `ssh` argv directly into `src/etude/launch/provisioner/providers/lium/machines.py`)
- `src/etude/launch/storage/disk.py` (`DirectoryJournal`)
- `src/etude/launch/startup.py` (`ProcessStart`)
- `src/etude/launch/worker/remote.py`
- `src/etude/launch/provenance.py`
- `src/etude/recovery.py`
- `hatch_build.py`
- `scripts/release_migrations.py`

**Deleted commands, extras, symbols & branches:**
- `etude controller` (`show`, `set`, `unset`, `run`, `upgrade`), `etude machine add`, `etude push run`
- `[project.optional-dependencies].controller` in `pyproject.toml` (move `websockets>=15,<17` into `server`; update `dev` group to `etude-sdk[server]`; remove `[tool.hatch.build.hooks.custom]`; re-lock `uv.lock`)
- `.lf/config.yaml` `release_migrations.py` hook; SQLite branch in `scripts/check_migrations.py` (keep Alembic server migration freeze check)
- `LAUNCHER_DATABASE` and `CONTROLLER_FILE` in `src/etude/home.py`
- `push_run` in `src/etude/__init__.py` and `tests/test_public.py`; `etude.launch.database` and `etude.recovery` in `tests/test_public.py`
- `OwnedMachine` and `Machines.owned` in `src/etude/launch/provisioner/machines.py`; `local()`, `Starter`, `DirectoryJournal`, and owned branches in `src/etude/launch/executor.py`; `add_machine()` and `local`/`ssh` branches in `src/etude/launch/scheduler/loop.py`; SQLite migration bundling in `src/etude/launch/provisioner/providers/package.py`

**Deleted tests:**
- `tests/launch/test_migrations.py`
- `tests/launch/test_remote_controller.py`
- `tests/launch/test_ssh.py`
- SQLite/SSH/DirectoryJournal/`push_run` test cases inside `tests/launch/test_measurement.py`, `tests/test_server.py`, `tests/test_control_plane.py`, `tests/launch/test_startup.py`, `tests/launch/test_scheduler.py`, `tests/launch/test_logging.py`, `tests/launch/test_transfers.py`

**Exclusions (out of scope for Slice 4):**
- Unifying or renaming `Pool` and `OnDemand` concepts
- Multi-tenant workspace/user browser login (proxy-authenticated UI stays as in Slice 3)
- Hosted evaluation rollup projection caching or replay pack serving

---

## Passes

### Pass 1: Outbound Machine Pull-Dispatch & Owned-Pool Control Plane (Highest Risk)
Proves the riskiest new protocol end-to-end: Postgres migration, `role=machine` pull-dispatch, attempt grant minting, isolated child execution, cancel/drain directives, storage-backed pool grant handoff, and crash recovery.
- Add `src/etude/server/migrations/versions/owned_machine_dispatch.py`.
- Wire `join_tokens.pool` redemption in `keys.py`/`store.py`.
- Extend `MachineHeartbeat` (`active_attempts`) and add `MachineDirectives`, `ClaimedAssignment`, `ClaimResponse`, `post_machine_claim`, `get_machine_source`, `post_machine_finish` in `etude.push`.
- Implement `PUT /api/machines/{name}` directives + orphan settlement, `POST /api/machines/{name}/claim`, `GET /api/machines/{name}/sources/{sha256}`, `POST /api/machines/{name}/attempts/{id}/finish`, `PUT /api/pools/{name}`, `POST /api/machines/{name}/drain|undrain`, `PUT /api/machines/{name}/pool`, UI Drain/Resume on `/machines`, and `accept_observation` -> `launcher_attempts` sync + stale-heartbeat sweep.
- Extend `POST /api/launch` and `POST /api/quote` for `pool`, `rent`, `resume`, `labels`, and `declaration`.
- Add provisioner pass to mint AES-GCM-wrapped bucket `Grant`s for claimed attempts in storage-backed pools; filter `unsettled_sessions()` to `m.kind = 'rented'`.
- Upgrade `src/etude/join.py` to pull claims, cache source tarballs by SHA256, spawn `etude worker` with `ETUDE_SERVER_*` stripped, honor cancel/drain directives, and report abnormal exits.
- Verify with focused tests in `tests/test_machines.py` and `tests/test_control_plane.py` (happy path training + inline eval Parquet, pool/label/CUDA filtering, concurrency, cancel, drain, storage-backed pool, crash recovery, auth/scope refusal, and HTTP counting).

### Pass 2: Complete Operator API & Stateless Thin HTTP Client CLI
Replaces all local controller calls in the CLI, Python client, and reconciler with authenticated HTTP calls to `ETUDE_SERVER_URL`, while keeping standalone local commands server-free.
- Extend `OperatorGrant` in `etude.push` to support `DELETE` and signed query strings.
- Add `PUT /api/default`, `DELETE /api/limits/{experiment}`, `POST /api/ondemands/{name}/rent`, `GET /api/runs`, `GET /api/logs`, `GET /api/usage`, `GET /api/machines`, and extend `GET /api/status` (`default_target`, `pools`, `machines`).
- Move `rental_services` / `RENTAL_PROVIDERS` into `src/etude/server/provisioner.py`.
- Rewrite `src/etude/launch/client.py` as thin HTTP `ServerClient` + public module functions with solo-laptop embedded-Postgres guidance when `ETUDE_SERVER_URL` is unset (and offline `standing() -> ()`).
- Rewire `src/etude/launch/cli.py`, `src/etude/cli.py`, `src/etude/launch/listing.py`, `src/etude/launch/target.py`, `src/etude/launch/rental.py` (thin HTTP `--gpu` matching), `src/etude/reconciler/*`, and `src/etude/launch/smoke.py` (direct `attempts.run()` without DB/scheduler).
- Verify thin CLI commands, `etude run --pool/--rent/--gpu`, experiment Status tab limit display, and zero-server `check`/`smoke`/`train`/`eval`/`report`.

### Pass 3: Delete Old Stack & Migrate Test Suite to Postgres
Deletes all replaced SQLite, SSH, `DirectoryJournal`, `[controller]`, and `recovery` code and migrates the launcher test harness cleanly to Postgres.
- Delete all files listed under **What Goes**, inline Lium's 10-line rented-pod `ssh` argv in `lium/machines.py`, clean `executor.py`, `provisioner/machines.py`, `scheduler/loop.py`, `package.py`, `colab/http.py`, `home.py`, `etude/__init__.py`.
- Update `pyproject.toml`, `uv.lock`, `.lf/config.yaml`, `scripts/check_migrations.py`.
- Switch `tests/conftest.py` and `tests/launch/fake.py` (`bench`) to a session-scoped `pgserver` cluster with pre-migrated template database (~60ms per isolated test DB).
- Delete obsolete test files and update `tests/test_public.py`, `tests/launch/test_layout.py`, `tests/launch/test_measurement.py` (pinning worker <= 41 modules, new slim CLI import count, zero-provider-key reads, and HTTP/SQL counts), and remaining affected tests.

### Pass 4: Docs, Security Review & Full Verification Gate
- Update `docs/launcher.md`, `docs/tracking.md`, `docs/dev/server.md`, `docs/dev/launcher.md`, `docs/dev/providers.md`, `docs/getting-started.md`, `docs/limits.md`, `README.md`, `release/UNRELEASED.md`, `src/etude/guide.md`, `AGENTS.md`.
- Run `lf security-review` on the branch diff and resolve all findings.
- Run the full gate:
  - `uv run python scripts/test_network.py uv run pytest`
  - `node --test tests/test_charts.cjs`
  - `uv run mypy`
  - `uv run ruff check .`
  - `uv run ruff format --check .`
  - `uv run python scripts/check_migrations.py`
  - Wheel build & base-install smoke check (`uv build` + isolated venv `etude --help`, `etude worker --help`, `import etude.train.tracking, etude.launch.client`).
