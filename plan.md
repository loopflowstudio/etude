# Plan: Thin HTTP Client CLI, Outbound Machine Pull-Dispatch, and Removal of `launcher.sqlite`

Slice 4 of the Server-as-Control-Plane architecture. Turns `etude` into a stateless thin HTTP client against `ETUDE_SERVER_URL`, adds outbound HTTPS pull-dispatch for joined owned machines (`etude machine join`) with zero SSH, and deletes `launcher.sqlite`, `etude controller`, SSH launching, `DirectoryJournal`, and `etude.recovery`.

---

## Outcome & Demo

**User-visible outcome:**
1. Owned hosts (such as a Mac Mini behind NAT) enroll via one-time token (`etude server token create --pool NAME` + `etude machine join --token ...`), poll outbound over HTTPS, receive the work the scheduler placed on them (by pool, labels, and hardware), run jobs in an isolated child process with `ETUDE_SERVER_*` stripped, stream live console/metrics/inline eval Parquet to Etude Server, and obey the stop and finish notes of the `Inbox` returned on heartbeats — zero SSH required.
2. Remote and pool CLI commands (`launch`, `run --pool/--rent/--gpu`, `status`, `runs`, `wait`, `cancel`, `logs`, `machines`, `machine off|on`, `terminate`, `limits`, `limit set|unset`, `pools`, `pool add|on|off|startup`, `ondemands`, `ondemand add|max|startup|image`, `providers`, `provider set`, `storages`, `storage add`, `default`, `rent`, `availability`, `usage`, `source`, `fetch`) are thin `OperatorGrant`-authenticated HTTP calls to `ETUDE_SERVER_URL`. When `ETUDE_SERVER_URL` is unset, remote commands guide cleanly to the local embedded-Postgres `etude server`. Standalone local `etude train`, `etude eval`, `etude smoke`, `etude check`, `etude report`, and `etude guide` work with zero server and zero database.
3. The dual-controller stack (`launcher.sqlite`, `etude controller`, `[controller]` extra, SSH host launching, `DirectoryJournal`, `etude.recovery`) is deleted whole. Only base `etude-sdk` and `etude-sdk[server]` remain.

**Concrete headless acceptance check (end-to-end demo):**
```bash
# 1. Start local embedded-Postgres Etude Server (Process 1, zero cloud/bucket keys)
export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
uv run --extra server etude server upgrade
export ETUDE_SERVER_KEY="$(uv run --extra server etude server key create --owner alice)"
export ETUDE_SERVER_URL="http://127.0.0.1:8765"
uv run --extra server etude server run &
uv run --extra server etude server provisioner &   # the one scheduler; places pool work too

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
- `machines.off boolean NOT NULL DEFAULT false` — a joined machine takes no new work (the machine-level `pools.off`; a standing state, not an ask).
- `machines.kind` CHECK narrows to `('joined','rented')`; the migration rewrites any `local`/`ssh` row first (none can exist outside development fixtures).
- `pools.storage text REFERENCES storages(name)` — optional S3/R2 bucket for durable checkpoints/outputs on an owned pool.
- `launcher_runs.required_labels text[] NOT NULL DEFAULT '{}'` — label selector for owned-pool placement.
- `sessions.outbox bytea` — the session's `Packet`/`Inbox` with its `AttemptGrant`s (and, for storage-backed pools, bootstrap links), AES-256-GCM wrapped under `ETUDE_SERVER_ENCRYPTION_KEY` with AAD `[session, machine]`; `sessions.observation jsonb` and `sessions.observed_at timestamptz` — the host's last reported `Observation`.

**Process split (preserved strictly):**
- **`etude server run` (Web):** Holds only `ETUDE_SERVER_DATABASE_URL` (or local `$ETUDE_HOME/postgres`) and `ETUDE_SERVER_ENCRYPTION_KEY`. Zero cloud or bucket credentials. Serves UI, evidence ingest, the `OperatorGrant` control-plane API, and the `MachineGrant` heartbeat, which stores the host's `Observation` and returns its unwrapped outbox. Web places nothing and settles nothing: it relays. It holds no long-lived bucket key; what it relays is attempt-scoped signed access.
- **`etude server provisioner` (Provisioner):** No HTTP listener. Sole composition point for all 6 cloud drivers (`runpod`, `vast`, `lambda`, `lium`, `ec2`, `colab`) and bucket credentials (`etude.server.secrets` / `etude.aws`). Drives the one `Scheduler` against `PostgresLauncherStore` for pools and on-demands alike (pools first, so a free owned machine is used before anything is rented), refreshes cached offers and settles `billing_hours`. A joined machine is an `Execution` like any other: `OwnedMachine` plus `PostgresJournal` (new, in `etude.server`, beside `BucketJournal`), whose `prepare`/`add`/`stop`/`finish` write the wrapped `sessions.outbox` and whose `observe` reads `sessions.observation` with `alive` false once the heartbeat is older than 120s. A storage-backed pool is the existing owned composition `Executor(OwnedMachine, …, BucketJournal, control=PostgresJournal)`.
- **`etude machine join` (Owned host):** Holds only `$ETUDE_HOME/machine.json` (`0600`, `role=machine` key). Polls outbound over HTTPS: `PUT /api/machines/{name}` (heartbeat out with its `Observation`; `Packet`/`Inbox` back) and `GET /api/machines/{name}/sources/{sha256}`. It is the host half of the old `DirectoryJournal`: it places `packet.json`, `work/<attempt>.json`, `stop/<attempt>` and `finish` in the session folder and reads the journal back with `etude.launch.schemas.read_progress`. Spawns isolated `[sys.executable, "-m", "etude", "worker", str(session_dir)]` child processes with `ETUDE_SERVER_*` stripped; the child reads only its scoped `AttemptGrant` from `session/.server/<attempt>.json` and streams live evidence/inline eval Parquet via `AttemptPublisher`.
- **CLI (`etude` / `etude.launch.client`):** Stateless `ServerClient` making `OperatorGrant`-signed requests (`GET`, `POST`, `PUT`, `DELETE`, signing full path + query string + body SHA256). Imports zero cloud providers, zero `Scheduler`, zero Postgres/SQLite, zero SSH.

**New & extended HTTP routes on `etude server run`:**

| Route | Auth | Purpose & key error/absent states |
| --- | --- | --- |
| `POST /api/machines/join` | `Bearer etudejoin_…` | Redeems token, mints `role=machine` key, binds `join_tokens.pool` onto `machines.pool` (`409 machine_name_in_use` if rented). Join never creates a pool: `etude server token create --pool NAME` fails when the pool is absent. |
| `PUT /api/machines/{name}` | `MachineGrant` | Accepts `MachineHeartbeat` with an optional `observations: dict[session, Observation]` (the host's journal, as `DirectoryJournal.observe` read it), stores each on its `sessions` row, and returns the unwrapped outbox for the machine's open session: a `Packet` for a session not yet started, else its `Inbox(stop, work, finish)`. Idempotent: the host acknowledges by reporting the attempt in its next `Observation`. |
| `GET /api/machines/{name}/sources/{sha256}` | `MachineGrant` | Streams `source_archives.body` only if `{name}` holds an open attempt referencing `sha256` (`403` otherwise, `404` if absent). |
| `GET /api/status` (extended) | `OperatorGrant` | Adds `default_target`, `pools` (with member machines & `off`), and `machines` (joined + active rentals) alongside existing `storages`, `providers`, `ondemands`, `spending`, `runs`, `rentals`, `diagnostics`. |
| `PUT /api/pools/{name}` | `OperatorGrant` | Create/update `Pool` (`slots`, `off`, `storage`, timing allowances; `404 storage_not_found`, `409` on on-demand name clash). |
| `PUT /api/default` | `OperatorGrant` | Set `default_pool` / `default_rent` (`Target`). |
| `DELETE /api/limits/{experiment}` | `OperatorGrant` | Remove spending ceiling (`404 limit_not_found`). |
| `POST /api/machines/{name}/off` & `/on` | `OperatorGrant` (+ UI `POST /machines/{name}/off\|on`) | Set/clear `machines.off` (`404 machine_not_found`, `409 machine_not_joined`). Browser form checks same-origin + `Sec-Fetch-Site`. CLI: `etude machine off NAME`, `etude machine on NAME`. |
| `POST /api/ondemands/{name}/rent` | `OperatorGrant` | Record manual kept rental (`hours`, optional `max_usd`) using cached offer for provisioner acquisition. |
| `POST /api/quote` & `POST /api/launch` (extended) | `OperatorGrant` | Accept `pool`, `rent`, or both (resolving `default_target` when omitted), `queued`, `labels`, `declaration`, and `resume=True` runs. Enforce `max_hours` for pools and `max_usd` + spending limit for rentals. |
| `GET /api/runs` | `OperatorGrant` | Filtered `RunStandings` (`experiment`, `job`, `done`, `ids`) returning `Standing` (`RunRecord` + `Status`) and `finishing` run IDs. |
| `GET /api/logs` | `OperatorGrant` | Filtered `LogSnapshot` (`run`, `machine`, `experiment`, `job`) merging `log_streams`, `attempts.observation->console`, and `diagnostics`. |
| `GET /api/outputs?run=RUN` | `OperatorGrant` | Read behind `etude fetch`: the latest attempt, session, machine and storage. The laptop resolves the file and verifies its SHA256 and length with its own bucket credentials through `etude.cache`; Web never touches storage. If there is no storage, the client names the joined machine where the files stay. |
| `GET /api/usage` | `OperatorGrant` | Filtered `Usage` (`run`, `machine`) from Postgres `transfers`. |
| `GET /api/machines` | `OperatorGrant` | Full machine status list (`all=0\|1`) covering joined hosts and active/ended rentals. |

**Key consumers & behavior when server is absent:**
- `etude.launch.client`: Thin `ServerClient` + module functions (`launch`, `quote`, `status`, `wait`, `cancel`, `logs`, `fetch`, `usage`, `standing`, `limit`, `limits`, `default`). `standing()` returns `()` only when no server is configured (`ETUDE_SERVER_URL` unset); a URL without a key, or an unreachable server, raises. That keeps `etude.experiment.observe()` working offline without disguising a failure as an empty result. Every read command is exactly one request and prints the server's `observed_at`. `etude availability` is a read of the on-demand's cached offer with `offer_observed_at`: nothing the laptop reaches holds a provider key. All other remote client calls raise a `LauncherError` with a tailored `fix=` pointing to local embedded Postgres (`etude server upgrade` / `run` / `provisioner`, inspecting whether `$ETUDE_HOME/postgres` exists) or a hosted `ETUDE_SERVER_URL`.
- `etude.launch.rental`: `AutomaticRental` (`etude run --gpu MODEL`) matches against the server's configured `ondemands` and cached offers via `GET /api/status` (using `canonical_gpu`/`gpu_for`), auto-registering an on-demand via `PUT /api/ondemands/{name}` when a matching provider exists, with zero direct cloud API calls from the laptop.
- `etude.launch.smoke`: `smoke_train()` runs `etude.launch.worker.attempts.run()` directly in a temporary session directory inside `smoke_home`, with zero database and zero server.
- `etude.reconciler.*` (`advance.py`, `complete.py`, `declarations.py`, `source.py`): Submit declarations via `POST /api/experiments` (or inline in `/api/launch`), poll `GET /api/runs` + `GET /api/logs` during `etude run`, resolve bare `--source NAME` via server only when `ETUDE_SERVER_URL` is configured.
- `etude.server.pages` & `etude.server.machines`: `/machines` renders joined machine state (`online`, `off`, `busy`, `stale`, `offline`), pool, and Off/On controls. `/experiments/NAME` Status tab displays spending limit and current commitment including queued/admitted runs before worker evidence arrives.

---

## Boundaries & Security

- **Security review required:** Run `lf security-review` before publishing. This change adds `role=machine` pull-dispatch routes, has Web unwrap and relay session outboxes that carry `AttemptGrant`s signed by the provisioner, hands off the wrapped session outbox (attempt grants, bootstrap links) from Provisioner through Postgres to Web, extends `OperatorGrant` with `DELETE` + signed query strings, adds browser Off/On forms, and isolates job subprocess environments.
- **Least-privilege machine isolation:**
  - `role=machine` keys authorize only `PUT /api/machines/{name}` and `GET /api/machines/{name}/sources/{sha256}` for their pinned `machine_name`, checking revocation in Postgres on every request.
  - Pool membership has one owner, `join_tokens.pool`; a joined host cannot self-assign its pool, and moving a machine means rejoining with a token for the new pool.
  - Source archive downloads verify the requesting machine currently holds an open attempt for that exact `sha256`.
  - Joined hosts strip all `ETUDE_SERVER_*` variables before spawning `etude worker` (in addition to `attempts._lay_out()` allowlisting job env vars). Child workers receive only the per-attempt `AttemptGrant` at `session/.server/<attempt>.json` (`0600`).
- **Two-process secret boundary:** `test_layout.py` continues enforcing that Web modules (`http.py`, `store.py`, `pages.py`, `machines.py`, `control.py`) never transitively import `secrets.py`, `provisioner.py`, `etude.launch.provisioner.providers.*`, or `websockets`. The provisioner writes every joined session's outbox wrapped with `EncryptionKeyring` (AAD `[session, machine]`); Web unwraps and delivers it on the heartbeat reply. For storage-backed pools (`pools.storage IS NOT NULL`) the outbox carries the bucket bootstrap links and the worker then speaks the bucket journal exactly as a rental does. Web holds no long-lived bucket key; it relays attempt-scoped signed access.
- **Recovery & liveness bounds:**
  - Heartbeat interval: 5s while running attempts or in a pool, 30s when idle without a pool. Cancel latency is one provisioner pass plus one heartbeat (<= 10s).
  - Settlement has one writer. `Scheduler._record` settles joined attempts from the reported `Observation` exactly as it settles a rental's: a heartbeat older than 120s reads as `alive=False`, and the existing rules choose `cancelled`, the limit kind, or `lost` with its cause. Worker evidence (`POST /api/attempts`) never writes `launcher_attempts`. Because the journal is the host's session folder, a job that finishes while Etude Server is unreachable reports its real exit on the next heartbeat.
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
- `local()`, `ProcessStart` and the controller-side `DirectoryJournal` in `src/etude/launch/executor.py` (the `Executor`/`Journal` seam, `OwnedMachine` and the scheduler's pool branch stay: joined machines use them); `add_machine()` and the `local`/`ssh` kinds in `src/etude/launch/scheduler/loop.py` and `Machine.kind` (machines enter a pool only by joining); SQLite migration bundling in `src/etude/launch/provisioner/providers/package.py`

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

### Pass 1: Joined Machines as an `Execution` Behind the One Scheduler (Highest Risk)
**1a built (46f913e0):** migration `owned_machine_dispatch` (`machines.off`, `sessions.outbox/report/reported_at` — `observation` collided with `attempts.observation` in page joins), join token binds `machines.pool` and `token create --pool` needs the pool, `PostgresJournal` (Journal + Starter) in `etude/server/journal.py` composed as service `"joined"` in the provisioner, heartbeat carries `sessions: dict[str, SessionReport]` out and `MachineReply(sessions: tuple[Outbox, ...])` back (records in `etude.launch.schemas`; `MachineHeartbeat` moved there), `GET /api/machines/{name}/sources/{sha256}` + `push.get_machine_source`, `join._Host` reusing `DirectoryJournal`/`ProcessStart` host-side, `_free_owned` skips `off`/offline. Tests in `tests/test_machines.py` (`_joined_pool` fixture): run with stripped env, cancel, off/quiet, token pool.
Finding: `Inbox.work` needs bucket `Grant`s, so storage-less dispatch uses a cumulative `Outbox` (questions #13). Pass 3 must move the host half of `DirectoryJournal`/`ProcessStart` into `join.py` before deleting them.

**1b part built (1da5960b, 59457dd4):** review targets #1, #3, #4 pinned in `tests/test_machines.py` (`_JoinedPool` fixture exposes host, counting `FakeService` rentals, url); `POST /api/machines/{name}/off|on` + browser form + `etude machine off|on` (`client.turn_machine`, first thin-HTTP call; `client._server()` is the seed of Pass 2's `ServerClient`); `PUT /api/pools/{name}` (`set_pool` upsert, 409 `ondemand_name_in_use`).

**1c part built (8bd917de):** `/api/quote` + `/api/launch` take `pool`, `rent`, both, or the default target (`Scheduler.target`), `resume` (`Scheduler.resumed` + `source.resubmitted_run`, shared with `_freeze`) and `declaration`; `ControlRun.pool`; `ControlQuote.offer_observed_at` is None for pool-only. CUDA filter: `Machine.accepts(job)` + `Machine.accelerator` (from `machines.hardware`), applied in `_plan` open sessions, `_plan_owned` and `_capacity.place_on_machine`; wait reads "no free machine with CUDA". Tests in `tests/test_machines.py` (`..._quote_launch_and_resume_pool_runs_over_http`, `..._cuda_job_waits_...`). Not done: `queued`/`labels` request fields (server launch is always an ask that queues; labels per #14) — questions #19.

**1d built (ebcf3af6):** `pools.storage` (migration) + `Pool.storage`; a joined machine reads its pool's storage as `Machine.storage` (`_MACHINES` join), so `_reach` keys on it and `session_storage`/`_carry` see it; `PUT /api/pools` 404 `storage_not_found`, 409 `pool_in_use` when storage changes under open sessions (questions #20); provisioner composes `Executor(OwnedMachine, PostgresJournal, BucketJournal, control=PostgresJournal)`; `StageSources` takes a storage name and `_stage_owned` uploads source before an owned create/add; `Outbox.bootstrap` carries the links and `join._Host._start_courier` runs `etude worker --bootstrap` (stripped env, empty cleanup); host `DirectoryJournal` follows `courier-pid` through final delivery. Test: `test_a_pool_with_storage_runs_its_work_through_a_courier` (courier in-process against the fixture bucket).
Deferred: `_start_courier`'s real spawn is untested (needs a reachable bucket) — cover in the live smoke; host `end` of a delivering courier blocks one heartbeat up to 10 s.

### Pass 2: Complete Operator API & Stateless Thin HTTP Client CLI
Replaces all local controller calls in the CLI, Python client, and reconciler with authenticated HTTP calls to `ETUDE_SERVER_URL`, while keeping standalone local commands server-free.
**2a built (8fe1b74c):** `OperatorGrant` takes `DELETE` and signs the exact path+query; `GET /api/runs` (`experiment`, `job`, repeated `run`, `done=1`) → `RunStandings` (in `etude.launch.records`), `GET /api/logs` (retained only), `GET /api/usage`, `PUT /api/default`, `DELETE /api/limits/{experiment}` (404 `limit_not_found`); unknown query fields are 422. `client.ServerClient` (`configured()`, `standing/status/logs/usage/set_default/unset_limit/turn_machine`) and `client.server()` (setup guidance); module `standing/status/logs/usage` use it when `ETUDE_SERVER_URL` is set, else the local launcher until Pass 3 deletes it (`logs --refresh` with a server refuses). Test: `test_thin_client_reads_each_answer_with_one_request` pins one request per read. `test_default_target_and_owned_status` lost its local-launcher-plus-server-link block (a configured server now answers reads).
**2b part built (47e4f35d):** with a server configured, module `queue/launch` (both queue; freeze + base64 archive on the laptop), `quote` (cached offer, `refresh` ignored), `cancel` (`POST /api/runs/{address}/cancel` → `RunStandings`; browser form keeps uid), `wait` (polls `GET /api/runs` with `Pacer`), `limit/limits` (new `GET /api/limits` → `Limits`, shared with `_check_spending`). Wire records `QuoteRequest/LaunchOrder/ControlQuote/ControlRun/LaunchAdmission/Limits` moved to `etude.launch.schemas` (client must not import psycopg); `order_archive()` stays in control. Test: `test_thin_client_launches_cancels_waits_and_reads_limits` (request counts). Finding: `tests/launch/test_measurement.py` has 3 failures already at 8fe1b74c (query count 108 vs 107 etc.) — Pass 3 rewrites it.
**2c part built (4c0f1126):** `/api/status` adds `default_target`, `pools`, held `machines` (`MachineStatus`; 17 SELECTs pinned); `GET /api/machines?all=1` → `MachineStatuses`; `POST /api/observation` (`ObservationRequest`, read transaction like quote) → `RunObservation`; `ServerClient.overview/machines/observe_runs`, module `observe_runs` uses it (`refresh` only reads). `ControlStatus/ControlRental/ControlOnDemand/ControlSpend/TerminationRequest` moved to `etude.launch.schemas`. Tests: thin-client read test counts the three new requests.
**2d part built (75111b50):** `ServerClient` gains `terminate/set_provider/add_storage/add_pool/add_ondemand/set_limit/turn_pool/set_startup/set_ondemand_max/set_ondemand_image` (partial changes read `/api/status` then PUT the whole record, questions #24); `listing.show_pools/show_ondemands/show_machines` take snapshot data, not a `Scheduler`; launch CLI `pools, ondemands, machines, terminate, limits, limit set|unset, default, providers, provider set, storages, storage add, pool add|startup|off|on, ondemand add|max|startup|image` go through `cli._launcher()` (server when configured). Test: `test_thin_cli_configures_and_lists_through_etude_server` pins every request.
**2e part built (5ce50767):** `ServerClient.runs` (named runs, or a selection, → `RunStandings`) and `availability` (cached offer + `records.refusal` over `/api/status` rentals, one request; no offer → `LauncherError` pointing at the provisioner); module `standing(..., runs=, done=)`; `listing.show_runs` takes `Standing`s (`resolve_runs` deleted); launch CLI `status`, `runs`, `source`, `wait`, `cancel`, `logs` (follow rereads retained evidence with a server) and `availability` go through the module functions, printing `read at` from the server. Test: `test_thin_cli_reads_and_asks_about_runs_through_etude_server` pins every request. `availability` stays `Kind.wait` until Pass 3 removes its local provider path.

Finding: `test_server.py::test_independent_local_and_launched_runs_share_an_address` lost its `status` link checks (local launcher + configured server is gone); Pass 3 rewrites it on a thin launch.
**2f part built (69199a86):** thin `fetch`: `GET /api/outputs?run=` → `RunFiles` (latest attempt, session, machine, `Storage | None`; `Scheduler.files`), laptop reuses `BucketJournal.fetch` with its own keys (questions #25); storage-less pool names the machine; `etude pool add --storage`. Tests: courier test fetches `r.txt` in one request; thin CLI test pins the storage-less refusal. `test_cli` adjusted for 2e's local last-loop line.
**2g part built (f108053b):** `rental_requests` table (in `owned_machine_dispatch`), `POST /api/ondemands/{name}/rent` → `RentalRequest` (404 `ondemand_not_found`), provisioner `rent_requested` takes each once per pass and settles machine or sanitized refusal; a taken-unsettled request is refused at provisioner start, never retried (questions #26); `ControlStatus.rental_requests` (waiting + refused in last day, 18 status SELECTs) shown by `etude ondemands`; thin `etude rent` is an ask returning the id. `etude continue` uses `client.standing/queue` (server or local); owned-host `held` relay stays local-only. Tests: `test_thin_rent_is_an_ask_the_provisioner_settles_once`, `test_thin_continue_reads_its_parent_and_queues_its_child_through_etude_server`.
Finding: moving `rental_services`/`RENTAL_PROVIDERS` into `server/provisioner.py` now would make `client._open` (local launcher) import psycopg; do it in Pass 3 with `_open`'s deletion.
**2h built (f34c1c0a, 8803a4ea):** with a server, `AutomaticRental` reads one `/api/status`, picks the cheapest stored on-demand renting that GPU (spot as asked, `gpu_count` 1) into the run's storage, quotes/launches with `rent=`; no match → `LauncherError` whose `fix` is the `etude [storage add;] [provider set;] ondemand add` command (Docs question 1: read-only). `_matches` now ignores the owner's image/ceiling/allowances. `ConfiguredTarget` limit/storage/submit and bare `--source NAME` go through the server; `_ondemand` takes on-demands. Smoke train step freezes, writes a one-attempt session folder and runs `etude worker` (no DB, no Scheduler). Tests: `test_thin_gpu_launches_through_a_stored_ondemand_from_one_status_read` (4 requests), smoke failure shows job output.
For Pass 3: `rental.py`/`target.py` still import `client` (all providers) and `retained_scheduler`/`quote_new_rental` for their local branches, and `reconciler/{complete,declarations,advance}.py` use `selected()`/`server_url` of the SSH controller — delete those branches with `_open`; then no CLI path imports a provider or `Scheduler`.
- Extend `OperatorGrant` in `etude.push` to support `DELETE` and signed query strings.
- Add `PUT /api/default`, `DELETE /api/limits/{experiment}`, `POST /api/ondemands/{name}/rent`, `GET /api/runs`, `GET /api/logs`, `GET /api/usage`, `GET /api/machines`, and extend `GET /api/status` (`default_target`, `pools`, `machines`).
- Move `rental_services` / `RENTAL_PROVIDERS` into `src/etude/server/provisioner.py`.
- Rewrite `src/etude/launch/client.py` as thin HTTP `ServerClient` + public module functions with solo-laptop embedded-Postgres guidance when `ETUDE_SERVER_URL` is unset (and offline `standing() -> ()`).
- Rewire `src/etude/launch/cli.py`, `src/etude/cli.py`, `src/etude/launch/listing.py`, `src/etude/launch/target.py`, `src/etude/launch/rental.py` (thin HTTP `--gpu` matching), `src/etude/reconciler/*`, and `src/etude/launch/smoke.py` (direct `attempts.run()` without DB/scheduler).
- Verify thin CLI commands, `etude run --pool/--rent/--gpu`, experiment Status tab limit display, and zero-server `check`/`smoke`/`train`/`eval`/`report`.

### Pass 3: Delete Old Stack & Migrate Test Suite to Postgres
**3a built (bench on Postgres):** `tests/postgres.py` `fresh_database()` (one cluster per test process, `CREATE DATABASE … TEMPLATE` of a migrated template); `tests/launch/fake.py` `bench()` (no path) runs the `Scheduler` over `PostgresLauncherStore` (owner `fixture`), `Bench.url`, `open_store(url=None)`, `join(store, name, pool)`/`Bench.join` enroll a joined machine with a fresh heartbeat (replaces `Scheduler.add_machine` in tests; service key `"joined"`); `counting.py` counts statements with a tracing cursor factory and `query_plan` runs `EXPLAIN` with `enable_seqscan=off`. `test_scheduler.py` green (63; two SSH pre-commit tests deleted). Listing/`read at` times now convert to UTC (a non-UTC Postgres printed local times labelled UTC).
**3b part built (767d7c54..04993b61):** client server-only, rental services in `server/provisioner.py`, SQLite/controller/recovery/provenance/`[controller]` deleted, `Machine.kind` joined/rented. Reopen a bench by `open_store(b.url)` — 3a's `Scheduler(open_store(), …)` rivals opened an *empty* DB (fixed in test_queue/test_experiment_limits; test_source's three are fresh stores, fine).
**3c part built (1b87e957..8391ce78):** `tests/served.py` owns `KEY`, `live_server`, `join_host`/`JoinedHost`, `pool_scheduler`, `operating(url, monkeypatch)` (serve an existing DB such as `b.url` to the CLI) and `served(tmp_path, monkeypatch, postgres=None)` (fresh DB + default pool `local` with a host on this computer, ticked + heartbeated in a background thread; `.scheduler` for assertions). Source: a launch's declaration goes straight into `experiments` (`control.store_declaration`, shared with `POST /api/experiments`; web redraws after commit) and the scheduler's declaration relay is gone (questions #30); without a server `client.limit()` is `None` and `delivery_storage` is `None`, so declaration errors precede server guidance (#28); `home.py` lost `CONTROLLER_FILE`/`LAUNCHER_DATABASE`; `join` left `SHARED` (#31). Green per file: test_server (touched cases), test_control_plane, test_machines, test_provisioner, test_smoke, test_check, train/test_{addresses,cli,track}, launch/test_queue, launch/test_prepare (except env-dependent `test_a_reused_runtime_is_still_checked_against_its_pins`: this Python prints `PackageNotFoundError: etude-sdk`, untouched by this branch), test_layout ×2, test_public. Note: `launch` against a server prints `queued`, not `running` (admission only); Python `queue()/launch()` need `experiment=`.
**3d built (82a37c7):** All 40 experiment-limits cases pass against Postgres; the server uses one ledger snapshot for limits, Status, quote and locked admission, includes pending reservations, charges only the resume increment, and keeps refused asks in logs. `etude limits` prints the server read time in one request (#32); index plans and HTTP/SQL counts are pinned. The focused control-plane and thin CLI cases passed; full gate remains Pass 4.
**3e built (5be22c3c):** Replaced the SQLite/SSH measurement fixtures with loopback HTTP and Postgres counts, checked refusal/finished-history index plans, and moved shared polling cadence out of the scheduler. `etude pools` now loads 36 Etude modules with no scheduler, provisioner or database driver (worker 41, help 8). All 19 measurement cases and eight neighboring checks passed. Remaining read gaps before the gate: `logs --experiment/--job` fans out over the wire, and several inventory reads omit the snapshot time.
**3f built (3a5f31c):** Replaced local-controller and `DirectoryJournal` transfer tests with served Postgres reads and verified laptop fetches, using small fixtures. Six focused cases pinned one HTTP request for each read, the successful-delivery index, cold multipart and warm cache behavior, and no laptop traffic in retained usage. Scoped `usage` still filters an all-transfer SQL read in Python, so its fixed statement count does not bound rows read.
**3g built (6a3837e):** All 16 resume cases passed with outside networking denied. A joined worker restored saved state across two source commits on `job/base@7` (steps 1–2 then 3–4), the served rental bench verified CLI seed selection, and Postgres plans replaced the SQLite timing fixture (#35).
**3h built (f8c5691f):** 37 CLI and neighboring tests passed with outside networking denied. The served CLI launched four seeds and continued `capacity/large@2` from 26,000 to 63,000 on its joined host, while both rental commands delivered autorun packets only after the provisioner acted. Missing runs again point to `etude report FILE`; the file-fetch boundary is captured in #36.
**3i built (19eb9f9):** Storage-less joined sessions read their existing Postgres attempt console with sanitized character offsets and producer closure (#37). The real joined continuation printed its 26,000 → 63,000 output once and `--job-only --follow` exited without a timeout. Focused network-isolated checks covered missing/silent/final evidence, Unicode and redaction across truncation, the exact-attempt index probe, and bucket delivery. The single-run log read now uses 10 SQL statements instead of 12.
**3j built (48259a2):** Setup/cleanup outcomes, startup cutoffs and pinned images now run through HTTP and the same Postgres database before and after reopening. Removed owned-host SSH transport, detached installer, remote worker and their suite. Lium keeps one deadline-bounded OpenSSH invocation with per-pod trust (#38). Thirty-one focused tests passed with outside networking denied.
**3k built (edea5536):** Attached CLI coverage now uses loopback HTTP, the Postgres rental bench, and a real joined host. It preserves once-only console output, timeout and interrupt ownership, and GPU ceilings at admission. Wait covers delayed deletion even before the finish request, and blocked runs require two distinct retained provisioner passes (#39). Eighty-one focused cases passed with outside networking denied, plus a narrow recheck of the cleanup interleaving and recovery hint. The named wait used the open-session and run-attempt indexes without adding SQL statements.
**3l built (36594788):** Migrated reconciler, eval-group and experiment pass tests to served Postgres and joined workers, with direct `Standing` inputs for pure state merges. Pinned the no-change pass at 1 HTTP request / 7 SQL statements and the next-stage ask at 3 / 32, verified a cancelled run resumes with its original UID, and fixed the CLI's spending precheck for a default owned pool (#40). All 176 focused cases passed across the network-denied run and the targeted fake-clock correction. Touched-file mypy and Ruff passed.
**3m built (a60595a8):** Worker, preparation, runtime, slots, typed-job and continuation fixtures now use real joined dispatch through Etude Server or direct `RunRecord`s when nothing is run. They cover a deadline with heartbeats and provisioning paused, a two-seed rendezvous in one session, and storage-less fetch guidance. Served fixtures reap test workers, and a missing runtime pin now names the package and expected version without a traceback. Focused network-denied cases, touched-file mypy and Ruff passed.
**3n built (16297ec):** `join.py` owns worker and courier startup, progress, and control notes. A stop-file failure is retried on the next heartbeat and a worker's end note cannot settle a courier still delivering. Three hosted runs now use real joins on Postgres and loopback HTTP. The obsolete local worker fixture and disk-console assertions are gone. Eleven distinct focused cases passed with outside networking denied, plus touched-file mypy and Ruff.
**3o built (9c60c970):** The provisioner signs source-bucket reads and the joined courier verifies inputs or restores and publishes resumed state before the claim. Disk-only retries stay queued for their owning host, even with rental fallback. Removed the directory executor, disk journal, startup module and provisioner byte relay. Two separate mock buckets, a real signed heartbeat and real worker cover one cached parent download, missing/changed inputs, and a resume with the original UID rejecting late evidence. The final targeted rerun passed all 13 cases with outside networking denied, including the indexed last-started attempt lookup. Touched-file mypy and Ruff passed.
**3p built (8c2ce780):** Session storage is fixed at placement and existing rentals are backfilled. Loopback HTTP and two fixture buckets proved historical fetch and log refresh, same-UID resume into the new bucket, and an explicit older checkpoint read from the original bucket (#44). Nine focused checks passed with outside networking denied, plus the adjacent cross-bucket and transfer checks and touched-file mypy/Ruff. Pass 4 still owns both `test_live_session_costs` pins (session storage removed one status/runs lookup per active run) and the full verification gate.
Deletes all replaced SQLite, SSH, `DirectoryJournal`, `[controller]`, and `recovery` code and migrates the launcher test harness cleanly to Postgres.
- Delete all files listed under **What Goes**, inline Lium's 10-line rented-pod `ssh` argv in `lium/machines.py`, clean `executor.py`, `provisioner/machines.py`, `scheduler/loop.py`, `package.py`, `colab/http.py`, `home.py`, `etude/__init__.py`.
- Update `pyproject.toml`, `uv.lock`, `.lf/config.yaml`, `scripts/check_migrations.py`.
- Switch `tests/conftest.py` and `tests/launch/fake.py` (`bench`) to a session-scoped `pgserver` cluster with pre-migrated template database (~60ms per isolated test DB).
- Delete obsolete test files and update `tests/test_public.py`, `tests/launch/test_layout.py`, `tests/launch/test_measurement.py` (pinning worker <= 41 modules, new slim CLI import count, zero-provider-key reads, and HTTP/SQL counts), and remaining affected tests.

### Pass 4: Docs, Security Review & Full Verification Gate
**4a built (1b73cfb3, 1940355d):** Fenced machine re-enrollment, made open outboxes survive first-key rotation, and kept joined bootstrap links out of argv (#45, `.lf/scratch/security-review.md`). Reconciled live `status` at `14N+4` and `runs` at `13N+5` SQL statements, one HTTP request each. Nine focused network-denied cases passed, as did 49 chart tests, mypy, Ruff, migration freeze, offline `check`, and `worker --help`. The release check now includes isolated-wheel `worker --help`.

**4b built (eaf1309d):** Filtered logs use one signed snapshot and nine SQL statements for one or ten active rentals, with shared evidence rendered once (#46). Inventory reads print snapshot freshness, and run/machine usage uses indexed SQL scopes, keeps shared traffic separate, and prints the latest event time. The served CLI, joined console, query plans and nearby reconciler checks passed with outside networking denied, as did touched-file mypy, Ruff and the migration freeze check.

**Cutover fixtures closed (2ae83dcd):** Migrated the last local launcher quote and machine-inventory fixtures to served Postgres, and removed the deleted direct-provider availability and `push run` test paths. All three surviving targeted tests passed with outside networking denied. Full pytest and the wheel build are deferred to CI under the implement skill's narrow-check rule. Full gate for CI/review:
  - `uv run python scripts/test_network.py uv run pytest`
  - `node --test tests/test_charts.cjs`
  - `uv run mypy`
  - `uv run ruff check .`
  - `uv run ruff format --check .`
  - `uv run python scripts/check_migrations.py`
  - Wheel build & base-install smoke check (`uv build` + isolated venv `etude --help`, `etude worker --help`, `import etude.train.tracking, etude.launch.client`).

---

## Review targets

Built concept-review pass 2. Both pass-1 follow-ups hold: settlement commits the
allocation, bill and run page exit together (5d6c1ae), and `etude launch` /
`etude.launch.client.launch` are the one public ask (b867654). Eight pinning
tests passed with outside networking denied. One target remains.

- **One admission, one ceiling check, one placer.** `PostgresLauncherStore.submit_request`
  (`server/control.py:1029`, what `POST /api/launches` calls) is the only code that
  admits runs, and `_check_spending` the only spending check; `Scheduler.tick` is the
  only placer. Today the scheduler also keeps the laptop controller's path, with no
  caller under `src/` and about 300 under `tests/`. Checkable:
  - `Scheduler` has no `launch`, `queue`, `submit_rental`, `quote`, `_submit`,
    `prepare_launch`, `submit_launch`, `fail_launch`, `renew_preparation` or `_admit`.
    Delete whatever then has no caller under `src/` too; check `_check_limits`,
    `_measure_limit`, `limit`, `limits`, `rental_counts`, `safeguards`, `record`,
    `_address_requests`, `_validate_job`, and the `LauncherStore` methods only they used.
    Keep anything `tick`, `preview` or a Web read still calls.
  - `submitted_run` takes no `queued` argument and `RunSubmission.queued` is gone; the
    insert keeps writing `true` to `launcher_runs.queued` (merged migration, older binaries).
  - Scheduler fixtures submit a `LaunchOrder` through `submit_request` on the
    `PostgresLauncherStore` they already hold, then `tick()`. One test helper in
    `tests/launch/fake.py` may build the order; add nothing to production for it.
  - `tests/launch/test_experiment_limits.py` exercises `_check_spending`: refusal over
    the ceiling, in-flight dollars, two submitters racing for the last dollars, a resume
    replacing its prior commitment, an unknown create holding its reservation.
  - Tests whose subject is the deleted two-phase prepare/stage/admit protocol are
    deleted. A test asserting "cannot launch ... refused" at call time moves its
    assertion to the placement wait after a tick when the provider behaviour is the
    subject, and is deleted otherwise (questions #49).
  - `grep -rnE '\.(queue|prepare_launch|submit_launch)\(' src tests` finds no scheduler call.
  - No wire, schema or CLI change. Focused network-denied runs of the touched test
    files; full pytest stays the CI gate.

## Deferred findings

For `ship-review`; none blocks the outcome.

- **Laptop-scheduler remnants.** `Scheduler._work` falls back to
  `ServerSigner.configured()` with an "attempt will run without publication" branch
  (`loop.py:2635`); make `sign_run` required. (The same fallback in `prepare_launch`
  leaves with the review target.) `environment.install(controller=True)`
  passes the removed `--extra controller` and has no caller. `client.quote(refresh=)`
  is accepted and ignored.
- **Stale prose.** `docs/dev/launcher.md:348` and `:968` ("launcher database");
  module notes in `src/etude/cli.py:3`, `src/etude/launch/listing.py:1`,
  and `src/etude/run.py:413` still say controller.
- **Separate outcomes, one Task each:** replay a worker's unpushed metrics and
  console after an outage; one command for a local server, provisioner and joined
  machine on loopback.
- **Notes.** `Inbox` and `Outbox` are one concept in two transports (#13);
  `Control*` records, `launcher_*` tables and `attempts.controller_exit` are named for
  processes that no longer exist (frozen by merged migrations); `LauncherStore` is a Protocol with one
  implementation, kept by the `etude.launch`/`etude.server` import rule;
  `machine join --label` records labels nothing selects on (#14).

## Notes

- **Run folders in a storage-less pool.** Nothing can carry a run's folder between two joined machines without storage. Place a retry, or work whose `Input.run` folder lives on a machine, only on that machine; the placement wait names it. Not reachable in the one-machine setup; no further mechanism in this slice.
- **Evidence replay after an outage** (the successor to `etude push run`) and **a one-command local server** are separate outcomes; see `## Deferred findings`.
- **`required_labels`** stays in this plan pending `questions.md` #10; the column is permanent once merged.

---

## Docs (written ahead of implementation)

**Edited files:**
- `README.md`
- `docs/getting-started.md`
- `docs/launcher.md`
- `docs/tracking.md`
- `docs/limits.md`
- `docs/evaluation.md`
- `src/etude/guide.md`
- `docs/dev/server.md`
- `docs/dev/launcher.md`
- `docs/dev/providers.md`
- `release/UNRELEASED.md`

**Open design questions exposed while writing docs:**
1. **`etude run FILE --gpu NAME --quote` when a matching `Provider` exists on Etude Server without an `OnDemand` for `NAME` yet:** Previously, the laptop probed the provider API directly and wrote nothing on `--quote`. With the thin HTTP client, Web holds no provider keys and quotes read cached offers from `GET /api/status`. Should `--gpu NAME --quote` stay strictly read-only (reporting that no on-demand is configured for `NAME` on that provider and printing the `etude ondemand add` command), or should `etude run --gpu NAME` (without `--quote`) auto-register the on-demand via `PUT /api/ondemands/{name}` and wait for one `etude server provisioner` pass to populate its cached offer before launching?
2. **`--label` selector syntax on `etude launch` / `etude queue` / `etude run`:** Pending `questions.md` #10 (whether `launcher_runs.required_labels` stays in `owned_machine_dispatch.py` or is deferred as a later additive migration). User-facing docs currently document `--label` on `etude machine join` and note `required_labels` in the architecture schema reference; if `required_labels` is kept, decide whether the CLI flag is repeatable `--label TAG` on `launch`/`queue`/`run` or Python-only.
