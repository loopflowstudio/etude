# Plan: Raise `/api/quote` and session outbox (`MAX_MACHINE_REPLY_BYTES`) payload limits

## Outcome & demo

Multi-hundred-match `EvalJob`s (such as 640-match `tla_scene_allocation` at ~2.1 MiB quote JSON / >4 MiB session outbox, or 204-tournament `tla_nested_curriculum` at ~1.3 MiB quote JSON) succeed end-to-end through `POST /api/quote`, `POST /api/launch`, provisioner outbox sealing (`PostgresJournal`), machine heartbeat delivery (`PUT /api/machines/{name}`), and attempt observation (`POST /api/attempts`), while oversized payloads fail early with accurate MiB error messages instead of hardcoded limits or silent truncation.

**Headless acceptance check (demo):**

```bash
uv run pytest tests/test_control_plane.py tests/test_machines.py -k "large_eval_job or oversized_json or heartbeat_repeats_a_dispatch or machine_reply_limit"
```

This runs against a live local `EtudeServer` + Postgres (`live_server` + `pool_scheduler`) with a real multi-hundred-match `EvalJob` (>2 MiB `QuoteRequest`, >4 MiB `MachineReply` session outbox) and verifies:
1. `ServerClient.quote` succeeds on `POST /api/quote` with the >2 MiB payload.
2. `ServerClient.launch` -> `Scheduler.tick()` -> `PostgresJournal.prepare` seals the >4 MiB outbox without refusal.
3. `_Host.heartbeat` -> `_Host.apply` receives the full `MachineReply`, writes `packet.json` and `.server/<attempt>.json` intact, and `post_observation` succeeds on `POST /api/attempts`.
4. Oversized `/api/quote` (>16 MiB) fails client-side before sending with `etude: payload_too_large: quote request is 16.1 MiB (limit 16 MiB)` and server-side with `413 {"code": "payload_too_large"}`; oversized session outbox (>32 MiB) fails in `_encode_outbox` with `<runs>: session outbox is 32.1 MiB (limit 32 MiB)`; oversized heartbeat reply raises `OSError` instead of silently truncating.

Then run the full verification suite: `uv run pytest`, `uv run mypy`, `uv run ruff check .`, `uv run ruff format --check .`.

## Source of truth & affected surfaces

Canonical payload limits live in `src/etude/push.py`:

| Constant | Old | New | Consumers | Absent / error behavior |
| --- | --- | --- | --- | --- |
| `MAX_QUOTE_REQUEST_BYTES` | 1 MiB | **16 MiB** | `push.control_request` (`/api/quote` preflight), `server/http.py` (`POST /api/quote`) | Client refuses before upload with `EtudeError("payload_too_large", 413, detail="quote request is X.Y MiB (limit 16 MiB)")`; server refuses via `_content_length` with `413 {"code": "payload_too_large"}`. |
| `MAX_MACHINE_REPLY_BYTES` | 4 MiB | **32 MiB** | `server/journal.py` (`_encode_outbox`), `push._exchange` (`PUT /api/machines/{name}` reply read) | `_encode_outbox` refuses before sealing/renting with `Refused("<runs>: session outbox is X.Y MiB (limit 32 MiB)")` (`DispatchRefused` on `add()`); `push._exchange` reads `MAX_MACHINE_REPLY_BYTES + 1` and raises `OSError` if exceeded instead of truncating into a JSON parse error. |
| `MAX_OBSERVATION_BYTES` | 8 MiB | **32 MiB** | `server/http.py` (`POST /api/attempts` in `_EVIDENCE_ROUTES`) | Matches `MAX_FILE_BYTES` and `MAX_MACHINE_REPLY_BYTES` so large `EvalJob`s whose `AttemptContext.config` exceeds ~7 MiB still publish live observations (`413 server_file_too_large` above 32 MiB). |
| `_MAX_CONTROL_REQUEST_BYTES` (new local in `server/http.py`) | shared 1 MiB | **1 MiB** | `server/http.py` (`POST /api/observation`, `POST /api/ondemands/{name}/rent`) | Keeps non-quote control POST routes tightly bounded at 1 MiB (`413 {"code": "payload_too_large"}`) rather than widening them to 16 MiB. |

**Why 16 MiB quote / 32 MiB outbox (and plain JSON, no wire-format compression):**
- A real `EvalJob` puts `EvalGroup` JSON into `Job.config`, which appears once in `QuoteRequest` (~1.15× raw config due to JSON string escaping) and twice in `Outbox` (`Work.config` + `ServerGrantTarget.context.config`, ~2× `QuoteRequest`, verified by probe: 640-match `QuoteRequest` 538 KiB -> `MachineReply` 1,078 KiB). Pairing 16 MiB `/api/quote` with 32 MiB `MAX_MACHINE_REPLY_BYTES` gives ~7.6× headroom over the failing 2.1 MiB / >4 MiB Manabot `EvalJob` and aligns quote acceptance with outbox dispatch capacity.
- Compressing `Job.config` would alter `job_id` hashes (`src/etude/spec.py:396`), break `ETUDE_CONFIG` JSON readers (`evaluation_group`), and break HTML config rendering (`src/etude/server/pages.py:886`).
- Adding HTTP `Content-Encoding: gzip` to `push.py` / `server/http.py` adds content-negotiation, zip-bomb bounds, and reverse-proxy `Content-Encoding` / `ControlGrant` SHA256 mismatch surface without avoiding the joined-host upgrade (old v0.7.0 joined hosts still read at most 4 MiB).

**Other affected surfaces:**
- **Shared MiB error formatter (`src/etude/push.py`)**: extract one helper (e.g. `describe_payload_limit(actual: int, limit: int) -> str`) used by `control_request` and `server/journal._encode_outbox` so MiB limits are never hardcoded and monkeypatched sub-MiB limits in tests format cleanly in bytes rather than `0 MiB`.
- **Heartbeat transfer timeout (`src/etude/join.py`)**: add `_HEARTBEAT_EXCHANGE_SECONDS = 30` for `put_heartbeat` in `_Host.heartbeat()` (next to `_EXCHANGE_SECONDS = 5` for `post_machine_join` and `_SOURCE_SECONDS = 60` for `get_machine_source`). Clean shutdown (`SIGTERM`/`SIGINT`) remains strictly capped at `_SHUTDOWN_SECONDS = 5` via the enclosing `limit_time(allowance)` in `join_machine`.
- **No Postgres migration required**: verified `sessions.outbox` (`bytea`, `digest_session_outbox` trigger) and `launcher_runs.spec` (`jsonb`) have no byte-length `CHECK` constraints, and `EncryptionKeyring` (AES-256-GCM) handles 32 MiB payloads directly.
- **No `RunRecord.config` conflict**: verified `_hold_group` (`src/etude/jobs.py:1044`) does not populate `RunRecord.config` (1 MiB `max_length` applies only to standalone `RunRecord.config`; launched jobs store config in `RunRecord.submission.spec.config`, which is unbounded).
- **Worker execution**: verified `work.config` is written to a file (`ETUDE_CONFIG=<path>`, `src/etude/launch/worker/attempts.py:226-228`), never an env var (`ARG_MAX` safe).
- **Documentation**: update limit numbers in `docs/limits.md`, `docs/dev/server.md`, `docs/dev/launcher.md`, `docs/dev/providers.md`, and add an upgrade note in `release/UNRELEASED.md`.

## Boundaries & security

- **Latency / transfer**: downloading a worst-case 32 MiB `MachineReply` inside `_HEARTBEAT_EXCHANGE_SECONDS = 30` requires ~8.5 Mbit/s, matching `/api/launch`'s existing 64 MiB / 60s (~9 Mbit/s) bar; steady-state heartbeats send `MachineReply(unchanged=(session,))` (~30 bytes) every 5s. `_HEARTBEAT_EXCHANGE_SECONDS = 30` stays well under the 120s owned-machine `_QUIET` staleness window.
- **Memory & connection slots**: `EtudeServer` caps concurrent connections at `--request-limit` (default 8) and body reads at `--request-timeout` (default 60s). Every affected route verifies its HMAC-SHA384 grant (`ControlGrant`, `MachineGrant`, `AttemptGrant`) before checking `Content-Length` or reading the body. Peak per-request memory (16 MiB quote, 32 MiB outbox/observation) stays strictly below `/api/launch`'s existing 64 MiB ceiling.
- **Client reply bound**: reading `MAX_MACHINE_REPLY_BYTES + 1` in `push._exchange` bounds host memory and surfaces oversized replies as `OSError` (logged and retried with backoff by `join_machine`).
- **Rollout compatibility**: rentals automatically install the server's bundled `etude-sdk`; existing owned-pool joined hosts running `etude-sdk` <=0.7.0 still truncate replies above 4 MiB and must be upgraded before dispatching >4 MiB outboxes (documented in `release/UNRELEASED.md`; `MIN_CLIENT_VERSION` stays `None` until after release).
- **Security review**: no auth, key-wrapping, secret-handling, or untrusted-input parsing changes; `lf security-review` is not needed.

## What goes

- Hardcoded `"4 MiB"` outbox refusal string in `src/etude/server/journal.py:43` and its two hardcoded `"exceeds 4 MiB"` assertions in `tests/test_machines.py:1020,1026` (replaced by dynamic MiB formatting and assertions).
- Silent truncation read `response.read(MAX_MACHINE_REPLY_BYTES)` in `src/etude/push.py:771` (replaced by bounded `+ 1` overflow check).
- Unintended sharing of `MAX_QUOTE_REQUEST_BYTES` by `/api/observation` and `/api/ondemands/{name}/rent` in `src/etude/server/http.py:527,530` (replaced by `_MAX_CONTROL_REQUEST_BYTES = 1024 * 1024`).
- **Exclusions (out of scope)**: no `EvalGroup` schema compaction or `AttemptContext.config` deduplication (would alter `job_id` / wire schemas), no HTTP `Content-Encoding: gzip` negotiation, no `MIN_CLIENT_VERSION` bump.

## Passes

### Pass 1 — Raise limits, unify MiB diagnostics, add overflow & timeout guards, docs, and multi-hundred-match `EvalJob` tests

1. **`src/etude/push.py`**:
   - Raise `MAX_QUOTE_REQUEST_BYTES = 16 * 1024 * 1024`, `MAX_MACHINE_REPLY_BYTES = 32 * 1024 * 1024`, `MAX_OBSERVATION_BYTES = 32 * 1024 * 1024`.
   - Add `describe_payload_limit(actual: int, limit: int) -> str` (using `ceil(actual * 10 / mib) / 10` and `limit // mib` for MiB-aligned limits, falling back to bytes below 1 MiB) and use it in `control_request`.
   - Update `_exchange` to read `MAX_MACHINE_REPLY_BYTES + 1` and raise `OSError` with the formatted limit if exceeded.
2. **`src/etude/server/http.py`**:
   - Define `_MAX_CONTROL_REQUEST_BYTES = 1024 * 1024` for `POST /api/observation` and `POST /api/ondemands/{name}/rent` while keeping `POST /api/quote` on `MAX_QUOTE_REQUEST_BYTES`.
3. **`src/etude/server/journal.py`**:
   - Replace hardcoded `"4 MiB"` in `_encode_outbox` with `describe_payload_limit(size, MAX_MACHINE_REPLY_BYTES)` (`f"{runs}: session outbox is X.Y MiB (limit 32 MiB)"`).
4. **`src/etude/join.py`**:
   - Add `_HEARTBEAT_EXCHANGE_SECONDS = 30` and pass it to `put_heartbeat` in `_Host.heartbeat()`.
5. **Tests (`tests/test_control_plane.py`, `tests/test_machines.py`)**:
   - Assert exact raised constants (`16 MiB`, `32 MiB`, `32 MiB`), server-side `413` on `/api/quote` at `MAX_QUOTE_REQUEST_BYTES + 1`, server-side `413` on `/api/observation` and `/api/ondemands/{name}/rent` at `1 MiB + 1`, and client preflight MiB detail for both `/api/launch` and `/api/quote`.
   - Update `test_heartbeat_repeats_a_dispatch_only_until_applied` for dynamic outbox error messages (testing both MiB-formatted refusal and sub-MiB monkeypatch).
   - Add a `put_heartbeat` reply-overflow test proving `_exchange` raises `OSError` at `MAX_MACHINE_REPLY_BYTES + 1`.
   - Add end-to-end tests with a multi-hundred-match `EvalJob` (>2 MiB quote JSON, >4 MiB session outbox) covering `POST /api/quote`, `POST /api/launch`, `PostgresJournal.prepare`, `PUT /api/machines/{name}` (`_Host.heartbeat` + `_Host.apply`), and `POST /api/attempts` (`post_observation`).
6. **Docs (`docs/limits.md`, `docs/dev/server.md`, `docs/dev/launcher.md`, `docs/dev/providers.md`, `release/UNRELEASED.md`)**:
   - Update all documented 1 MiB `/api/quote` and 4 MiB outbox/`MachineReply` references and add the release note warning operators to upgrade joined hosts before dispatching >4 MiB outboxes.
7. **Verify**: run `uv run pytest`, `uv run mypy`, `uv run ruff check .`, `uv run ruff format --check .`.
