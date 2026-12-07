# Plan: Let large `EvalJob`s through `/api/quote` and the session outbox

## Outcome & demo

Multi-hundred-match `EvalJob`s (640-match `tla_scene_allocation` at ~2.1 MiB quote JSON, 204-tournament `tla_nested_curriculum` at ~1.3 MiB) succeed end-to-end through `POST /api/quote`, `POST /api/launch`, outbox sealing (`PostgresJournal`), heartbeat delivery (`PUT /api/machines/{name}`) and attempt observation (`POST /api/attempts`). Oversized payloads fail early with the measured size and the real limit.

Two changes do it, in this order of importance:

1. **A launched run's config crosses to its host once.** Today the outbox carries it twice (`Work.config` and `ServerGrantTarget.context.config`), and the worker then posts the second copy back to the server inside every `AttemptObservation`. The server already owns that text in `launcher_runs.spec`. Hosted grants stop carrying it; the run page reads it from the spec.
2. **The limits rise**: `/api/quote` 1 MiB -> 16 MiB, `MachineReply` 4 MiB -> 32 MiB.

With (1), the failing 2.1 MiB job seals a ~2.2 MiB outbox, which also fits the 4 MiB read of joined hosts still on `etude-sdk` 0.7.0.

**Headless acceptance check (demo):**

```bash
uv run pytest tests/test_control_plane.py tests/test_machines.py tests/test_server.py -k "large_eval_job or oversized_json or heartbeat_repeats_a_dispatch or machine_reply_limit or launched_config"
```

Against a live local `EtudeServer` + Postgres (`live_server` + `pool_scheduler`) with a real multi-hundred-match `EvalJob` (>2 MiB `QuoteRequest`):

1. `ServerClient.quote` succeeds on `POST /api/quote`.
2. `ServerClient.launch` -> `Scheduler.tick()` -> `PostgresJournal.prepare` seals the outbox.
3. `_Host.heartbeat` -> `_Host.apply` receives the full `MachineReply`, writes `packet.json` and `.server/<attempt>.json`, and `post_observation` succeeds on `POST /api/attempts`.
4. Oversized `/api/quote` (>16 MiB) fails client-side before sending with `etude: payload_too_large: quote request is 16.1 MiB (limit 16 MiB)` and server-side with `413 {"code": "payload_too_large"}`; an oversized outbox fails in `_encode_outbox` with `<runs>: session outbox is 32.1 MiB (limit 32 MiB)`; an oversized heartbeat reply raises `OSError` instead of truncating.

Then `uv run pytest`, `uv run mypy`, `uv run ruff check .`, `uv run ruff format --check .`.

## Review targets

Checkable once code exists; the next `concept-review` marks each met or unmet.

- **Config crosses once (counting test).** For the large `EvalJob` fixture, `len(MachineReply JSON) < 1.25 * len(QuoteRequest JSON)`, and the `ServerGrantTarget` placed at `.server/<attempt>.json` has `context.config is None`.
- **Observations stay small.** The `AttemptObservation` the worker posts for that run, console excluded, is under 64 KiB. `MAX_OBSERVATION_BYTES` is unchanged at 8 MiB.
- **The page still shows the config.** A launched run's Config tab renders the sanitized `launcher_runs.spec` config when `attempt.context.config` is `None`; an attempt stored before this change (context carries config) and a CLI-published attempt (`etude train`, no launcher row) render as before.
- **No second formatter.** One `describe_payload_limit` in `push.py` writes every size-limit message in `push.py`, `publisher.py` and `server/journal.py`; no `"4 MiB"`, `"64 KiB"` or `// 2**20` literal remains in a message.
- **No truncated reply.** A 200 reply one byte over `MAX_MACHINE_REPLY_BYTES` raises `OSError` naming the limit.

## Source of truth & affected surfaces

One fact, one owner: **a launched run's config text lives in `launcher_runs.spec.config`.** It travels to the host in `Work.config` (the worker writes it to the `ETUDE_CONFIG` file). `AttemptContext.config` remains the source only for attempts published by `etude train`, where the author's process is the only one that has the text.

Wire limits live in `src/etude/push.py`:

| Constant | Old | New | Consumers | Error behavior |
| --- | --- | --- | --- | --- |
| `MAX_QUOTE_REQUEST_BYTES` | 1 MiB | **16 MiB** | `push.control_request` preflight, `server/http.py` `POST /api/quote` | Client refuses before upload with `EtudeError("payload_too_large", 413, detail="quote request is X.Y MiB (limit 16 MiB)")`; server `413 {"code": "payload_too_large"}`. |
| `MAX_MACHINE_REPLY_BYTES` | 4 MiB | **32 MiB** | `server/journal._encode_outbox`, `push._exchange` reply read | `_encode_outbox` refuses before sealing or renting with `Refused("<runs>: session outbox is X.Y MiB (limit 32 MiB)")`; `_exchange` reads limit + 1 and raises `OSError` past it. |
| `MAX_OBSERVATION_BYTES` | 8 MiB | **8 MiB (unchanged)** | `POST /api/attempts` | Launched attempts no longer echo config, so nothing here grows. |
| `_MAX_CONTROL_REQUEST_BYTES` (new, private to `server/http.py`) | shared 1 MiB | **1 MiB** | `POST /api/observation`, `POST /api/ondemands/{name}/rent` | These reused the quote constant only because it was 1 MiB; they stay there. |

**Why these numbers.** A quote request holds every run of one launch; an outbox holds every piece of work placed on one session, once each after this change. 16 MiB is ~7.6x the failing request. 32 MiB leaves a session room for two full-size requests' worth of work plus grants and signed URLs. The two limits bound different sums and neither bounds one job; see Deferred findings.

**Why not compression.** Compressing `Job.config` would change `job_id` (`src/etude/spec.py:396`) and break `ETUDE_CONFIG` readers. HTTP `Content-Encoding: gzip` adds negotiation, zip-bomb bounds and `ControlGrant` SHA256 questions, and old joined hosts would not send `Accept-Encoding` anyway.

**Other affected surfaces:**

- **Hosted grant context (`src/etude/launch/schemas.py`, `describe_attempt`)**: `config=None`. The field is already `str | None`, so there is no schema change. The same function feeds the scheduler's settled `AttemptExit`, which therefore also stops storing a copy per attempt in `attempts.controller_exit`.
- **Run page (`src/etude/server/store.py` detail query, `projection.RunDetail`, `pages._attempt_panel`)**: when `attempt.context.config` is `None`, render `launcher_runs.spec ->> 'config'` (already joinable through `run_uid`, see `RUN_PLACEMENT_JOIN` in `server/control.py`). Sanitize at render with `etude.errors.sanitize`, as `describe_attempt` did before. Select it only for the tabs that show config; the existing comment at `store.py:773` says headers must render without reading job config.
- **Size message (`src/etude/push.py`)**: `describe_payload_limit(actual: int, limit: int) -> str`, rounding the actual size up to 0.1 of the limit's unit (MiB, or KiB below 1 MiB). Used by `control_request`, `put_heartbeat` (today a literal `"64 KiB"`), `_exchange`, `server/journal._encode_outbox` (today a literal `"4 MiB"`) and `publisher.py:351` (today `MAX_FILE_BYTES // 2**20`).
- **Heartbeat transfer time (`src/etude/join.py`)**: `_HEARTBEAT_EXCHANGE_SECONDS = 30` for `put_heartbeat` in `_Host.heartbeat()`. Clean shutdown stays capped at `_SHUTDOWN_SECONDS = 5` through the enclosing `limit_time(allowance)`.
- **No Postgres migration**: `sessions.outbox` (`bytea`) and `launcher_runs.spec` (`jsonb`) have no length checks; `EncryptionKeyring` handles 32 MiB.
- **Worker execution**: `work.config` is written to a file (`src/etude/launch/worker/attempts.py:226-228`), never an environment variable.
- **Docs (written)**: `docs/limits.md`, `docs/dev/server.md`, `docs/dev/launcher.md`, `docs/dev/providers.md`, `release/UNRELEASED.md`.

## Boundaries & security

- **Transfer**: a worst-case 32 MiB reply in 30 s needs ~8.5 Mbit/s, the same bar as `/api/launch` (64 MiB / 60 s). Steady-state heartbeats send `MachineReply(unchanged=(session,))`. 30 s stays under the 120 s `_QUIET` window.
- **Memory & connection slots**: `--request-limit` (default 8) and `--request-timeout` (default 60 s) are unchanged. Every affected route verifies its HMAC-SHA384 grant before reading the body. Peak per-request memory stays below `/api/launch`'s 64 MiB.
- **Rollout**: the server issues grants, so the config removal needs no client upgrade and old workers pass the context through untouched. Joined hosts on `etude-sdk` <= 0.7.0 still read at most 4 MiB of reply and must upgrade before a session's outbox passes that; say so in `release/UNRELEASED.md`. `MIN_CLIENT_VERSION` stays `None`.
- **Rollback**: attempts observed while the new server ran have no config in their stored observation; an older server shows "No config received." for them. The text is still in `launcher_runs.spec`.
- **Security**: the config shown on the page now comes from the spec rather than a pre-sanitized copy, so the render must call `sanitize`. No auth, key-wrapping or grant changes.

## What goes

- `config=sanitize(spec.config) ...` in `describe_attempt`: the second copy in every outbox, every observation and every controller exit.
- The literal `"4 MiB"` in `server/journal.py:43`, `"64 KiB"` in `push.put_heartbeat`, the inline MiB arithmetic in `push.control_request` and `publisher.py:351`.
- The truncating `response.read(MAX_MACHINE_REPLY_BYTES)` in `push._exchange`.
- `MAX_QUOTE_REQUEST_BYTES` as the limit of `/api/observation` and `/api/ondemands/{name}/rent`.
- **Out of scope**: `EvalGroup` schema compaction, HTTP compression, a `MIN_CLIENT_VERSION` bump, shedding finished work from a kept session's outbox, a per-job config limit at admission.

## Passes

### Pass 1 — Config crosses once; limits rise; one size message

1. **`src/etude/launch/schemas.py`**: `describe_attempt` sets `config=None`; update its docstring.
2. **`src/etude/server/store.py`, `projection.py`, `pages.py`**: the run detail carries the launched spec's config for the config-bearing tabs; `_attempt_panel` prefers `attempt.context.config` and falls back to it, sanitized.
3. **`src/etude/push.py`**: `MAX_QUOTE_REQUEST_BYTES = 16 * 1024 * 1024`, `MAX_MACHINE_REPLY_BYTES = 32 * 1024 * 1024`; add `describe_payload_limit` and use it in `control_request`, `put_heartbeat` and `_exchange`; `_exchange` reads limit + 1 and raises `OSError` past it.
4. **`src/etude/server/http.py`**: `_MAX_CONTROL_REQUEST_BYTES = 1024 * 1024` for `/api/observation` and `/api/ondemands/{name}/rent`.
5. **`src/etude/server/journal.py`, `src/etude/publisher.py`**: size messages through `describe_payload_limit`.
6. **`src/etude/join.py`**: `_HEARTBEAT_EXCHANGE_SECONDS = 30` for `put_heartbeat`.
7. **Tests** (`tests/test_control_plane.py`, `tests/test_machines.py`, `tests/test_server.py`): the Review targets above, plus exact constants, server `413` at each limit + 1, client preflight detail for `/api/launch` and `/api/quote`, and the updated outbox refusal text in `test_heartbeat_repeats_a_dispatch_only_until_applied`.
8. **Docs**: written ahead of implementation (`docs/limits.md`, `docs/dev/server.md`, `docs/dev/launcher.md`, `docs/dev/providers.md`, `release/UNRELEASED.md`); re-check against final error text if anything shifts during implementation.
9. **Verify**: `uv run pytest`, `uv run mypy`, `uv run ruff check .`, `uv run ruff format --check .`.

## Deferred findings

For `ship-review`; none blocks this outcome.

- **A kept session's outbox only grows.** `PostgresJournal.add` appends work and nothing removes finished work, so the limit is a budget for the session's whole life, and each addition resends every earlier config. After this change a kept rental holds roughly fifteen 2.1 MiB jobs before `add` refuses the next one and its attempt is marked failed (arithmetic from the 32 MiB limit, not measured). The refusal names the newest run, which is not the cause. Separate outcome: a host protocol change so finished work leaves the outbox.
- **No limit bounds one job.** `/api/quote` bounds a launch's runs together; `/api/launch` admits 64 MiB; the outbox bounds a session's work together. A single run with a config between 32 and 64 MiB is admitted by `launch` and fails at dispatch. Separate outcome: one per-job config limit checked at admission, from which the wire limits follow. Adding `max_length` to `Job.config` would also validate stored rows, so it needs its own look.
- **`etude train` attempts still resend their config with every observation** (`publisher.py:391`). Unchanged by this work; the same fix as above would need a server-side home for a CLI run's config.
- **`MAX_MACHINE_REPLY_BYTES` bounds every 200 reply `_exchange` reads**, including `POST /api/files` and `/api/attempts`, not only heartbeats. Naming only.
