# Security Review — Open-Invite Tournaments, External Entrants & Public Server

Scope: full branch diff against `origin/main` (`cfc534bb` + follow-up fixes).

## Findings (fixed in this branch)

### 1. [HIGH] Cross-origin redirect forwarded `HF_TOKEN` off-origin (`src/etude/eval/artifacts.py:108-146`)
- **Path:** `_source_for` attached `Authorization: Bearer <HF_TOKEN>` on `hf://` downloads and called `open_http(request)` with default `redirect=True`. Hugging Face `/resolve/<rev>/<path>` responds with `302` to presigned CDN/S3 hosts; Python's `urllib` copies `Authorization` onto cross-origin redirects, leaking `HF_TOKEN` to third-party storage hosts (and breaking S3 presigned URLs).
- **Fix:** `_HttpSource._get` now calls `open_http(..., redirect=False)`, follows up to 5 redirects manually, refuses `https -> http` downgrades, and strips `Authorization` whenever `(scheme, netloc)` changes.
- **Regression test:** `tests/test_publish.py::test_hf_stage_strips_authorization_on_cross_origin_redirect`.

### 2. [MEDIUM] Plaintext `http://` allowed for non-loopback `HF_ENDPOINT` (`src/etude/publish.py`, `src/etude/eval/artifacts.py`)
- **Path:** Setting `HF_ENDPOINT=http://...` to a non-loopback host would transmit `Authorization: Bearer <HF_TOKEN>` in plaintext, and `publish.py` previously allowed HTTP redirects on authenticated commit/LFS calls.
- **Fix:** Both `resolve_hf_url` and `_publish_hf` now require `https://` for any non-loopback host via `etude.tls.loopback`, and all `publish.py` HTTP requests pass `redirect=False`.
- **Regression test:** `tests/test_publish.py::test_publish_checkpoint_requires_hf_token_without_leaking_secrets`.

### 3. [MEDIUM] Container entrant hardening (`src/etude/eval/sandbox.py:603-616`)
- **Path:** `build_container_command` applied `--network=none --read-only` and memory/PID limits but did not drop Linux capabilities or set `no-new-privileges`.
- **Fix:** Added `--cap-drop=ALL` and `--security-opt=no-new-privileges:true`.

## Verified safe boundaries

- **Public read-only Etude Server (`src/etude/server/http.py`, `pages.py`, `public_api.py`):**
  - `--public` blocks `/machines`, `/machines/status`, `?tab=console` (`404`), browser report rebuilds (`403 server_public_read_only`), browser controls `/runs/*/cancel`, `/machines/*/terminate`, `/machines/*/turn` (`403 server_public_read_only`), and all operator APIs (`404`).
  - Public `GET /experiments/<name>/report` and `/api/public/*` read only pre-built Postgres snapshots (zero DuckDB execution) and return generic 5xx messages without exception details.
  - Grant-authenticated machine/worker ingest routes (`/api/files`, `/api/attempts`, `PUT /api/machines/{name}`, `GET /api/machines/{name}/sources/{digest}`) enforce HMAC-SHA384 grant signature, role, and pinned machine name.
- **Artifact staging (`src/etude/eval/records.py`, `artifacts.py`):**
  - `PinnedArtifact._relative_name` rejects `\`, leading `/`, `.`, and `..` before staging.
  - Every artifact is verified against pinned SHA-256 and byte length in `etude.cache.Cache` and exposed mode `0444`.
- **Entrant subprocess isolation (`src/etude/eval/sandbox.py`):**
  - `_SAFE_ENV_KEYS` passes a strict allowlist (never `AWS_*`, `R2_*`, `ETUDE_SERVER_*`, `HF_TOKEN`, or provider keys).
  - Frame lengths are bounded by `limits.max_frame_bytes`; Unix socket temp dirs are created `0700`.
  - Documented boundary: `UvRuntime` isolates dependencies and env vars (not OS network/syscalls); untrusted external submissions must run under `ContainerRuntime`.
- **Outbound telemetry (`src/etude/hardware.py`, `join.py`, `push.py`, `server/machines.py`):**
  - Carries only scalar host utilization (`cpu_load_1m`, `memory_*_mb`, `gpu_util_percent`, `gpu_memory_*_mb`) over existing `MachineGrant`-signed `PUT /api/machines/{name}`, rendered only on private `/machines`.
