# Etude Server

```bash
export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
uv run --extra server etude server upgrade
issuer_key="$(uv run --extra server etude server key create --owner alice --root '*')"
uv run --extra server etude server run --experiments examples/prototype.py
```

Run these commands on the server host with `ETUDE_SERVER_DATABASE_URL` set.
The `key create` command uses the database URL and `ETUDE_SERVER_ENCRYPTION_KEY`.
Save the server's `etudeenc_` encryption key and pass the issuer key to the
controller as `ETUDE_SERVER_KEY`. The [tracking guide](../tracking.md#etude-server)
covers the full local setup and the live pages.

## Deployment

- Pin `ETUDE_SERVER_URL` to the public HTTPS origin. On Fly or another cloud,
  use a Cloudflare proxy or verify that your TLS 1.3 edge negotiates
  `X25519MLKEM768`. Verify the proxy-to-origin hop separately when it uses
  TLS. See [Cloudflare's post-quantum settings](https://developers.cloudflare.com/ssl/post-quantum-cryptography/pqc-cloudflare-products/).
- Use Debian Trixie or newer with OpenSSL 3.5+ for hosted containers. Verify
  that the Python HTTPS client and libpq actually use a TLS stack with
  `X25519MLKEM768` enabled for Postgres and outbound HTTPS to WorkOS,
  S3/R2 and provider APIs. Both peers must support the group to negotiate it.
  Use `PSYCOPG_IMPL=python` with system
  libpq when the bundled wheel's libraries do not offer the required group.
  See the [OpenSSL group defaults](https://docs.openssl.org/3.5/man3/SSL_CONF_cmd/)
  and [Psycopg installation modes](https://www.psycopg.org/psycopg3/docs/basic/install.html).
- For remote Postgres, including Neon, set `sslmode=verify-full` on the
  database URL and configure a trusted CA. Use a libpq build that can
  enforce TLS 1.3 and verify the negotiated group against the actual endpoint
  if you require hybrid key agreement. See [libpq's TLS configuration](https://www.postgresql.org/docs/current/libpq-ssl.html).
- If the authentication proxy uses WorkOS or issues its own session cookies,
  use at least 256 bits of entropy for operator-generated secrets. Set session
  cookies `HttpOnly`, `Secure` and `SameSite=Strict`.

## Roles

- The **controller** launches work, owns budgets and attempt ordering in
  `launcher.sqlite`, and issues grants. It runs on your laptop or an SSH host
  with `etude-sdk[controller]`.
- The **worker** runs training or evaluation with the base install. It delivers
  the portable record to your bucket and publishes live attempt evidence.
- The **server** uses `etude-sdk[server]` and Postgres to serve run state, curves,
  console tails and reports. Shared deployments put the UI behind an
  authentication proxy or on a private network.

An issuer signs `ServerGrant` with its 384-bit HMAC-SHA384 key in
`ETUDE_SERVER_KEY`. The controller signs for workers, and local CLI runs sign
in the parent process. A grant names one origin, run UID and attempt, its
issue time and expiration, and optionally a storage root. The server uses its
256-bit `ETUDE_SERVER_ENCRYPTION_KEY` to unwrap each key with AES-256-GCM.
The wrapping authenticates the key ID and owner. Before listening, the server
unwraps every active key and caches them in memory. If startup reports a key
unwrap failure, check `ETUDE_SERVER_ENCRYPTION_KEY` against the key saved for
this database. The server rereads `issuer_keys` for an unknown `kid` at most
every five seconds. The accepting transaction checks revocation and enforces
the run's owner and the issuer key's storage scope.

Controller grants carry the allocation's attempt number. Postgres assigns
local attempts a number on their first accepted push. The run row lock
fences writes to the highest accepted number. A superseded publisher stops on
`409 superseded_attempt`. Registering a new attempt clears the preceding
attempt's run and member outcomes. Previous sealed results stay available.
The run UID keeps `/runs/UID` stable across attempts and storage roots.

## Push protocol

`etude.push` defines the grants, evidence keys and request bodies shared by the
publisher and server. Each route requires a bearer grant. Local file roots
require a loopback grant origin; a server bound beyond loopback must pin its
HTTPS origin with `ETUDE_SERVER_URL`.

Grants require explicit `v` and `iat` claims and reject unknown claims.
Version 1 uses HMAC-SHA384.
Once released, security-sensitive changes to claims require a new protocol version.
The `repair` claim authorizes a numbered controller exit and prevents an
unnumbered repair from starting a new attempt on an existing run.
Portable `run.json` and `outcome.json` accept additive top-level fields.
The server retains the submitted bytes and validates the fields it understands.

| Route | Body |
| --- | --- |
| `POST /api/attempts` | `AttemptObservation` JSON with the producer sequence, execution state, progress, display context and sanitized console tail. |
| `POST /api/attempts/exit` | Controller `AttemptExit` JSON for one numbered attempt, authorized by a grant with `repair: true`. |
| `POST /api/files` | Bounded binary run files, including declarations, outcomes, sealed metrics and checkpoint descriptors. Headers give the run-relative key, SHA256 and modification time. |
| `POST /api/blocks` | `SealedBlock` JSON for evaluation blocks, with the index and every object's exact key, SHA256 and byte length under the grant's storage root. |

Each attempt has one publisher. Local commands and directory or SSH workers
publish directly from the run folder. Bucket couriers publish evaluation seals
and outcomes after successful bucket delivery. The courier clears inherited
root and group member outcomes after restore, before handing over the attempt.
Directory and SSH workers clear them before starting. The last push prioritizes
the terminal observation and root outcome ahead of buffered files, and retries
within five seconds of the remaining delivery allowance.

The scheduler posts the ledger exit once after settling an attempt. It gives
the request up to one second and records failures in the run's diagnostics.
The exit can be recorded before the worker has published any tracking data.
If registration has no storage root, the first accepted file with a rooted
grant supplies it for the attempt's run page.

`etude server publish --run RUN` is an explicit wait on the controller. It uses
the latest allocation and its configured bucket root from `launcher.sqlite`,
or the controller's own `track` folder for the local pool. Any `ROOT` supplied
must match that root. For an SSH host's disk, pass the retained directory as `ROOT`. The
command verifies the canonical `run.json` UID before replaying retained files
through the regular ingest routes. The ledger supplies the exit when the
attempt has settled. A worker receipt can supply a console tail and start time.
When no declaration was written, the command can publish the ledger exit alone.
The exit endpoint preserves the worker sequence and console cursors.
Ownership and attempt fencing apply to all repair writes. Only the explicit
publish command lists storage, from the client.

## Storage and reads

The bucket holds the portable scientific record, including checkpoints, raw
Parquet and replay packs. The server uses the signed root and reads evaluation
objects by exact key with its own credentials. On ingest it checks the attempt,
run and member prerequisites and the key's storage scope before probing each
object with a one-byte read. A root outside that scope sets
`server_storage_root_refused` on the active run. The probes release the run
lock. The commit rechecks the prerequisites and stores the index and object
locators together. Reports read object locations from `run_objects` and
verify each table's SHA256 and byte length through the shared cache. These
paths make zero bucket listing requests.

| Postgres table | Contents |
| --- | --- |
| `issuer_keys` | Each wrapped issuer key with its owner, storage roots and revocation |
| `runs` | Run identity, active attempt, state, liveness and projection diagnostics |
| `attempts` | Ordered worker observations and controller exits |
| `run_files` | Validated run files and sealed training metrics |
| `run_objects` | Evaluation object locators and fingerprints |
| `run_charts` | Projected training series |
| `reports` | Cached HTML, evaluation card chart and input revisions |

`http.py` owns the routes. `store.py` owns ingest and snapshots, `pages.py`
renders the live UI, and `schema.py` applies Alembic revisions from
`migrations/`. For a database created before the first server release, create
a fresh database, run `etude server upgrade` and create issuer keys for each
owner. Replay retained evidence with `etude server publish`.
The server derives progress time on its own clock. A successful
push acknowledges committed evidence. A single background projector coalesces
pending chart rebuilds by run UID, reads chart inputs from a committed snapshot,
and publishes only if its revision is still current. Startup reconciles
unfinished projections. A custom report
loads the trusted Python declarations under `--experiments` on the server;
pushed eval blocks contribute rows, and only the declaration's rollups run as SQL.
Report builds release the Postgres snapshot before fetching registered tables
or opening DuckDB. A failed rebuild retains the last successful report.
Experiment cards read the cached chart from Postgres. Polls read its build
timestamp with the run summaries and load the chart when that version changes.

Each connection takes one request slot through response or disconnect. The
server returns `503` when all slots are occupied (`--request-limit`, default
8). `--request-timeout` defaults to 10 seconds for socket idle I/O and caps
the entire evidence body read, which returns `408` on expiry. Browser pages
use the deployment's authentication proxy or private network. Responses carry
`nosniff`, `no-referrer` and `SAMEORIGIN`, with HSTS for HTTPS. Report refresh
POSTs also require the configured public origin or, on an unpinned local
server, the printed listener origin. The server uses `Referer` when `Origin`
is absent.

## Deferred

Pushed report declarations and controller queue or spend updates, standalone
SDK push, evaluation rollup projections and replay serving, and workspace
authorization are future work.
