# Etude Server

```text
thin CLI (admin/member key) ──POST /api/source-uploads──▶ server run (Web; no provider keys;
  │   (storage-backed miss: raw binary PUT to S3/R2)       env-only object bucket keys for presigning) ──▶ Postgres
  └───────────────────────────POST /api/launch──────────▶   ▲  ▲  ▲                                         ▲  │
                                                            │  │  │                                         │  │
provisioner (no HTTP; sole Scheduler + secrets / etude.aws)─┼──┼──┼── writes wrapped sessions.outbox ───────┘  │
  │   PostgresJournal (+ BucketStorage for S3/R2 data plane)│  │  │   & outbox_sha256, stages inline sources,  │
  │                                                         │  │  │   mints rental join tokens, rents          │
  └─provider API + guardian + bootstrap.py──────────────────┼──┼──┼── clouds, refreshes offers & bills ◀───────┘
        │ (ETUDE_SERVER_URL + ETUDE_JOIN_TOKEN +            │  │  │
        │  ETUDE_GUARDIAN + package & bootstrap.log URLs)   │  │  │
        ▼                                                   │  │  │
owned host (`etude machine join`) or cloud rental (`--ephemeral`) │
  ├─Bearer etudejoin_…──────────▶ POST /api/machines/join ──┘  │  │ (owned: machine.json; rental: in-memory)
  ├─MachineGrant (pinned name)──▶ PUT /api/machines/{name} ────┘  │ (MachineHardware + SessionReport + outbox digest; changed Outbox back)
  ├─MachineGrant────────────────▶ GET /api/machines/{name}/sources/{sha256} (storage-less owned pools)
  ├─local Courier (storage-backed)──▶ S3/R2 data plane (sources, restore, checkpoints, out/, outputs/, attempts/<id>.json)
  └─isolated `etude worker DIRECTORY` (ETUDE_SERVER_*/JOIN_TOKEN stripped; AttemptGrant in session/.server/<attempt>.json)
        └──AttemptGrant─────────▶ POST /api/attempts, POST /api/files
```

```bash
# Process 1 — internet-facing Web/API/UI (zero cloud provider keys or R2_API_TOKEN)
export ETUDE_SERVER_ENCRYPTION_KEY="$(uv run --extra server etude server encryption-key generate)"
# Required only when targets use S3/R2 storage (for presigned direct source uploads;
# env-only allowlist — never R2_API_TOKEN, provider keys, ~/.aws, AWS CLI or IMDS):
# export R2_ACCOUNT_ID=... R2_ACCESS_KEY_ID=... R2_SECRET_ACCESS_KEY=...
# or: export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
uv run --extra server etude server upgrade
admin_key="$(uv run --extra server etude server key create --owner alice --role admin)"
member_key="$(uv run --extra server etude server key create --owner bob)"
uv run --extra server etude server run

# Process 2 — private headless Provisioner (separate shell or container, no HTTP listener; includes Colab)
# Reuse the same ETUDE_SERVER_ENCRYPTION_KEY and ETUDE_SERVER_URL.
# Use a rental-reachable HTTPS origin (e.g. https://etude.example.com) to rent cloud GPUs;
# http://127.0.0.1:8765 works only for local runs and same-host pools.
export ETUDE_SERVER_ENCRYPTION_KEY="etudeenc_..."
export ETUDE_SERVER_URL=https://etude.example.com
export ETUDE_SECRETS_DIR=/run/secrets/etude
uv run --extra server etude server provisioner
```

Run Process 1 with `etude-sdk[server]`, `ETUDE_SERVER_DATABASE_URL`
(or `--database-url`), `ETUDE_SERVER_ENCRYPTION_KEY`, and—when serving
storage-backed pools or cloud rentals—object-only S3/R2 bucket environment
variables (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` or
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`)
used to check and presign direct source archive uploads and to relay those
archives to joined machines without storage on hybrid launches. Web never reads
`R2_API_TOKEN`, GPU provider keys, `~/.aws`, AWS CLI credentials or EC2 IMDS;
storage-less pools need no bucket keys on Web. Run Process 2 in a
separate container or host with `etude-sdk[server]` (which includes Google
Colab), the same database URL and encryption key (for wrapping session outboxes
and signing worker `AttemptGrant`s for `ETUDE_SERVER_URL`), and mounted
cloud/bucket secret files or AWS credentials. With both database options
omitted, `etude server upgrade` creates and migrates `$ETUDE_HOME/postgres`
using `pgserver` with Python 3.12 on macOS and Linux x86_64, and subsequent
server commands attach over a private Unix socket. Save the server's
`etudeenc_` encryption key and pass each `admin` or `member` issuer key as
`ETUDE_SERVER_KEY`. For a single-user deployment, `etude server up` manages
the encryption key, the local admin key and both processes. See the
[tracking guide](../tracking.md#etude-server) for setup, control-plane pages
and machine enrollment.

## Deployment

- Pin `ETUDE_SERVER_URL` to the public HTTPS origin. On Fly or another cloud,
  use a Cloudflare proxy or verify that your TLS 1.3 edge negotiates
  `X25519MLKEM768`. Verify the proxy-to-origin hop separately when it uses
  TLS. See [Cloudflare's post-quantum settings](https://developers.cloudflare.com/ssl/post-quantum-cryptography/pqc-cloudflare-products/).
- Use Debian Trixie or newer with OpenSSL 3.5+ for hosted containers. Verify
  that the Python HTTPS client and libpq actually use a TLS stack with
  `X25519MLKEM768` enabled for Postgres and outbound HTTPS to WorkOS. Both
  peers must support the group to negotiate it. Use `PSYCOPG_IMPL=python` with
  system libpq when the bundled wheel's libraries do not offer the required group.
  See the [OpenSSL group defaults](https://docs.openssl.org/3.5/man3/SSL_CONF_cmd/)
  and [Psycopg installation modes](https://www.psycopg.org/psycopg3/docs/basic/install.html).
- For remote Postgres, including Neon, set `sslmode=verify-full` on the
  database URL and configure a trusted CA. Use a libpq build that can
  enforce TLS 1.3 and verify the negotiated group against the actual endpoint
  if you require hybrid key agreement. See [libpq's TLS configuration](https://www.postgresql.org/docs/current/libpq-ssl.html).
- Isolate the two server processes. Run `etude server run` (`etude-sdk[server]`)
  as the internet-facing HTTP process with `ETUDE_SERVER_DATABASE_URL`,
  `ETUDE_SERVER_ENCRYPTION_KEY`, and—when serving storage-backed pools or cloud
  rentals—object-only bucket environment variables (`R2_ACCOUNT_ID`,
  `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` for R2; `AWS_ACCESS_KEY_ID`,
  `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN` for S3). Never give Web
  GPU provider keys or `R2_API_TOKEN`; Web does not read `~/.aws`, AWS CLI
  credentials or EC2 IMDS. Storage-less pools require no bucket keys on Web.
  Run `etude server provisioner` (`etude-sdk[server]`) on a private network with
  no HTTP listener, and supply cloud/bucket secrets through mounted files
  (`ETUDE_SECRETS_DIR` or `*_FILE`) or `etude.aws` credential sources.
- On AWS S3, grant Web `s3:GetObject` and `s3:PutObject` for the source keys and
  `s3:ListBucket` on the source bucket so a missing source returns `404` rather
  than `403` to `HEAD`. See [S3 permissions for HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html).
- If the authentication proxy uses WorkOS or issues its own session cookies,
  use at least 256 bits of entropy for deployment-generated secrets. Set session
  cookies `HttpOnly`, `Secure` and `SameSite=Strict`. Browser control buttons
  (`Cancel`, `Terminate`, `Off`, `On`) check same-origin headers without a
  built-in UI login: roles limit a key, not a person, so anyone who passes the
  authentication proxy can use them from the UI; `/api/*` routes still require a
  signed `ControlGrant` from an `admin` or `member` key.

### Hosted Fly deployment

```sh
# Local image check (also run on pull requests that change image inputs)
docker build -f deploy/server/Dockerfile -t etude-server .
docker run --rm etude-server etude server --help

# Retry the roll for the current, CI-proven main commit
gh workflow run deploy-server.yml --ref main

# After the workflow succeeds
curl --fail https://server.etude.gg/healthz
curl --fail https://lab.manabot.gg/healthz
```

The three Fly apps share one Postgres database. Each builds the server image
from the commit that passed CI. The image bundles the locked SDK for rentals.

| App | Config | Role | Secrets held in Fly |
| --- | --- | --- | --- |
| `etude-server-web` (`server.etude.gg`) | `deploy/server/fly.web.toml` | Private Web/API/UI; `[deploy] release_command = "etude server upgrade"` | `ETUDE_SERVER_DATABASE_URL`, `ETUDE_SERVER_ENCRYPTION_KEY`, object-only S3/R2 bucket env keys (never `R2_API_TOKEN` or provider keys) |
| `etude-server-public` (`lab.manabot.gg`) | `deploy/server/fly.public.toml` | Read-only public portal (`ETUDE_SERVER_PUBLIC=1`) | Read-only `ETUDE_SERVER_DATABASE_URL` |
| `etude-server-provisioner` | `deploy/server/fly.provisioner.toml` | Headless `etude server provisioner` (no HTTP listener) | `ETUDE_SERVER_DATABASE_URL`, `ETUDE_SERVER_ENCRYPTION_KEY`, cloud and bucket secrets |

`.github/workflows/deploy-server.yml` rolls the three apps in that order after
`CI` succeeds on a push to `main`. Rolls queue and run one at a time without
interrupting an active deploy. A queued run skips its rollout if `main` has
moved, so a late CI result or rerun cannot roll the server back. Manual runs
also require successful CI at the selected `main` commit. A failed migration or Fly HTTP
health check stops the roll before subsequent apps update. After all three
deploys, both public origins must answer `ok` on `/healthz`.

Before the first roll, restrict the GitHub `server` environment to `main` and
set one [app-scoped Fly deploy token](https://fly.io/docs/security/tokens/#create-deploy-tokens)
per app. Set `FLY_API_TOKEN_WEB`, `FLY_API_TOKEN_PUBLIC` and
`FLY_API_TOKEN_PROVISIONER` for the corresponding apps in the table. For example:

```sh
fly tokens create deploy -a etude-server-web --expiry 2160h |
  gh secret set FLY_API_TOKEN_WEB --env server
```

Rotate each token before its expiry. Database and cloud credentials stay in
Fly, including during migrations. Pull requests that change the image inputs,
Fly config or workflow run the image build and help check without deploy
credentials.

## Roles

- The **thin CLI** (`etude` / `etude.launch.client`, base `etude-sdk`) sends
  `ControlGrant`-signed HTTP requests to `ETUDE_SERVER_URL`. It imports zero
  cloud providers, zero `Scheduler`, zero Postgres or SQLite, and zero SSH.
  Standalone local commands (`check`, `smoke`, `train`, `eval`, `report`,
  `guide`) run with no server and no database.
- The **web server** (`etude server run`, `etude-sdk[server]`) uses Postgres to
  serve run state, curves, console tails, DuckDB reports, `/machines`, evidence
  ingest, `ControlGrant` control-plane routes, and `MachineGrant` heartbeats
  and source-archive downloads. It holds zero cloud provider keys and zero
  `R2_API_TOKEN`, places nothing, settles nothing, and makes zero outbound cloud
  provider calls. For storage-backed targets it reads object-only bucket keys
  from an explicit environment allowlist (never `~/.aws`, AWS CLI or IMDS) to
  check and presign direct `PUT` source uploads (`POST /api/source-uploads` and
  digest-referenced `POST /api/launch`, always outside Postgres transactions)
  and to stream bucket-staged sources to storage-less joined hosts in hybrid
  `pool` + `rent` launches. Shared deployments put the UI behind an
  authentication proxy or on a private network.
- The **provisioner** (`etude server provisioner`, `etude-sdk[server]`,
  including Google Colab) runs headless with no HTTP listener. It is the sole
  composition point for the one `etude.launch.scheduler.loop.Scheduler` backed
  by `PostgresLauncherStore` for both owned pools and cloud on-demands (pools
  first, so a free joined machine is used before anything is rented). It reads
  cloud and bucket credentials fresh on each client build from secret files,
  environment variables or `etude.aws` (never from Postgres), composes both
  `OwnedMachine` pools and all six cloud provider drivers (`runpod`, `vast`,
  `lambda`, `lium`, `ec2`, `colab`) through `Executor(machines, journal)` with
  `PostgresJournal` (plus optional `BucketStorage` for the S3/R2 data plane),
  reuses direct-uploaded source receipts in `source_uploads` (uploading
  Postgres-staged inline archives only when not already in the target bucket),
  mints single-use session-scoped join tokens for cloud
  rentals (refusing to rent if `ETUDE_SERVER_URL` is unset), pairs each rental
  with its TLS 1.3 floor and independent stdlib deadline guardian, refreshes
  cached on-demand offers, settles exits, retries, cancellations, terminations
  and hourly `billing_hours`, revokes ephemeral rental keys on session end or
  refusal, and unwraps each run owner's newest active `admin` or `member`
  issuer key via `ETUDE_SERVER_ENCRYPTION_KEY` to sign worker `AttemptGrant`s.
  Dispatch fails if the run owner has no active `admin` or `member` key. A
  replacement key for the same owner can sign queued work.
- The **joined host** (`etude machine join`, base `etude-sdk`) runs on both
  owned machines (persisting `$ETUDE_HOME/machine.json` mode `0600`) and rented
  cloud GPUs (started by `bootstrap.py` with `--ephemeral`, keeping its
  machine-scoped key in memory only). Its rental session root is
  `$ETUDE_HOME/sessions` when set and `/run/etude/sessions` otherwise.
  It polls outbound over HTTPS (`PUT /api/machines/{name}`),
  reports each open session's `SessionReport` (including the SHA256 digest of
  the last applied outbox), and receives only changed `Outbox` bodies plus a
  list of unchanged open session IDs. For storage-less owned pools it fetches
  archives via `GET /api/machines/{name}/sources/{sha256}` and places
  `packet.json`, `work/<attempt>.json`, `stop/<attempt>` and `finish` directly;
  for storage-backed owned pools and cloud rentals it atomically writes
  `SESSION/.storage/outbox.json` and spawns an out-of-process `Courier` for
  S3/R2 data-plane transfers. It strips `ETUDE_SERVER_*`, `ETUDE_JOIN_TOKEN`,
  `ETUDE_GUARDIAN`, `ETUDE_PACKAGE_URL` and `ETUDE_BOOTSTRAP_LOG_URL` before
  spawning isolated `etude worker` child processes, and reports
  `etude.launch.schemas.read_progress` (requiring `delivered` markers on
  storage-backed sessions) plus liveness on each heartbeat. In `--ephemeral`
  mode it exits `0` once its session leaves the server's reply and its courier
  finishes, allowing `bootstrap.py` to publish final `bootstrap.log` and delete
  the machine.
- The **worker** (`etude worker DIRECTORY`, base `etude-sdk`) runs training or
  evaluation in isolation and publishes live attempt observations, console and
  files using its per-attempt `AttemptGrant`.

An issuer signs `AttemptGrant`, `ExperimentGrant`, `MachineGrant` and
`ControlGrant` with its 384-bit HMAC-SHA384 key in `ETUDE_SERVER_KEY` (or, for
joined hosts, the machine-scoped key saved in `$ETUDE_HOME/machine.json`). The
provisioner (unwrapping the run owner's newest active `admin` or `member` key
via `ETUDE_SERVER_ENCRYPTION_KEY`) signs `AttemptGrant`s for launched workers;
local CLI runs sign in the parent process. All grants name one origin, issue
time and expiration. An attempt grant names a run UID and attempt (workers
receive an `AttemptGrant`, not a minted per-attempt issuer key). An experiment
grant names the experiment and the SHA256 of the exact declaration bytes and
lasts 60 seconds. A control grant names the HTTP method (`GET`, `POST`, `PUT`,
`DELETE`), canonical path including any `?query` string, and SHA256 of the exact
request body bytes, lasting at most 60 seconds.

Each `issuer_keys` row carries a `role` (`admin`, `member`, or `machine`;
default `member`) and a nullable `machine_name` enforced by
`issuer_keys_machine_scope` (`machine` rows must carry a non-empty
`machine_name`; `admin` and `member` rows must leave it `NULL`), with partial
index `active_user_keys_by_owner` on
`(owner, created_at DESC, key_id) WHERE role IN ('admin', 'member') AND revoked_at IS NULL`.

| Role | Evidence routes | Control-plane `/api/*` | Machine routes (`/api/machines/{name}`) |
| --- | --- | --- | --- |
| `admin` | Allowed | All reads and asks, including config, limits, machine controls, and cancelling/resuming any run | Allowed on `kind='joined'` (`409 machine_name_in_use` on `kind='rented'`) |
| `member` (default) | Allowed | Reads, `quote`, `launch`, `observation`, and `cancel`/`resume=True` on own runs (`403 run_owner_mismatch` on another owner's run; `403 server_key_role_refused` on admin mutations) | Refused (`403 server_key_role_refused`) |
| `machine` | Refused (`403 server_key_role_refused`) | Refused (`403 server_key_role_refused`) | Allowed for pinned `machine_name` only (`403 server_machine_scope_refused` on another machine; `401 server_rental_expired` past rental deadline) |

- **Roles limit a key, not a person:** browser **Cancel**, **Terminate**,
  **Off** and **On** act for anyone who passes the proxy, whatever key they
  hold.
- **Upgrading revokes prior keys:** `etude server upgrade` to
  `admin_member_roles_and_cleanup` revokes every key created before it. Create
  an admin key first (`etude server key create --owner OWNER --role admin`);
  reissue a key for each owner with queued work before restarting the provisioner.
  Rejoin owned machines with fresh join tokens.
  Queued work whose owner has no active key fails at dispatch (`DispatchRefused`,
  an `attempt dispatch refused` diagnostic); `--resume` relaunches it.
- **Changing roles with in-flight runs:** a worker's `AttemptGrant` is signed
  with its run owner's key. To change someone's role or rotate a key, create
  the new key and revoke the old one after their in-flight runs finish, or
  those attempts stop delivering evidence.

After validating the grant or evidence, `ServerStore._authorize` checks
revocation (`401 server_key_revoked`) inside the request's Postgres transaction
before checking role, machine scope (`403 server_key_role_refused`,
`403 server_machine_scope_refused`) and rental deadline
(`401 server_rental_expired`).

`etude.server.keys` parses `ETUDE_SERVER_ENCRYPTION_KEY` into an
`EncryptionKeyring` from a comma-separated list of 256-bit AES-GCM keys.
Malformed lists fail before Etude opens Postgres. If the setting is empty or
unset, Etude checks the issuer table. Existing rows prompt for the server's
saved key. An empty table prompts for `etude server encryption-key generate`.
New keys wrap under the first key, and unwrapping tries each key in order.
AES-GCM authenticates the JSON array `[kid, owner, role, machine_name]`
uniformly for every role. Changing `owner`, `role` or `machine_name` in
Postgres makes unwrapping fail.

Before listening, the server unwraps and caches every active issuer. It
refreshes the cache for an unknown key ID at most once every five seconds.
Each write checks revocation in its transaction and enforces the issuer's
authenticated scope and the run's owner.

For rotation, deploy `NEW_ENC,OLD_ENC` to all replicas and key issuers. Run
`etude server encryption-key rewrap` to lock and re-encrypt active issuer
keys and open session outboxes in one transaction. Drop the old key after
success. If any row fails to
unwrap, the transaction rolls back. Diagnostics redact encryption keys, join
tokens and issuer secrets while preserving the issuer key ID.

Controller grants carry the allocation's attempt number. Postgres assigns
local attempts a number on their first accepted push. The run row lock
fences writes to the highest accepted number. A superseded publisher stops on
`409 superseded_attempt`. Registering a new attempt clears the preceding
attempt's run and member outcomes. Previous sealed results stay available.
The run UID keeps `/runs/UID` stable across attempts and storage roots.

## Push protocol

`etude.push` defines the grants, evidence keys and request bodies shared by the
publisher, `etude machine join` and the server. Each route requires a bearer grant. A server bound
beyond loopback must pin its HTTPS origin with `ETUDE_SERVER_URL`.

Grants require explicit `v` and `iat` claims and reject unknown claims.
Version 1 uses HMAC-SHA384.
Once released, security-sensitive changes to claims require a new protocol version.
Only an `ExperimentGrant` authorizes `POST /api/experiments`. Its digest covers
the capture time `declared_at`, report panels and wanted tournaments,
including rollup definitions. The server checks the body against the signed
experiment name and digest. Workers receive attempt grants only.
Portable `run.json` and `outcome.json` accept additive top-level fields.
The server retains the submitted bytes and validates the fields it understands.

| Route | Body |
| --- | --- |
| `POST /api/attempts` | `AttemptObservation` JSON with the producer sequence, execution state, progress, display context and sanitized console tail. Never writes `launcher_attempts`. |
| `POST /api/experiments` | Issuer-authorized `ExperimentDeclaration` JSON, up to 32 MiB. The signed body names the experiment. |
| `POST /api/files` | Bounded binary run files, including `run.json`, outcomes, sealed metrics, checkpoint descriptors and evaluation Parquet tables and indexes. Headers give the run-relative key, SHA256 and modification time. |
| `POST /api/machines/join` | `MachineJoinRequest` JSON (`name`, `ephemeral: bool = False`) up to 64 KiB, authorized by `Authorization: Bearer etudejoin_…`. Checks scope before burning (`403 join_token_scope_refused` if `ephemeral` disagrees with whether `join_tokens.session` is set). For owned-host join tokens (`session IS NULL`), binds `join_tokens.pool` onto `machines.pool` and rejects rentals (`409 machine_name_in_use`). For rental session tokens (`session IS NOT NULL`), verifies the session is open on `machines.kind='rented'` (`401 join_token_expired` otherwise) without altering `kind`, `ondemand` or `pool`. Returns a fresh `MachineCredential` with `Cache-Control: no-store`. |
| `PUT /api/machines/{name}` | `MachineHeartbeat` JSON up to 64 KiB with labels, hardware, optional utilization telemetry, an optional clean-stop marker, and `sessions` mapping session IDs to `SessionReport` (including `outbox`, the SHA256 digest last applied). Accepts `kind='joined'` machines for `admin` or pinned `machine` keys, and accepts `kind='rented'` machines only when authenticated by a `role='machine'` key pinned to `name` (`admin` keys get `409 machine_name_in_use`; `member` keys get `403 server_key_role_refused`). Stores reports, stamps `sessions.outbox_sent_at` on first outbox delivery, and returns `MachineReply` (up to 4 MiB) with changed `Outbox` bodies in `sessions` and unchanged open session IDs in `unchanged`. |
| `GET /api/machines/{name}/sources/{sha256}` | `MachineGrant` (`admin` or pinned `machine` key; `member` gets `403 server_key_role_refused`) with empty body. Streams `source_archives.body` (or, for hybrid `pool` + `rent` runs whose archive was uploaded directly to a bucket, fetches and SHA256-verifies it from a storage recorded in `source_uploads`) only while `{name}` holds an open attempt referencing `sha256` (`403` otherwise, `404` if absent). |

A one-time join token is `"etudejoin_" + base64url(os.urandom(48))` (384 bits);
Postgres stores only `"sha384:" + sha384(raw).hexdigest()` in `join_tokens` with
`owner`, optional `machine_name`, optional `pool`, optional `session`
(`REFERENCES sessions(id)`, constrained so a session token always names
`machine_name` and leaves `pool` NULL), `expires_at` (from `--hours`, default 1,
or `rental_startup_deadline` for rentals), `used_at` and `created_at`.
`etude server token create --pool NAME` requires `NAME` to exist in `pools`,
and `POST /api/machines/join` never creates a pool: pool binding has one owner,
`join_tokens.pool`. For cloud rentals, the provisioner calls
`create_rental_join_token(db, session_id, expires_at)` inside `Startup.prepare()`.
If a boot acknowledgement was lost, the host may already be installing with
the first token. A retry leaves it valid until a successful join consumes that
session's outstanding tokens. `POST /api/machines/join` checks state, refuses a mismatch
between `MachineJoinRequest.ephemeral` and `join_tokens.session IS NOT NULL`
with `403 join_token_scope_refused`, and atomically sets `used_at` only for an
unused, unexpired token in the same transaction that binds the machine and
issues its key. An owned-host join token (`session IS NULL`) only touches
`kind='joined'` rows (an unpinned token cannot claim an existing name, and no
owned-host token can take over a rental: `409 machine_name_in_use`). A rental
session token (`session IS NOT NULL`) requires the session to be open on its
assigned rental, without a refusal, provider end or final host report
(`401 join_token_expired` otherwise), updating `joined_at`/`seen_at`
without touching `kind`, `ondemand` or `pool`. A pinned token revokes every
prior `role='machine'` key for that name before inserting the fresh scoped key,
wrapped under the first encryption key, commits, and populates the in-memory
key cache immediately. Missing or non-Bearer headers return
`401 missing_join_token`; unknown or malformed tokens return
`401 invalid_join_token`; expired rows return `401 join_token_expired`;
already-used rows return `401 join_token_used`. A token's `machine_name` takes
precedence over the name in `MachineJoinRequest`. `post_machine_join` in
`etude.push` enforces TLS 1.3 minimum (for HTTPS) and refuses HTTP redirects.

`etude.join` stores an owned host's membership as a frozen Pydantic
`Membership(origin, name, key)` at `$ETUDE_HOME/machine.json`, written via a
mode `0600` temp file and atomic replace. `etude machine join` checks
`--ephemeral` first (requiring `ETUDE_SERVER_URL` and `--token` /
`ETUDE_JOIN_TOKEN`, keeping the issued `MachineCredential` in memory only, and
never reading or writing `machine.json` or `ETUDE_SERVER_KEY`), then `--token`
(always exchanging and replacing `machine.json`), then an existing
`machine.json` (taking precedence over `ETUDE_SERVER_KEY` in the shell so a
joined host keeps polling with its narrow machine key), and finally
`ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` from the environment.

Rental enrollment retries transport failures and HTTP 5xx with a 1- to
30-second backoff. Requests and delays share the earlier of the startup and
rental deadlines. Other HTTP refusals, including `401 join_token_used`, end
enrollment immediately. A lost reply can spend the token without delivering
the key, so a retry may receive `join_token_used`. Owned enrollment makes one
request and omits the default `ephemeral: false` field for older servers.

Each heartbeat uses a fresh `MachineGrant` for the machine name, valid for up
to 60 seconds. The grant must match the decoded route name (and, for a `machine`
key, its pinned `machine_name`). The accepting transaction checks key
revocation and scope, allows `kind='rented'` only for a pinned `role='machine'`
key (`admin` keys still get `409 machine_name_in_use`; `member` keys get
`403 server_key_role_refused`), replaces the named
machine's labels, hardware and heartbeat time (never altering `kind`,
`ondemand` or `pool`), and stores each `SessionReport` on its `sessions` row
(`sessions.report`, `sessions.reported_at`) without touching
`launcher_attempts`. Web compares each report's `outbox` digest against
`sessions.outbox_sha256`. Postgres computes this version from the sealed bytes
whenever they are written, including by older provisioners. Web unwraps the
body with `EncryptionKeyring` (AAD `[session, machine]`) only when the digest
differs, and returns it with `MachineReply.digest`. Matching sessions are listed
in `MachineReply.unchanged`. Web stamps `sessions.outbox_sent_at` on the first
reply carrying the body. A host echoes the digest in `SessionReport.outbox`
after applying the change, so a lost reply is retried and older hosts that do
not acknowledge a digest keep receiving whole outboxes. A live heartbeat after a
clean stop starts a new join on an owned host. If an owned machine row was
deleted, the next heartbeat recreates it.
An ephemeral host retries an unknown key like an outage, since another Web
replica may not have refreshed its issuer cache since enrollment. Only
`401 server_key_revoked` ends the heartbeat loop on an authentication refusal.

For a rental, a report with `observation.alive=false` and `ended_at` closes
dispatch. Web stores that final report and clears the outbox in the same
transaction. If the reply is lost, the next heartbeat still sees no work. The
host can exit and its bootstrap can finish without waiting for provider
deletion. Only the provisioner confirms provider absence and revokes the key.

The host fits pending `usage.jsonl` entries into the space left by each
heartbeat under 64 KiB. Web commits the batch directly to `transfers` in the
heartbeat transaction and returns `usage_accepted` for that session. The host
advances its in-memory cursor only on acknowledgement. Lost replies and restarts
can replay entries, which deduplicate by transfer ID. Upgrade Web before the
join clients so it can acknowledge their batches. The provisioner does not
have to see each heartbeat to retain usage. Counts are still lower bounds when
a machine disappears with transfers it hasn't reported.

Each attempt has one publisher. Local commands and storage-less joined workers
publish directly from the run folder. On storage-backed owned pools and cloud
rentals, `Courier` publishes blocks from the run folder and sends outcomes
after successful bucket delivery. The courier clears inherited root and group
member outcomes after restore, before handing over the attempt. Storage-less
joined workers clear them before starting. The last push prioritizes the
terminal observation and root outcome ahead of buffered files, and retries
within five seconds of the remaining delivery allowance.

The submitting CLI captures the experiment's Python declarations. Local commands
post once from the parent before starting work, and again before an
evaluation pass plays matches: the wanted tournaments name the checkpoints
`eval_jobs(state)` saw at capture. `etude launch` includes the declaration
with `POST /api/launch`. To post the declaration alone and wait for
acknowledgement, use `etude push experiment FILE`. The server records the
issuer key's owner. Experiment names are shared across issuers. A declaration
replaces the previous one only when its capture time is later. The server
rejects capture times more than 300 seconds ahead of its clock, using the same
allowance as grant issuance.

The provisioner can settle an attempt before the worker has published any
tracking data. Late terminal observations can still add console output without
changing the settled outcome. Ownership and attempt fencing apply to run
evidence.
For every new session (`pushed_console = True`), log reads use the
allocated attempt's published console in `attempts` and its database receipt
time, plus `bootstrap.log` collected from the bucket for cloud rentals
(historical `pushed_console = False` sessions remain readable). The
console's raw byte position fences publication. Its retained text has a
separate character offset for `--follow`, and only the producer closes it.

## Control-plane API

All control-plane HTTP routes live on `etude server run` and require a bearer
`ControlGrant` signed by an active `admin` or `member` issuer key. `ControlGrant`
uses `v=1`, HMAC-SHA384, a 60-second maximum lifetime, origin pinning, and binds
`method` (`GET`, `POST`, `PUT`, `DELETE`), canonical `path` (including any
`?query` string) and the SHA256 digest of the exact request body bytes.
The signed JSON contains those claims and no Python type name.
`etude.push` provides `ControlGrant`, `ServerSigner.control_grant()` and
`control_request()` (enforcing TLS 1.3 for HTTPS and refusing redirects).
Missing or malformed headers return `401 missing_server_grant` or
`401 invalid_server_grant`; revoked keys return `401 server_key_revoked`;
disallowed roles (`machine` keys on control routes, or `member` keys on
`admin`-only routes) return `403 server_key_role_refused`; a `member` cancelling
or resuming another owner's run returns `403 run_owner_mismatch`; method, path,
digest, origin or expiry mismatches return `403 server_grant_refused`.

Control-plane requests query Postgres and return JSON. Error responses carry a
`code`. Validation refusals return `422 invalid_request` with a sanitized
`message` when the server can name the problem without exposing database
details (appending an upgrade hint when the client is older than the server),
and clients below the server's minimum version floor receive
`426 client_upgrade_required`; see
[Wire compatibility and release cadence](#wire-compatibility-and-release-cadence).
Quote and launch requests accept `pool`, `rent`, or both (resolving
`default_target` when omitted), enforcing `max_hours` for pools and `max_usd`
plus any spending ceiling for rentals. The request limits are 64 MiB for
`/api/launch`, 1 MiB for `/api/quote` and 64 KiB for `/api/source-uploads`,
configuration and machine writes. Cancel, off/on and terminate take an empty
body. Oversized requests return `413 payload_too_large`. For launch and quote,
the client reports the archive or request size and limit in MiB before
uploading.

Every run in an admission names the same experiment as the request. A launch
with repository-backed jobs supplies one archive and one frozen repository and
revision for those jobs. Jobs that run in an empty directory need no archive.
For storage-backed targets, the client calls `POST /api/source-uploads` with the
archive's SHA256 digest, byte length (1 byte to 64 MiB) and target. On a cache
hit (`present: true`), zero bytes are uploaded; on a miss, Web returns a
short-lived (15-minute) presigned `PUT` URL and required signed headers
(`Content-Length`, `If-None-Match: *`, and `x-amz-checksum-sha256`) per target
storage so the client uploads raw binary `.tar.gz` bytes directly to S3 or R2
(treating HTTP `412 Precondition Failed` on `If-None-Match: *` as already
staged). The client then sends a tiny digest-only `POST /api/launch` with
`source_archive_sha256` and `source_archive_size_bytes` (omitting
`source_archive`), which Web verifies against `source_uploads` or an out-of-transaction
bucket `HEAD` before recording `source_uploads` and admitting the runs without
writing `source_archives`. For storage-less pools (`uploads: []`) and older
`v0.7.0` servers (where `POST /api/source-uploads` is absent), the client sends
inline base64 `source_archive` in `POST /api/launch` (omitting the new digest
and size fields) and Web stages those bytes in Postgres (`source_archives`) for
`GET /api/machines/{name}/sources/{sha256}`. When a storage-less pool is paired
with a rental, the client stages in the rental's bucket. Web fetches and verifies
those bytes for a joined machine only while it has an open attempt for that digest.
If the bucket request fails, Web returns `503 source_storage_unavailable` and
logs the sanitized bucket error to stderr. An expired request returns
`408 server_request_timeout`.

<!-- implementation-reference -->
```python
from decimal import Decimal

from etude.cache import Content
from etude.launch.source import resolve, source_archive
from etude.push import ServerSigner, control_request
from etude.s3 import AlreadyThere, put
from etude.spec import Job, RunRequest

signer = ServerSigner.configured()
assert signer is not None

control_request(
    signer,
    "PUT",
    "/api/storages/primary",
    body={"provider": "s3", "bucket": "my-bucket", "prefix": "etude", "region": "us-east-1"},
)
control_request(
    signer,
    "PUT",
    "/api/providers/runpod",
    body={"kind": "runpod", "storage": "primary"},
)
control_request(
    signer,
    "PUT",
    "/api/ondemands/gpu-l4",
    body={
        "template": {"provider": "runpod", "gpu": "NVIDIA L4"},
        "max_machines": 2,
        "max_usd_per_hour": "1.00",
    },
)
control_request(signer, "PUT", "/api/limits/exp-demo", body={"max_usd": "5.00"})

repo = "."
commit = resolve(repo, "HEAD")
job = Job(
    command="uv run train.py",
    max_hours=1,
    max_usd=Decimal(3),
    experiment="exp-demo",
    repo=repo,
    revision=commit,
)
runs = [RunRequest(job=job, id="exp-demo/base@0", seed=0).model_dump(mode="json")]
quote = control_request(
    signer,
    "POST",
    "/api/quote",
    body={"experiment": "exp-demo", "rent": "gpu-l4", "runs": runs},
)
# {"experiment": "exp-demo", "ask_usd": "3.00", "offer_observed_at": "...", ...}

archive = source_archive(repo, commit)
content = Content.of(archive)
plan = control_request(
    signer,
    "POST",
    "/api/source-uploads",
    body={"sha256": content.sha256, "size_bytes": content.size_bytes, "rent": "gpu-l4"},
)
# {"sha256": "...", "size_bytes": 18432,
#  "uploads": [{"storage": "primary", "key": "etude/sources/....tar", "present": False,
#               "upload_url": "https://...", "headers": {...}, "expires_at": "..."}]}
for target in plan["uploads"]:
    if not target["present"]:
        try:
            put(target["upload_url"], archive, headers=target["headers"])
        except AlreadyThere:
            pass

admitted = control_request(
    signer,
    "POST",
    "/api/launch",
    body={
        "experiment": "exp-demo",
        "rent": "gpu-l4",
        "runs": runs,
        "source_archive_sha256": content.sha256,
        "source_archive_size_bytes": content.size_bytes,
    },
)
# {"runs": [{"uid": "...", "address": "exp-demo/base@0", "state": "queued"}], ...}
```

| Route | Auth & Kind | Purpose & key error states |
| --- | --- | --- |
| `PUT /api/storages/{name}` | `ControlGrant` (`admin`, ask) | Register or update S3/R2 storage metadata (bucket, prefix, region). Once a session uses a storage, its location cannot change (`409 storage_in_use`). Register a new name and change the pool or on-demand to use it. Updating an unused storage clears its upload receipts. |
| `PUT /api/providers/{name}` | `ControlGrant` (`admin`, ask) | Register or update a cloud provider account (`kind`, `storage`, optional `registry` or `usd_per_unit`). Missing storage returns `404 storage_not_found`. On-demands that use the account prevent a change of kind (`409 provider_in_use`). |
| `PUT /api/pools/{name}` | `ControlGrant` (`admin`, ask) | Create or update an owned `Pool` (optional `capacity` with `vram_gb`/`ram_gb`/`vcpus`, `off`, optional `storage`, timing allowances). Missing storage returns `404 storage_not_found`; an on-demand name clash returns `409`. |
| `PUT /api/ondemands/{name}` | `ControlGrant` (`admin`, ask) | Register or update a cloud on-demand (`template`, `max_machines`, `max_usd_per_hour`, optional `capacity`, timing allowances, optional `storage`). The template names a registered provider. Changed settings clear the cached offer and wait. Active rentals prevent moving the on-demand to another provider or storage (`409 ondemand_in_use`). |
| `PUT /api/default` | `ControlGrant` (`admin`, ask) | Set `default_pool` and/or `default_rent` (`Target`). |
| `PUT /api/limits/{experiment}` | `ControlGrant` (`admin`, ask) | Store or update the shared spending ceiling (`max_usd`) for `experiment`. |
| `DELETE /api/limits/{experiment}` | `ControlGrant` (`admin`, ask) | Remove the spending ceiling (`404 limit_not_found`). |
| `POST /api/quote` | `ControlGrant` (`admin`/`member`, read) | Dry-run placement on `pool`, `rent`, or both using cached offers (`offer_observed_at`) and current pool availability. A missing offer returns `409 ondemand_offer_unavailable`; insufficient capacity or funding returns `409 quote_unavailable`. |
| `POST /api/source-uploads` | `ControlGrant` (`admin`/`member`, ask) | Plan direct-to-bucket staging for a compressed source archive (`sha256`, `size_bytes` up to 64 MiB, and `pool`/`rent` or `storage`). Returns `SourceUploadPlan` with `uploads: []` for storage-less pools. Each storage entry has `present: true` on a `source_uploads` / bucket `HEAD` cache hit, or a 15-minute presigned `PUT` `upload_url` and signed `headers` on a miss. Returns `422 invalid_request` for an unknown target, `422 source_archive_size_mismatch` or `422 source_archive_digest_mismatch` on a conflict, and `503 source_storage_unavailable` when Web lacks object-only bucket keys for a storage-backed target. |
| `POST /api/launch` | `ControlGrant` (`admin`/`member`, ask) | Queue structured runs on `pool`, `rent`, or both (with optional `declaration`, per-run `resume=True`, and either `source_archive_sha256` + `source_archive_size_bytes` for bucket-staged archives or inline base64 `source_archive` staged in `source_archives`). Digest-referenced launches verify staging via `source_uploads` or an out-of-transaction bucket `HEAD`, returning `422 source_archive_not_staged`, `422 source_archive_size_mismatch`, `422 source_archive_digest_mismatch` or `503 source_storage_unavailable` on failure. Requests over 64 MiB return `413 payload_too_large`. Admission checks any ceiling under a per-experiment lock and returns `409 experiment_limit_exceeded` if exceeded. A `member` passing `resume=True` for another owner's run returns `403 run_owner_mismatch`. |
| `POST /api/observation` | `ControlGrant` (`admin`/`member`, read) | Return run standings for an experiment, with retained console updates after the supplied stream positions. |
| `POST /api/ondemands/{name}/rent` | `ControlGrant` (`admin`, ask) | Store a `rental_requests` row (`hours`, optional `max_usd`) and return its `RentalRequest`; `404 ondemand_not_found`. The provisioner takes each request once and settles it with the kept machine or a refusal; `GET /api/status` lists waiting requests and those refused in the last day. A request taken by a provisioner that then stopped is refused, never retried. |
| `GET /api/status` | `ControlGrant` (`admin`/`member`, read) | Return `default_target`, `pools` (with member machines & `off`), `machines` (joined + active rentals), `storages`, `providers`, `ondemands` (with cached `offer`, `offer_observed_at` and nullable `wait`), `spending`, `runs`, `rentals`, `observed_at`, the last completed pass, and up to 20 sanitized diagnostics ordered by `last_seen_at`. |
| `GET /api/runs` | `ControlGrant` (`admin`/`member`, read) | Filtered `RunStandings` (`experiment`, `job`, `done`, or repeated `run`) returning `Standing` (`RunRecord` + `Status`). `finishing=1` includes pending machine shutdowns for the named runs or for all work when no runs are named. |
| `GET /api/logs` | `ControlGrant` (`admin`/`member`, read) | One `LogSnapshot` for a `run`, a `machine`, or the runs filtered by `experiment` and/or `job`. Uses retained journal streams, joined-job consoles and diagnostics. |
| `GET /api/outputs` | `ControlGrant` (`admin`/`member`, read) | `RunFiles` for one `run`: its latest attempt, session, machine and the `Storage` it delivered to (`null` in a storage-less pool). Web returns only the location; `etude fetch` reads the attempt's outputs or `out` members directly from that bucket with the laptop's own storage credentials and checks each digest. `404 run_not_found`, `409 run_not_started`. |
| `GET /api/usage` | `ControlGrant` (`admin`/`member`, read) | Filtered `Usage` (`run`, `machine`) from retained Postgres `transfers`. See [Postgres retention](#postgres-retention). |
| `GET /api/limits` | `ControlGrant` (`admin`/`member`, read) | Stored spending ceilings and committed totals (optionally filtered by `experiment`). |
| `GET /api/machines` | `ControlGrant` (`admin`/`member`, read) | Full machine status list (`all=0\|1`) covering joined hosts and active/ended rentals. |
| `POST /api/runs/{uid}/cancel` | `ControlGrant` (`admin`/`member`, ask) | Record `launcher_runs.cancel_requested_at` for a managed run with zero provider calls (`404 run_not_found`, `409 run_not_managed`, `403 run_owner_mismatch` when a `member` targets another owner's run, `200` idempotently when already done). |
| `POST /api/machines/{name}/off` & `/on` | `ControlGrant` (`admin`, ask) | Set or clear `machines.off` on a joined machine (`404 machine_not_found`, `409 machine_not_joined`). |
| `POST /api/machines/{name}/terminate` | `ControlGrant` (`admin`, ask) | Request termination of the active rental and cancellation of its unfinished managed runs in one transaction. The response's `cancel_requested_runs` lists the run UIDs newly marked for cancellation. Unknown and non-rented machines return `404 machine_not_found` and `409 machine_not_rented`. |

A hosted quote previews placement now. A hosted launch queues admitted runs
even when placement must wait. Both return `409 capacity_exceeded` for a
request exceeding every target's explicit capacity. Control-plane request reads
reject unknown fields with `422 invalid_request`.

An unfinished rental run commits the greater of its hourly ledger spend and
its dollar cap. A finished run commits its retained spend. `reserved_usd`
is the portion of the commitment still in flight.

Browser controls mirror the cancellation, off/on and termination asks on HTML
pages and use the same-origin guard (`Origin`/`Referer` plus
`Sec-Fetch-Site: same-origin` or `none`, returning `403 server_origin_refused`
on mismatch). After recording the ask, Web redirects to the run or to Machines
with `303 See Other`. The provisioner settles cancellations and terminations on
later passes.

| UI Route | Page | Effect |
| --- | --- | --- |
| `POST /runs/{uid}/cancel` | `/experiments/NAME`, `/runs/UID` | Request cancellation of a managed run (`launcher_runs.cancel_requested_at`). |
| `POST /machines/{name}/off`, `/on` | `/machines` | Set or clear `machines.off` on a joined machine. |
| `POST /machines/{name}/terminate` | `/machines` | Request termination of an active cloud rental and cancel its unfinished managed runs. The button shows how many runs it will stop. |

Web records `sessions.terminate_requested_at` and
`launcher_runs.cancel_requested_at` together. The provisioner retires the
rental and settles its open allocations. It preserves final success and failure
receipts and settles the remaining allocations as cancelled. The cancellation
request prevents retries. The session's end time comes from dated provider
confirmation.
The CLI `etude terminate MACHINE` records the same request.

## Wire compatibility and release cadence

```text
# When the server's minimum client floor is above this client:
$ uv run etude status
etude: client_upgrade_required: Etude Server requires etude-sdk>=0.8.0; this client sent 0.7.0
$ uv sync --upgrade-package etude-sdk

# When an older client sends a field the server no longer accepts (floor unset):
$ uv run etude pool add lab ...
etude: invalid_request: ...; this client (etude-sdk 0.7.0) is older than the server (0.8.0); upgrade etude-sdk
```

CLI clients and joined machines send their installed SDK version in
`X-Etude-Client-Version` on every Etude Server request. Keep reply shapes
compatible with pre-0.7 clients for as long as you support them.

| Read site | Compatibility rule |
| --- | --- |
| Control, public report catalog, join and heartbeat replies | Decode with `extra="ignore"` at the client so added fields are safe, including in nested records. |
| Control request bodies | Decode with `extra="forbid"`. On `422 invalid_request`, append upgrade advice when the caller is known to be older than the server. |
| Heartbeats and attempt observations | Accept extra fields so a newer worker can reach a server one deploy behind. |
| Grants and join requests | Keep strict validation. |

A missing version header identifies a client from before 0.7, so a server on
0.7.0 or later can give it upgrade advice. A malformed or repeated header
supplies no version to compare or echo.

**Raising the floor.** The hosted server deploys from green `main` commits.
Publish an SDK release when clients need new behavior. Before deploying a
breaking change, publish the compatible SDK and set `MIN_CLIENT_VERSION` in
`src/etude/server/http.py`. The default is `None`. Rentals install the SDK
bundled with the server, so its version must meet the floor.

The floor compares three-part release numbers, ignoring version suffixes.
Missing, malformed and repeated headers fall below any configured floor.
The server checks credentials before refusing the request and sends the
refusal before reading its body or consuming a join token. Browser pages,
static assets, `/healthz` and the public API remain accessible.

| Route | HTTP 426 response and caller behavior |
| --- | --- |
| Control | JSON with `code` and `message`. The CLI prints the required SDK version. |
| Join, heartbeat and source download | Plain text `client_upgrade_required`. The joined host stops with an upgrade instruction. Headerless 0.6.0 hosts retry heartbeat refusals, so upgrade and rejoin them when raising the floor. |
| Evidence | Plain text `client_upgrade_required`. The publisher logs the refusal once and the job can finish. |

**Pool and on-demand updates.** `turn_pool`, `set_startup`,
`set_ondemand_max` and `set_ondemand_image` read an entire record, edit one
field and send it back. Older clients drop fields they do not recognize on
that write. Adding a `Pool` or `OnDemand` field requires a floor bump until
these updates change individual fields on the server.

## Provisioner and secrets

`etude server provisioner` runs headless with no HTTP listener and accepts
`--database-url`, `--poll-seconds` (five seconds between passes by default),
`--transfer-retention-hours` and `--once` (one pass, then exit). Each pass
updates the heartbeat in `launcher_settings` (`provisioner_last_pass_at`) so
`/experiments/NAME`, `/machines` and `GET /api/status` warn `"work is waiting
and no pass has completed in 30 seconds"` when queued or active work is waiting
on a stopped provisioner.

Cloud provider and bucket credentials never enter Postgres. `etude.server.secrets`
(imported only by the provisioner) reads each secret name **fresh** from disk or
the environment every time a provider or bucket client is constructed:

1. An explicit `<NAME>_FILE` environment variable pointing to a file whose
   stripped contents hold the secret.
2. A file at `$ETUDE_SECRETS_DIR/<NAME>` (or lowercase `<name>`), read fresh
   from disk so file edits and Kubernetes secret-volume symlink swaps take
   effect automatically on the next pass without restarting or sending a signal.
3. The `<NAME>` environment variable.
4. For AWS S3 and EC2 when static keys are absent from secret files and the
   environment: `etude.aws.Credentials` (profile static keys,
   `credential_process`, EC2 IMDSv2 and AWS CLI v2 for SSO, IAM roles and web
   identity).

Missing secrets record a sanitized diagnostic without stopping other
providers. Work can proceed on the next pass after the secret file appears.
A queued run page shows its on-demand's wait reason from the last completed pass.
The pass clears the reason when there is no longer a wait.

The provisioner wires `PostgresLauncherStore` (the Postgres implementation of
`LauncherStore`), `PostgresJournal`, `BucketStorage`, `etude.server.secrets` and
`etude.server.keys` into the one `etude.launch.scheduler.loop.Scheduler`,
placing owned pools before cloud rentals and driving both `OwnedMachine` and all
six cloud drivers (`runpod`, `vast`, `lambda`, `lium`, `ec2`, `colab`) through
`etude.launch.executor.Executor(machines, journal)` with the TLS 1.3 floor and
stdlib deadline guardians. It uses supply placement `locks` and versioned
`UPDATE ... WHERE id = %s AND version = %s` writes on `launcher_runs`,
`sessions` and `launcher_attempts`:

- **Unified `PostgresJournal` + optional `BucketStorage`**: every machine
  (storage-less owned pool, storage-backed owned pool, and all six cloud
  providers) dispatches through `PostgresJournal`. `prepare`/`add`/`stop`/`finish`
  stage `StorageDelivery` (when bucket-backed) and seal the session's `Outbox`
  under `ETUDE_SERVER_ENCRYPTION_KEY` (AAD `[session, machine]`) into
  `sessions.outbox` alongside `sessions.outbox_sha256`. A dispatch that would
  make the heartbeat reply exceed 4 MiB (`MAX_MACHINE_REPLY_BYTES`), including
  enough room to stop every placed attempt, is refused before calling a provider.
  `observe` reads `sessions.report`:
  - **Owned machines (`owned=True`)**: treat a heartbeat older than 120 seconds
    as `alive=False`; `_free_owned` skips machines that are `off`, stale, or
    lack required hardware (`runtime.cuda` requires `accelerator == 'cuda'`).
  - **Rented machines (`owned=False`)**: do **not** expire on 120-second
    heartbeat staleness (slow-booting pods and transient Web outages must not
    kill live GPUs). Liveness combines `report.observation.alive`, provider
    `machines.alive()` (preserving Vast's 900-second outage grace),
    `startup_deadline` and `rental.deadline`. While `report IS NULL`,
    `start_unknown` is `sessions.outbox_sent_at IS NOT NULL`, distinguishing
    `machine_lost_before_start` (died before first pull) from
    `create_unconfirmed` (pulled outbox and vanished). When a rented session is
    dead and an attempt has no final `Progress` in `sessions.report`,
    `observe()` reads `<run>/attempts/<attempt>.json` once via
    `BucketStorage.record(run, attempt)` and adopts an `exited` + `delivered`
    record as final progress.
  - Only `Scheduler._record` settles `launcher_attempts` outcomes.
- **Rental join admission & revocation**: The provisioner requires a non-loopback
  HTTPS `ETUDE_SERVER_URL` before requesting a new cloud offer or acquisition.
  `Startup.prepare()` mints a
  single-use session join token expiring at `rental_startup_deadline`, and
  passes `ETUDE_SERVER_URL`, `ETUDE_JOIN_TOKEN`, `ETUDE_GUARDIAN`,
  `ETUDE_PACKAGE_URL` and `ETUDE_BOOTSTRAP_LOG_URL` into `Boot.env`. Web sets
  `sessions.admitted_at` in the same transaction that burns the tokens and
  creates the pinned key. Later boot retries recover the allocation without
  issuing another token. Web rejects machine requests at `rentals.deadline`
  without recording provider deletion. A final heartbeat closes dispatch,
  and `confirm_ended` or `record_refusal` revokes the key and burns any unused
  tokens in the same transaction.
- **Source archive staging**: for storage-backed targets, clients obtain
  presigned `PUT` URLs from `POST /api/source-uploads`, upload compressed source
  bytes directly to S3 or R2 on cache misses, and submit digest-referenced
  launches (`source_archive_sha256`, `source_archive_size_bytes`) that record
  `source_uploads` without writing `source_archives`; the provisioner skips
  staging when a receipt is already present. Inline `source_archive` bytes
  (from storage-less pools or older clients) stay in Postgres (`source_archives`)
  while unfinished runs reference them, and the provisioner uploads them to the
  target bucket when needed. For storage-less joined pools, the host downloads
  the archive from Web via `GET /api/machines/{name}/sources/{sha256}` (reading
  `source_archives`, or fetching and verifying from a recorded bucket in hybrid
  `pool` + `rent` launches) and caches it by SHA256.
- **Claim before create**: uncertain create errors leave the session claimed
  and recover via `find(session.id)` on the next pass rather than creating a
  duplicate machine.
- **Dated deletion**: `sessions.ended_at` is set only after dated provider
  confirmation; failures retry on the next pass while the stdlib deadline
  guardian remains the independent backstop.
- **Per-owner `AttemptGrant` signing**: unwraps the run owner's newest active
  `admin` or `member` issuer key using `ETUDE_SERVER_ENCRYPTION_KEY` to sign
  worker `AttemptGrant`s for `ETUDE_SERVER_URL`. If the run owner has no active
  `admin` or `member` key, the provisioner records a dispatch failure before
  starting a rental.
- **Offer refresh, control asks and billing**: refreshes `ondemands.offer` and
  `ondemands.offer_observed_at` for missing offers or offers at least 60 seconds
  old, acts on `cancel_requested_at` and `terminate_requested_at`, and settles
  exits and retries. An attempt's exit, run state and billing ledger commit
  together in Postgres, even when Web is down. The exit does not advance the
  worker's producer sequence or console cursor. The provisioner attributes
  rental costs to individual runs in UTC hours, including startup and
  delivery time. Provider bills replace the covered portion of each estimate
  as they arrive.

### Postgres retention

Each pass, including `--once`, can delete up to 64 staged archives and 1,000
transfer observations. Each table is swept again on the next pass after a full
batch or after five minutes otherwise. Locked rows are skipped.

- A staged archive in `source_archives` expires once no unfinished run
  references its digest. The run keeps `source_archive_sha256` and
  `source_archive_size_bytes`, so its archive metadata stays readable after
  pruning (and for direct-uploaded runs that never wrote `source_archives`).
  Resume stages fresh bytes or reuses the bucket object via its surviving
  `source_uploads` receipt.
- A transfer expires when its `observed_at` is at least
  `--transfer-retention-hours` old (default 720 hours, or 30 days). An
  unfinished run keeps all its transfers, as does a finished run whose latest
  attempt finished within the window. Shared and unknown-run transfers age
  from observation alone. Set the window to `0` to keep only the unfinished-run
  protection. Billing and rental records remain available.

After `etude server upgrade`, restart Web before the provisioner. Web locks
the archive row while admitting a run so pruning can safely skip it.

## Storage and reads

The bucket or run directory holds the portable scientific record, including
checkpoints, raw Parquet and replay packs. Publishers send Parquet tables
through `/api/files` before sending their `block.json`. The server verifies
each file's SHA256 and the block index's prerequisites before accepting it.
The index makes the block visible to reports. The publisher skips oversized
files with a diagnostic, and replay packs travel only with the portable record.
Hosted reports stage Parquet from Postgres for sandboxed DuckDB reads.

| Postgres table | Contents |
| --- | --- |
| `issuer_keys` | Each wrapped issuer key with its owner, role, optional pinned machine name and revocation |
| `join_tokens` | SHA-384 digests of single-use join tokens with owner, optional machine pin, pool or `session` FK (ephemeral rental), expiry and burn time |
| `runs` | Run identity, active attempt, state, liveness and projection diagnostics |
| `attempts` | Ordered worker observations and scheduler-settled exits |
| `run_files` | Validated run files, sealed training metrics and evaluation files |
| `run_charts` | Projected training series |
| `experiments` | Latest issuer-authorized report and wanted tournaments per experiment, with capture time and owner |
| `reports` | Cached HTML, evaluation card chart and input revisions |
| `machines` | Each joined or rented machine's `kind` (`joined`, `rented`), `off`, optional `pool` or `ondemand`, labels, hardware, optional telemetry, join, heartbeat and end times |
| `storages` | S3 and R2 bucket locations (provider, bucket, prefix, region; never credentials) |
| `providers` | Cloud provider accounts (`kind`, `storage`, optional `registry` or `usd_per_unit`; never credentials) |
| `pools` | Owned-machine pool definitions (nullable `capacity` jsonb, `off`, optional `storage`, timing allowances; legacy `slots` column defaults to `1` during expand-before-contract) |
| `ondemands` | Cloud rental templates, machine/hourly limits, optional `capacity`, cached `offer` and `offer_observed_at`, and latest pass's `wait` |
| `limits` | Shared per-experiment dollar ceilings (`max_usd`) |
| `source_archives`, `source_uploads` | Inline launch archive bytes keyed by SHA256 (storage-less pools and legacy clients), and bucket upload receipts (`size_bytes`, storage, object key) |
| `launcher_runs` | Scheduler submissions linked 1:1 to the owner and identity in `runs(uid)`, with a target supply, optional archive digest and byte length, and cancellation time |
| `sessions` | Internal per-start execution sessions with provider IDs, offer `hardware` persisted at `plan()`, the storage selected at placement, AES-256-GCM wrapped `outbox`, `outbox_sha256`, `outbox_sent_at`, `report`/`reported_at`, claim/start/refusal/end timestamps and `terminate_requested_at` |
| `rentals` | Paid cloud rental windows keyed by `machine`, with the rate, dollar cap, deadline and billed totals |
| `launcher_attempts` | Scheduler `RunAttempt` lifecycle (`resources` jsonb, `cost_weight` numeric `> 0` default `1`), fenced atomically with `SELECT ... FROM machines ... FOR UPDATE` in `_place()` and separate from evidence ingest in `attempts` |
| `billing_hours` | Attributed spend by rental, UTC hour and run UID, indexed by experiment |
| `locks`, `launches`, `launch_runs`, `launcher_settings`, `diagnostics`, `log_streams`, `transfers` | Scheduler placement locks, launch records and admission-failure logs, provisioner pass heartbeat (`provisioner_last_pass_at`) and retained launcher evidence |

`http.py` owns the routes, `control.py` owns `PostgresLauncherStore` (the
Postgres implementation of `LauncherStore` from `etude.launch.store`), frozen
Pydantic wire models and Web-safe transactional control-plane operations,
`store.py` owns ingest and snapshots, `pages.py` renders the live UI, `keys.py`
owns key wrapping, owner-key unwrapping for `AttemptGrant`s and join tokens,
`postgres.py` resolves external URLs and local `pgserver` lifecycle, `schema.py`
applies Alembic revisions from `migrations/`, `journal.py` implements
`PostgresJournal`, `secrets.py` owns on-demand provisioner secret loading and
`provisioner.py` wires `PostgresLauncherStore`, `PostgresJournal`,
`BucketStorage`, `secrets.py`, `keys.py` and
`etude.launch.scheduler.loop.Scheduler`, and `up.py` owns the local
`etude server up` bootstrapper (`$ETUDE_HOME/server/{encryption.key,admin.key,up.lock}`,
child environments and foreground supervision). Layout
tests enforce that the Web modules (`http.py`, `store.py`, `pages.py`,
`machines.py`, `control.py`) never transitively import `secrets.py`,
`provisioner.py`, `up.py`, `etude.launch.provisioner.providers.*` or
`websockets`, and `etude.launch.client` never imports `up.py`.
`server_database(url, *, create=...)` initializes `$ETUDE_HOME/postgres` with
an owner-only socket during `etude server upgrade` (or `etude server up`).
`postgres.lock` covers local cluster initialization only. Schema changes
serialize within the migration transaction. `up.py` holds the database open until
its children exit. Each child runs in its own process group. On shutdown, the
machine gets up to six seconds to send its final heartbeat while Web still
serves. The provisioner then receives SIGINT and Web receives SIGTERM. Expiry
of the shared shutdown allowance or another SIGINT triggers SIGKILL. SIGTERM
and SIGHUP request one stop however often they arrive.
Each command holds a reference-counted
`pgserver.get_server(pgdata, cleanup_mode="stop")` handle. On SIGTERM,
`server run` finishes its HTTP request handoff and closes its connection pool before
releasing the handle. The last command to release its handle stops Postgres.
For a database created before the first server release, create a fresh
database, run `etude server upgrade` and create issuer keys for each owner.
Capture the current experiment declaration with `etude push experiment FILE`.
The server derives progress time on its own clock. A successful
push acknowledges committed evidence. The chart worker coalesces pending
rebuilds by run UID and experiment. A new declaration triggers a check for
changed panel definitions across the experiment's training runs.
The projector reads inputs from a committed snapshot and publishes only if
the run revision is still current. Startup reconciles unfinished projections.
An accepted evaluation block index or newer declaration queues its experiment
on a separate report worker. Pushes arriving during a build can queue one
follow-up for that experiment. Background refreshes wait for any in-flight
page build before checking freshness. A report visit can also rebuild an
outdated report.
Reports load their declaration and run evidence from
the same Postgres snapshot. Pushed eval blocks contribute rows, and only the
issuer-authorized declaration's rollups run as SQL.
Report builds release the Postgres snapshot before fetching Parquet and row
table bodies by digest or opening DuckDB. A failed rebuild retains the last
successful report.

Experiment cards read the report's cached evaluation chart or merge training
run headlines from Postgres, joining launcher placement state so home cards
reflect live managed states (including `cancelled` before starting) in the same
query. The four queries on `/?observe=1` skip blob payloads. The page version
tracks displayed run states and machines as well as chart versions, so a
cancellation refreshes the cards even if no new evidence arrives. An evaluation
chart's version is its build time. A training chart's version fingerprints its
panel and run revisions. The browser fetches `/status` when the page version
changes and keeps plots with matching versions.
The **Update report** notice tracks evaluation revisions across the report's
dependencies independently of the plotted data. Upgrading a database with
cached evaluation cards clears those charts. The next evaluation block or
report visit rebuilds them from retained evidence.

The Machines page joins recent heartbeats, `rentals` and `sessions` to active
runs in `machines.py`, displaying observed `MachineHardware` for booted rentals
when `machines.hardware != '{}'` (falling back to offer hardware pre-boot).
On private servers, `pages.py` renders `Waiting · <placement_wait>` on
`/runs/UID` and the `/experiments/NAME` Status tab (alongside committed spend)
when the selected run is queued and has an active wait reason. Join and the evaluation pool
share the standard-library probes in `etude.hardware`. Join and local
publishers resolve the same machine name in `etude.identity`. Machine pages
read the snapshot clock, open
experiments, joined/rented machines and active runs in four selects; `/runs/UID`
joins `launcher_runs` inside its detail snapshot to stay at three selects. The
machine query reads heartbeats from the last 14 days and leaves older rows in
Postgres.
The active-run query shares the ten-minute liveness window used for open
experiments. An active run makes a host busy regardless of its last heartbeat.

Each connection takes one request slot through response or disconnect. The
server returns `503` when all slots are occupied (`--request-limit`, default
8). `--request-timeout` defaults to 60 seconds for socket idle I/O and caps
each evidence body read and control-plane request, returning `408` on expiry.
Raise it for slow uplinks when sending inline archives (storage-less pools or
older clients) or large evidence files (a 64 MiB inline upload in 60 seconds
needs roughly 9 Mbit/s; direct-to-bucket source uploads bypass Web's request
timeout and scale with archive size). Browser pages
use the deployment's authentication proxy or private network. Responses carry
`nosniff` and `SAMEORIGIN`, with HSTS for HTTPS. Control pages use the
`same-origin` referrer policy so native form submissions carry an origin.
Other responses use `no-referrer`. Report refresh and UI control POSTs
require the configured public origin or the printed listener origin on an
unpinned local server. The server uses `Referer` when `Origin` is absent.
Cancel and Terminate also require `Sec-Fetch-Site: same-origin` or `none`.

Pages refresh themselves from these addresses, which are not for reading
directly:

| Path | Refreshes |
| --- | --- |
| `/?observe=1` | Card status and the version of the charts shown on `/` |
| `/status` | The experiment list with its charts |
| `/experiments/NAME/status` | The run table and URL-selected detail on Status |
| `/experiments/NAME/report?observe=1` | Whether the waiting report can load |
| `/runs/UID?observe=1` | Push/progress ages and the version of the run shown in the tab |
| `/reports/status` | The reports index rows |
| `/machines/status` or `/machines?observe=1` | The Machines table and experiment rail |

## Public read-only mode

Start a dedicated read-only frontend with `etude server run --public` (or
`ETUDE_SERVER_PUBLIC=1`) pointing at the shared Postgres database to serve
public experiments, cached reports, and leaderboards behind a CDN with zero
secrets on the public host (`--public` opens Postgres read-only without
`ETUDE_SERVER_ENCRYPTION_KEY`, issuer keys, provider keys, or background
writer threads, so it can connect with a read-only Postgres role):

- `/machines` and `/machines/status` return `404`, and the navigation rail omits
  Machines. Machine hostnames and outbound telemetry are never rendered in public
  HTML or JSON.
- Raw console, config, and files tabs (`?tab=console`, `?tab=config`, `?tab=files`)
  return `404`, and run overviews omit retained console tails and raw configs.
- Browser requests to rebuild reports, cancel runs, or change machine state
  return `403 server_public_read_only`.
- All write, join, machine source, and operator API routes (`/api/files`,
  `/api/attempts`, `/api/experiments`, `/api/machines/*`, `/api/launch`, etc.)
  return `404` on the public listener. Keep workers and CLI commands pointed at
  the private control-plane listener.
- `GET /experiments/<name>/report` reads only pre-built HTML cached in Postgres
  (`reports`), strips the refresh control, and never triggers a synchronous DuckDB
  build.
- Successful public `GET` views send `Cache-Control: public, max-age=30, stale-while-revalidate=300`
  (while `/healthz`, error responses, and uncached waiting pages stay `no-store`).
- `GET /api/public/v1/experiments` and `GET /api/public/v1/experiments/<name>/leaderboard`
  serve CORS-enabled JSON (`Access-Control-Allow-Origin: *`) directly from committed
  Postgres snapshots **only** when `--public` is enabled (private servers return
  `404` with no CORS header).

## Deferred

Unifying or renaming `Pool` and `OnDemand`, partial server-side pool and
on-demand update routes, evidence replay after a server
outage, reading `machine.json` from
`etude.identity.machine_name()`, standalone SDK push, evaluation rollup
projections and replay serving, and built-in workspace/user authentication are
future work.
