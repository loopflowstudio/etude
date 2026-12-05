# Thin client and joined dispatch security review

1. **Fixed, machine takeover.** `src/etude/server/keys.py:289` and
   `src/etude/server/store.py:630`. An unpinned enrollment token formerly
   accepted an existing joined name and could then read its open dispatch.
   Re-enrollment now requires the name on the token and revokes prior machine
   keys under the machine row lock. Heartbeats check revocation after taking
   that lock and roll back refused writes. The loopback test tries an unpinned
   collision against an open session, reuses the unspent token for a new name,
   and proves the replaced issuer cannot heartbeat while the new issuer sees
   the existing dispatch.
2. **Fixed, open outbox unreadable after rotation.** `src/etude/server/keys.py:394`
   and `src/etude/server/journal.py:39`. The documented key rotation previously
   rewrapped issuers only. Dropping the old key left open work, stops and finish
   notes unreadable. The command rewraps active issuers and open outboxes in one
   transaction, preserving the `[session, machine]` AAD. The test restarts Web
   without the old key and verifies the same attempt is delivered.
3. **Fixed, signed bootstrap URL in joined courier argv.** `src/etude/join.py:306`.
   The URL could appear in process listings on an owned host. Joined couriers
   use the existing `ETUDE_BOOTSTRAP_URL` environment name. The courier consumes
   it without passing it to the worker it spawns. The CLI fixture exercises the
   environment entry point through a real child and checks its delivery receipt.

Other boundaries traced: operator grants bind method, full target and body
digest before dispatch (`server/http.py:492`). Operator and pinned machine
scopes are checked against Postgres revocation. Source download requires an
open assigned attempt for that exact digest (`server/store.py:674`), and the
host verifies the digest. The Web path has no bucket signer and sends outboxes
with `Cache-Control: no-store`. Browser forms require same-origin evidence and
rely on the documented authentication proxy for caller identity. Child worker
and job environments exclude `ETUDE_SERVER_*`, but jobs execute under the join
account. Docs now distinguish a separate process from a security sandbox.
