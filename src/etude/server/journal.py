"""Seal session outboxes and read the reports Web retains in Postgres."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import NamedTuple

from psycopg import Connection
from psycopg.rows import TupleRow

from etude.deadline import limit_time
from etude.errors import LauncherError
from etude.launch.errors import DispatchRefused, Refused
from etude.launch.logs import snapshot_stream
from etude.launch.records import LogStream
from etude.launch.schemas import (
    Fetch,
    MachineReply,
    Observation,
    Outbox,
    Packet,
    SessionReport,
    StorageDelivery,
    Work,
)
from etude.launch.storage.bucket import BucketStorage
from etude.push import MAX_MACHINE_REPLY_BYTES, ServerGrantTarget
from etude.server.keys import EncryptionKeyring, outbox_context
from etude.storage_timeout import StorageUnavailable

# A host heartbeats every 5 seconds while it holds a session; past this, it is gone.
_QUIET = "interval '120 seconds'"


def _works(outbox: Outbox) -> tuple[Work, ...]:
    return (*outbox.packet.work, *outbox.work)


def _encode_outbox(outbox: Outbox, runs: str) -> bytes:
    # Reserve space to stop every placed attempt, even if the outbox is full.
    stopped = outbox.model_copy(
        update={"stop": tuple(dict.fromkeys((*outbox.stop, *(w.attempt for w in _works(outbox)))))}
    )
    reply = MachineReply(sessions=(stopped,), digest="0" * 64, usage_accepted=outbox.packet.session)
    if len(reply.model_dump_json().encode()) > MAX_MACHINE_REPLY_BYTES:
        raise Refused(f"{runs}: session outbox exceeds 4 MiB")
    return outbox.model_dump_json().encode()


def open_outbox(keyring: EncryptionKeyring, session: str, machine: str, sealed: bytes) -> Outbox:
    data = keyring.open(sealed, outbox_context(session, machine))
    if data is None:
        raise LauncherError(
            f"could not open the outbox of session {session!r}. Check ETUDE_SERVER_ENCRYPTION_KEY."
        )
    return Outbox.model_validate_json(data)


class _Report(NamedTuple):
    body: SessionReport | None
    fresh: bool
    at: datetime | None
    sent: bool
    closed: bool


class PostgresJournal:
    """Prepare and steer sessions, with bucket access for storage-backed work."""

    def __init__(
        self,
        db: Connection[TupleRow],
        keyring: Callable[[], EncryptionKeyring],
        storage: BucketStorage | None = None,
        *,
        owned: bool = True,
    ) -> None:
        self._db, self._keyring = db, keyring
        self._storage, self._owned = storage, owned

    def prepare(
        self,
        packet: Packet,
        *,
        server_grants: dict[str, ServerGrantTarget] | None = None,
    ) -> None:
        _, prior, closed = self._outbox_row(packet.session)
        if closed:
            raise Refused(f"session {packet.session!r} is closed")
        if prior is not None:
            return
        # Grants and listings are network calls. Acquire the row lock only after them.
        storage = (
            None
            if self._storage is None
            else self._storage.prepare(packet.session, packet.work, packet.deadline)
        )
        outbox = Outbox(packet=packet, grants=server_grants or {}, storage=storage)
        runs = ", ".join(w.run for w in packet.work) or packet.session
        data = _encode_outbox(outbox, runs)
        with self._db.transaction():
            name, sealed, closed = self._outbox_row(packet.session, lock=True)
            if closed:
                raise Refused(f"session {packet.session!r} is closed")
            if sealed is None:
                self._db.execute(
                    """UPDATE sessions SET outbox=%s, reported_at=statement_timestamp(),
                       pushed_console=TRUE WHERE id=%s""",
                    (
                        self._keyring().seal(data, outbox_context(packet.session, name)),
                        packet.session,
                    ),
                )

    def _outbox_row(self, session: str, *, lock: bool = False) -> tuple[str, bytes | None, bool]:
        suffix = " FOR NO KEY UPDATE" if lock else ""
        row = self._db.execute(
            """SELECT machine, outbox, ended_at IS NOT NULL OR refused_at IS NOT NULL
                      OR report ->> 'ended_at' IS NOT NULL
               FROM sessions WHERE id=%s"""
            + suffix,
            (session,),
        ).fetchone()
        if row is None:
            raise LauncherError(f"no session named {session!r}")
        return str(row[0]), row[1], row[2]

    def _change(
        self, session: str, change: Callable[[Outbox], Outbox], *, run: str | None = None
    ) -> None:
        with self._db.transaction():
            name, sealed, closed = self._outbox_row(session, lock=True)
            if sealed is None or closed:
                return  # never started: nothing is waiting for it
            keyring = self._keyring()
            original = open_outbox(keyring, session, name, sealed)
            changed = change(original)
            if changed == original:
                return
            # Only placing work can grow the reply past the reserved stop budget.
            data = (
                changed.model_dump_json().encode() if run is None else _encode_outbox(changed, run)
            )
            self._db.execute(
                "UPDATE sessions SET outbox=%s WHERE id=%s",
                (keyring.seal(data, outbox_context(session, name)), session),
            )

    def add(
        self,
        session_id: str,
        work: Work,
        server_grant: ServerGrantTarget | None = None,
        *,
        finish: bool = False,
    ) -> None:
        name, sealed, closed = self._outbox_row(session_id)
        if sealed is None or closed:
            return
        original = open_outbox(self._keyring(), session_id, name, sealed)
        delivery = None
        if self._storage is not None and all(w.attempt != work.attempt for w in _works(original)):
            try:
                delivery = self._storage.prepare(session_id, (work,), original.packet.deadline)
            except StorageUnavailable as error:
                raise DispatchRefused(f"storage could not prepare the work: {error}") from error

        def add(outbox: Outbox) -> Outbox:
            update: dict[str, object] = {"finish": outbox.finish or finish}
            if all(w.attempt != work.attempt for w in _works(outbox)):
                update["work"] = (*outbox.work, work)
                if server_grant is not None:
                    update["grants"] = {**outbox.grants, work.attempt: server_grant}
                current = outbox.storage
                if current is not None and delivery is not None:
                    update["storage"] = StorageDelivery(
                        runs={**current.runs, **delivery.runs},
                        fetch=Fetch(
                            sources={**current.fetch.sources, **delivery.fetch.sources},
                            inputs=tuple(
                                {
                                    item.sha256: item
                                    for item in (*current.fetch.inputs, *delivery.fetch.inputs)
                                }.values()
                            ),
                        ),
                        restore={**current.restore, **delivery.restore},
                    )
            return outbox.model_copy(update=update)

        try:
            self._change(session_id, add, run=work.run)
        except Refused as error:
            raise DispatchRefused(str(error)) from error

    def stop(self, session_id: str, attempt: str) -> None:
        self._change(
            session_id,
            lambda outbox: (
                outbox
                if attempt in outbox.stop or all(w.attempt != attempt for w in _works(outbox))
                else outbox.model_copy(update={"stop": (*outbox.stop, attempt)})
            ),
        )

    def finish(self, session_id: str) -> datetime | None:
        self._change(session_id, lambda outbox: outbox.model_copy(update={"finish": True}))
        return self.ended(session_id)

    def end(self, session_id: str) -> datetime | None:
        """Ask the host to stop the worker; ended once it says so or has gone quiet."""
        self._change(session_id, lambda outbox: outbox.model_copy(update={"end": True}))
        report = self._report(session_id)
        if report.body is not None and report.body.ended_at is not None:
            return report.body.ended_at
        return None if report.fresh else report.at

    def _report(self, session_id: str) -> _Report:
        row = self._db.execute(
            f"""SELECT report, reported_at > statement_timestamp() - {_QUIET}, reported_at,
                       outbox_sent_at IS NOT NULL, ended_at IS NOT NULL
                FROM sessions WHERE id=%s""",
            (session_id,),
        ).fetchone()
        if row is None:
            raise LauncherError(f"no session named {session_id!r}")
        report = None if row[0] is None else SessionReport.model_validate(row[0])
        return _Report(report, bool(row[1]), row[2], row[3], row[4])

    def observe(self, session_id: str) -> Observation:
        report = self._report(session_id)
        fresh = not report.closed and (report.fresh or not self._owned)
        seen = (
            Observation(alive=fresh, progress=(), start_unknown=report.sent)
            if report.body is None
            else report.body.observation
        )
        if self._storage is not None:
            pruning = {p.attempt: p.prune_state for p in seen.progress if p.prune_state is not None}
            if pruning:
                # Resolve through this session's allocations, never a host-supplied run path.
                for attempt, run in self._db.execute(
                    "SELECT id, run FROM launcher_attempts WHERE session=%s AND id=ANY(%s)",
                    (session_id, list(pruning)),
                ):
                    self._storage.prune_state(run, pruning[attempt])
        if report.closed and not self._owned and self._storage is not None:
            # A provider-confirmed loss can leave a delivered attempt only in its bucket.
            progress = {entry.attempt: entry for entry in seen.progress}
            pending = self._db.execute(
                """SELECT id, run FROM launcher_attempts WHERE session=%s AND outcome IS NULL
                   ORDER BY position""",
                (session_id,),
            ).fetchall()
            for attempt, run in pending:
                prior = progress.get(attempt)
                if prior is not None and prior.finished_at is not None and prior.delivered:
                    continue
                record = self._storage.record(run, attempt)
                if record is not None and record.exited is not None and record.delivered:
                    progress[attempt] = record.exited.progress(attempt, record.started_at)
            seen = seen.model_copy(update={"progress": tuple(progress.values())})
        return seen.model_copy(update={"alive": seen.alive and fresh})

    def started(self, session_id: str) -> bool:
        report = self._report(session_id).body
        return report is not None and report.started

    def claimed(self, session_id: str) -> bool:
        row = self._db.execute(
            "SELECT outbox IS NOT NULL FROM sessions WHERE id=%s", (session_id,)
        ).fetchone()
        return row is not None and bool(row[0])

    def ended(self, session_id: str) -> datetime | None:
        report = self._report(session_id).body
        return None if report is None else report.ended_at

    def awaiting_bootstrap_log(self, session_id: str) -> bool:
        """After a final heartbeat, give the parent one bounded chance to publish EOF."""
        if self._storage is None or self._owned:
            return False
        row = self._db.execute(
            """SELECT EXTRACT(EPOCH FROM LEAST(r.deadline, s.reported_at +
                      COALESCE((o.body->>'log_seconds')::double precision, 30)
                      * interval '1 second') - clock_timestamp())
               FROM sessions s JOIN rentals r USING (machine)
               JOIN machines m ON m.name=s.machine JOIN ondemands o ON o.name=m.ondemand
               WHERE s.id=%s AND s.terminate_requested_at IS NULL""",
            (session_id,),
        ).fetchone()
        if row is None or row[0] <= 0:
            return False
        try:
            with limit_time(float(row[0])):
                return not self._storage.bootstrap_log(session_id).complete
        except (OSError, StorageUnavailable):
            return True

    def stage(self, repo: str, commit: str) -> None:
        if self._storage is not None:
            self._storage.stage(repo, commit)

    def logs(
        self, session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream:
        if self._storage is not None and producer == "bootstrap":
            return self._storage.bootstrap_log(session_id)
        return snapshot_stream(session_id, attempt, producer, None, False)
