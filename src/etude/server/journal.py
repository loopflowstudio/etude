"""A joined machine's sessions, journaled in Postgres and carried by its heartbeat.

`PostgresJournal` is the `Journal` and `Starter` of a joined machine's
`Executor`, or its `Starter` and control where its pool has a storage and
`BucketJournal` carries the work. The provisioner's scheduler writes each
session's `Outbox` sealed in `sessions.outbox`; Web opens it for the machine's
heartbeat reply (`open_outbox`) and stores the host's `SessionReport` in
`sessions.report`.
Nothing here reaches the host directly, so a host that cannot be reached is one
whose report grows old.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from psycopg import Connection
from psycopg.rows import TupleRow

from etude.errors import LauncherError
from etude.launch.errors import DispatchRefused, Refused
from etude.launch.logs import snapshot_stream
from etude.launch.provisioner.machines import Allocation
from etude.launch.records import BootstrapLinks, LogStream
from etude.launch.schemas import MachineReply, Observation, Outbox, Packet, SessionReport, Work
from etude.push import MAX_MACHINE_REPLY_BYTES, ServerGrantTarget
from etude.server.keys import EncryptionKeyring, outbox_context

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


class PostgresJournal:
    """Start and steer a joined machine's sessions through their outboxes."""

    def __init__(self, db: Connection[TupleRow], keyring: Callable[[], EncryptionKeyring]) -> None:
        self._db = db
        self._keyring = keyring  # read when first needed: rentals never need it

    def start(
        self,
        machine: Allocation,
        packet: Packet,
        bootstrap: BootstrapLinks | None,
        server_grants: dict[str, ServerGrantTarget] | None = None,
    ) -> None:
        outbox = Outbox(packet=packet, grants=server_grants or {}, bootstrap=bootstrap)
        runs = ", ".join(w.run for w in packet.work) or packet.session
        data = _encode_outbox(outbox, runs)
        with self._db.transaction():
            name, sealed = self._outbox_row(packet.session)
            if sealed is not None:
                return
            self._db.execute(
                """UPDATE sessions SET outbox=%s, reported_at=statement_timestamp(),
                   pushed_console=%s WHERE id=%s""",
                (
                    self._keyring().seal(data, outbox_context(packet.session, name)),
                    bootstrap is None,
                    packet.session,
                ),
            )

    def prepare(
        self,
        packet: Packet,
        *,
        server_grants: dict[str, ServerGrantTarget] | None = None,
    ) -> BootstrapLinks | None:
        return None

    def _outbox_row(self, session: str) -> tuple[str, bytes | None]:
        row = self._db.execute(
            "SELECT machine, outbox FROM sessions WHERE id=%s FOR UPDATE", (session,)
        ).fetchone()
        if row is None:
            raise LauncherError(f"no session named {session!r}")
        return str(row[0]), row[1]

    def _change(
        self, session: str, change: Callable[[Outbox], Outbox], *, run: str | None = None
    ) -> None:
        with self._db.transaction():
            name, sealed = self._outbox_row(session)
            if sealed is None:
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
        def add(outbox: Outbox) -> Outbox:
            placed = {w.attempt for w in _works(outbox)}
            update: dict[str, object] = {"finish": outbox.finish or finish}
            if work.attempt not in placed:
                update["work"] = (*outbox.work, work)
                if server_grant is not None:
                    update["grants"] = {**outbox.grants, work.attempt: server_grant}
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
        report, fresh, reported_at, _ = self._report(session_id)
        if report is not None and report.ended_at is not None:
            return report.ended_at
        return None if fresh else reported_at

    def _report(self, session_id: str) -> tuple[SessionReport | None, bool, datetime | None, bool]:
        row = self._db.execute(
            f"""SELECT report, reported_at > statement_timestamp() - {_QUIET}, reported_at,
                       outbox_sent_at IS NOT NULL
                FROM sessions WHERE id=%s""",
            (session_id,),
        ).fetchone()
        if row is None:
            raise LauncherError(f"no session named {session_id!r}")
        report = None if row[0] is None else SessionReport.model_validate(row[0])
        return report, bool(row[1]), row[2], row[3]

    def observe(self, session_id: str) -> Observation:
        report, fresh, _, sent = self._report(session_id)
        if report is None:
            return Observation(alive=fresh, progress=(), start_unknown=sent)
        seen = report.observation
        return seen.model_copy(update={"alive": seen.alive and fresh})

    def started(self, session_id: str) -> bool:
        report, _, _, _ = self._report(session_id)
        return report is not None and report.started

    def claimed(self, session_id: str) -> bool:
        row = self._db.execute(
            "SELECT outbox IS NOT NULL FROM sessions WHERE id=%s", (session_id,)
        ).fetchone()
        return row is not None and bool(row[0])

    def ended(self, session_id: str) -> datetime | None:
        report, _, _, _ = self._report(session_id)
        return None if report is None else report.ended_at

    def stage(self, repo: str, commit: str) -> None:
        """Nothing to do ahead: the host fetches each archive by its digest."""

    def logs(
        self, session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream:
        # A joined machine's job streams its console to Etude Server as evidence.
        return snapshot_stream(session_id, attempt, producer, None, False)
