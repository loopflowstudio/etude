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

import json
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from psycopg import Connection
from psycopg.rows import TupleRow

from etude.errors import LauncherError
from etude.launch.logs import snapshot_stream
from etude.launch.provisioner.machines import Allocation
from etude.launch.records import BootstrapLinks, LogStream
from etude.launch.schemas import Observation, Outbox, Packet, SessionReport, Work
from etude.push import ServerGrantTarget
from etude.server.keys import EncryptionKeyring

# A host heartbeats every 5 seconds while it holds a session; past this, it is gone.
_QUIET = "interval '120 seconds'"


def _context(session: str, machine: str) -> bytes:
    return json.dumps((session, machine)).encode()


def seal_outbox(keyring: EncryptionKeyring, machine: str, outbox: Outbox) -> bytes:
    session = outbox.packet.session
    return keyring.seal(outbox.model_dump_json().encode(), _context(session, machine))


def open_outbox(keyring: EncryptionKeyring, session: str, machine: str, sealed: bytes) -> Outbox:
    data = keyring.open(sealed, _context(session, machine))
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
        with self._db.transaction():
            name = self._machine(packet.session)
            self._db.execute(
                """UPDATE sessions SET outbox=%s, reported_at=statement_timestamp(),
                   pushed_console=%s
                   WHERE id=%s AND outbox IS NULL""",
                (seal_outbox(self._keyring(), name, outbox), bootstrap is None, packet.session),
            )

    def prepare(
        self,
        packet: Packet,
        *,
        server_grants: dict[str, ServerGrantTarget] | None = None,
    ) -> BootstrapLinks | None:
        return None

    def _machine(self, session: str) -> str:
        row = self._db.execute(
            "SELECT machine FROM sessions WHERE id=%s FOR UPDATE", (session,)
        ).fetchone()
        if row is None:
            raise LauncherError(f"no session named {session!r}")
        return str(row[0])

    def _change(self, session: str, change: Callable[[Outbox], Outbox]) -> None:
        with self._db.transaction():
            name = self._machine(session)
            row = self._db.execute("SELECT outbox FROM sessions WHERE id=%s", (session,)).fetchone()
            if row is None or row[0] is None:
                return  # never started: nothing is waiting for it
            keyring = self._keyring()
            changed = change(open_outbox(keyring, session, name, row[0]))
            self._db.execute(
                "UPDATE sessions SET outbox=%s WHERE id=%s",
                (seal_outbox(keyring, name, changed), session),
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
            placed = {w.attempt for w in (*outbox.packet.work, *outbox.work)}
            update: dict[str, object] = {"finish": outbox.finish or finish}
            if work.attempt not in placed:
                update["work"] = (*outbox.work, work)
                if server_grant is not None:
                    update["grants"] = {**outbox.grants, work.attempt: server_grant}
            return outbox.model_copy(update=update)

        self._change(session_id, add)

    def stop(self, session_id: str, attempt: str) -> None:
        self._change(
            session_id,
            lambda outbox: (
                outbox
                if attempt in outbox.stop
                else outbox.model_copy(update={"stop": (*outbox.stop, attempt)})
            ),
        )

    def finish(self, session_id: str) -> datetime | None:
        self._change(session_id, lambda outbox: outbox.model_copy(update={"finish": True}))
        return self.ended(session_id)

    def end(self, session_id: str) -> datetime | None:
        """Ask the host to stop the worker; ended once it says so or has gone quiet."""
        self._change(session_id, lambda outbox: outbox.model_copy(update={"end": True}))
        report, fresh, reported_at = self._report(session_id)
        if report is not None and report.ended_at is not None:
            return report.ended_at
        return None if fresh else reported_at

    def _report(self, session_id: str) -> tuple[SessionReport | None, bool, datetime | None]:
        row = self._db.execute(
            f"""SELECT report, reported_at > statement_timestamp() - {_QUIET}, reported_at
                FROM sessions WHERE id=%s""",
            (session_id,),
        ).fetchone()
        if row is None:
            raise LauncherError(f"no session named {session_id!r}")
        report = None if row[0] is None else SessionReport.model_validate(row[0])
        return report, bool(row[1]), row[2]

    def observe(self, session_id: str) -> Observation:
        report, fresh, _ = self._report(session_id)
        if report is None:
            # Handed out, but the host has not said it holds the session yet.
            return Observation(alive=fresh, progress=(), start_unknown=True)
        seen = report.observation
        return seen.model_copy(update={"alive": seen.alive and fresh})

    def started(self, session_id: str) -> bool:
        report, _, _ = self._report(session_id)
        return report is not None and report.started

    def claimed(self, session_id: str) -> bool:
        row = self._db.execute(
            "SELECT outbox IS NOT NULL FROM sessions WHERE id=%s", (session_id,)
        ).fetchone()
        return row is not None and bool(row[0])

    def ended(self, session_id: str) -> datetime | None:
        report, _, _ = self._report(session_id)
        return None if report is None else report.ended_at

    def stage(self, repo: str, commit: str) -> None:
        """Nothing to do ahead: the host fetches each archive by its digest."""

    def held(self, run: str, key: str | None = None) -> dict[str, bytes]:
        raise LauncherError(
            f"run {run!r} is kept on a joined machine without storage; it cannot move",
            fix="give the pool a storage to retry runs on another machine",
        )

    def hold(self, run: str, files: dict[str, bytes]) -> None:
        self.held(run)

    def logs(
        self, session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream:
        # A joined machine's job streams its console to Etude Server as evidence.
        return snapshot_stream(session_id, attempt, producer, None, False)

    def fetch(self, session_id: str, attempt: str, name: str, destination: Path) -> Path:
        raise LauncherError(
            f"output {name!r} is on the joined machine that ran it",
            fix="read it there, or give the pool a storage",
        )
