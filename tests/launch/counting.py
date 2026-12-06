"""Count effects at the transport, process and SQL boundaries.

SQL text, subprocess arguments and network payloads are never retained. Counts
start after fixture setup; resetting does not change the sessions or database.
"""

from __future__ import annotations

import subprocess
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from http.client import HTTPConnection
from typing import Any, Literal
from unittest.mock import patch

from psycopg import Cursor
from psycopg.rows import TupleRow

from etude.launch.records import LogSnapshot
from etude.push import ControlMethod
from etude.server.control import PostgresLauncherStore
from etude.server.http import _ServerHandler
from etude.spec import Record
from tests.launch.fake import FakeService


class Counts(Record):
    provider: int = 0
    bucket: int = 0
    ssh: int = 0
    git: int = 0
    database: int = 0
    http: int = 0


class Counting:
    def __init__(self, database: PostgresLauncherStore, *services: FakeService) -> None:
        self.database = database
        self.services = services
        self.calls: Counter[str] = Counter()

    def reset(self) -> None:
        self.calls.clear()
        for service in self.services:
            service.calls.clear()

    def snapshot(self) -> Counts:
        return Counts(
            provider=self.calls["provider"]
            + sum(service.calls["provider"] for service in self.services),
            bucket=self.calls["bucket"] + sum(service.calls["bucket"] for service in self.services),
            ssh=self.calls["ssh"],
            git=self.calls["git"],
            database=self.calls["database"],
            http=self.calls["http"],
        )

    def transport[T](
        self,
        boundary: Literal["provider", "bucket"],
        send: Callable[[str, str, bytes | None, dict[str, str]], T],
    ) -> Callable[[str, str, bytes | None, dict[str, str]], T]:
        """Count a physical provider or bucket request while using a supplied reply."""

        def invoke(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> T:
            self.calls[boundary] += 1
            return send(method, url, body, headers)

        return invoke

    @contextmanager
    def record(self) -> Iterator[Counting]:
        self.reset()
        original = subprocess.run
        handle = _ServerHandler._control_request
        send = HTTPConnection.request
        request_sql = ContextVar("request_sql", default=False)

        def run(*args: Any, **kwargs: Any) -> Any:
            command = args[0] if args else kwargs.get("args", ())
            if (
                command
                and command[0] in ("git", "ssh")
                and not (command[0] == "ssh" and "-G" in command)
            ):
                self.calls[command[0]] += 1
            return original(*args, **kwargs)

        def serve(
            handler: _ServerHandler,
            method: ControlMethod,
            action: str,
            name: str = "",
            *,
            limit: int = 0,
        ) -> None:
            # Include authorization and the route's SQL, not background projection work.
            token = request_sql.set(True)
            try:
                handle(handler, method, action, name, limit=limit)
            finally:
                request_sql.reset(token)

        def request(connection: HTTPConnection, *args: Any, **kwargs: Any) -> None:
            self.calls["http"] += 1
            send(connection, *args, **kwargs)

        def trace(cursor: Cursor[TupleRow], query: object, params: object) -> None:
            if cursor.connection is self.database._db or request_sql.get():
                self.calls["database"] += 1

        with (
            _traced(trace),
            patch("subprocess.run", run),
            patch.object(HTTPConnection, "request", request),
            patch.object(_ServerHandler, "_control_request", serve),
        ):
            yield self


type _Trace = Callable[[Cursor[TupleRow], object, object], None]


@contextmanager
def _traced(trace: _Trace) -> Iterator[None]:
    """Call `trace` for explicit statements, excluding psycopg's transaction plumbing."""
    execute = Cursor.execute
    executemany = Cursor.executemany

    def one(
        cursor: Cursor[TupleRow], query: Any, params: Any = None, **options: Any
    ) -> Cursor[TupleRow]:
        trace(cursor, query, params)
        return execute(cursor, query, params, **options)

    def many(cursor: Cursor[TupleRow], query: Any, params_seq: Any, **options: Any) -> None:
        trace(cursor, query, params_seq)
        executemany(cursor, query, params_seq, **options)

    with patch.object(Cursor, "execute", one), patch.object(Cursor, "executemany", many):
        yield


def query_plan(store: PostgresLauncherStore, call: Callable[[], object]) -> list[str]:
    """The Postgres plan of the one statement `call` runs, preferring any usable index."""
    statements: list[tuple[object, object]] = []

    def collect(cursor: Cursor[TupleRow], query: object, params: object) -> None:
        if cursor.connection is store._db:
            statements.append((query, params))

    with _traced(collect):
        call()
    ((query, params),) = statements
    with store._db.transaction():
        store._db.execute("SET LOCAL enable_seqscan = off")
        rows = store._db.execute(f"EXPLAIN {query}", params).fetchall()  # type: ignore[call-overload]
    return [row[0].strip() for row in rows]


def job_text(snapshot: LogSnapshot) -> str:
    return "".join(stream.text for stream in snapshot.streams if stream.producer == "job")
