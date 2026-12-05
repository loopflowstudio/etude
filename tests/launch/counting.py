"""Count effects, including SQL statements and actual git/SSH subprocesses.

SQL text, subprocess arguments and network payloads are never retained. Counts
start after fixture setup; resetting does not change the sessions or database.
"""

from __future__ import annotations

import subprocess
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, Literal, Self
from unittest.mock import patch

from psycopg import Cursor
from psycopg.rows import TupleRow

from etude.launch.records import LogSnapshot
from etude.server.control import PostgresLauncherStore
from etude.spec import Record
from tests.launch.fake import FakeService


class Counts(Record):
    provider: int = 0
    bucket: int = 0
    ssh: int = 0
    git: int = 0
    database: int = 0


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

        def run(*args: Any, **kwargs: Any) -> Any:
            command = args[0] if args else kwargs.get("args", ())
            if (
                command
                and command[0] in ("git", "ssh")
                and not (command[0] == "ssh" and "-G" in command)
            ):
                self.calls[command[0]] += 1
            return original(*args, **kwargs)

        with _traced(self.database, lambda query, params: self.calls.update(["database"])):
            with patch("subprocess.run", run):
                yield self


type _Trace = Callable[[object, object], None]


@contextmanager
def _traced(store: PostgresLauncherStore, trace: _Trace) -> Iterator[None]:
    """Call `trace` with each statement and its parameters the store's connection runs."""

    class Traced(Cursor[TupleRow]):
        def execute(self, query: Any, params: Any = None, **options: Any) -> Self:
            trace(query, params)
            return super().execute(query, params, **options)

        def executemany(self, query: Any, params_seq: Any, **options: Any) -> None:
            trace(query, params_seq)
            super().executemany(query, params_seq, **options)

    original = store._db.cursor_factory
    store._db.cursor_factory = Traced
    try:
        yield
    finally:
        store._db.cursor_factory = original


def query_plan(store: PostgresLauncherStore, call: Callable[[], object]) -> list[str]:
    """The Postgres plan of the one statement `call` runs, preferring any usable index."""
    statements: list[tuple[object, object]] = []
    with _traced(store, lambda query, params: statements.append((query, params))):
        call()
    ((query, params),) = statements
    with store._db.transaction():
        store._db.execute("SET LOCAL enable_seqscan = off")
        rows = store._db.execute(f"EXPLAIN {query}", params).fetchall()  # type: ignore[call-overload]
    return [row[0].strip() for row in rows]


def job_text(snapshot: LogSnapshot) -> str:
    return "".join(stream.text for stream in snapshot.streams if stream.producer == "job")
