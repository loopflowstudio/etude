"""The Etude Server's Alembic migration entry points."""

from functools import partial
from pathlib import Path
from typing import cast

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from psycopg import Connection, connect
from psycopg import OperationalError as PostgresError
from psycopg.rows import TupleRow
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from etude.server.postgres import connection_string


def _migrations() -> Config:
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
    return cfg


def head() -> str:
    revision = ScriptDirectory.from_config(_migrations()).get_current_head()
    assert revision is not None
    return revision


def _recorded(db: Connection[TupleRow]) -> str | None:
    table = db.execute("SELECT to_regclass('alembic_version')").fetchone()
    row = table and table[0] and db.execute("SELECT version_num FROM alembic_version").fetchone()
    return str(row[0]) if row else None


def _refuse_unknown(revision: str | None) -> None:
    # Alembic resolves a revision by prefix, so a preview database's identifier
    # can silently match a packaged one; compare identifiers exactly.
    known = {
        script.revision for script in ScriptDirectory.from_config(_migrations()).walk_revisions()
    }
    if revision is not None and revision not in known:
        raise ValueError(
            f"this database has schema revision {revision!r}, which no Etude Server release "
            "created; create a fresh database and run etude server upgrade"
        )


def check(db: Connection[TupleRow]) -> None:
    """Raise unless the database is at this package's schema revision."""
    revision = _recorded(db)
    _refuse_unknown(revision)
    if revision != head():
        raise ValueError("Etude Server schema needs etude server upgrade")


def upgrade(url: str) -> None:
    engine = create_engine(
        "postgresql+psycopg://", creator=partial(connect, connection_string(url))
    )
    try:
        with engine.begin() as connection:
            # Lock before reading the schema revision, and release on commit or rollback.
            connection.exec_driver_sql("SELECT pg_advisory_xact_lock(hashtext('etude:schema'))")
            # The engine's creator supplies the psycopg connection read by check().
            db = cast(Connection[TupleRow], connection.connection.driver_connection)
            _refuse_unknown(_recorded(db))
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "head")
    except OperationalError as error:
        # Callers report the driver's error. SQLAlchemy's wrapper would escape them.
        raise cast(PostgresError, error.orig) from None
    finally:
        engine.dispose()
