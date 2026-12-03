"""The Etude Server's Alembic migration entry points."""

from functools import partial
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from psycopg import connect
from sqlalchemy import create_engine

from etude.server.postgres import connection_string


def _migrations() -> Config:
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
    return cfg


def head() -> str:
    revision = ScriptDirectory.from_config(_migrations()).get_current_head()
    assert revision is not None
    return revision


def upgrade(url: str) -> None:
    engine = create_engine(
        "postgresql+psycopg://", creator=partial(connect, connection_string(url))
    )
    try:
        with engine.begin() as connection:
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "head")
    finally:
        engine.dispose()
