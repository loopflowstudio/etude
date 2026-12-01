"""HTML building blocks and assets shared by the server and offline reports."""

from functools import cache
from html import escape
from pathlib import Path


@cache
def read_asset(name: str) -> str:
    """Read a packaged page asset once."""
    return (Path(__file__).with_name("static") / name).read_text(encoding="utf-8")


def table(columns: tuple[str, ...], rows: list[str]) -> str:
    headers = "".join(f"<th>{escape(column)}</th>" for column in columns)
    return (
        f'<div class="scroll"><table><thead><tr>{headers}</tr></thead>'
        f"<tbody>{''.join(rows)}</tbody></table></div>"
    )
