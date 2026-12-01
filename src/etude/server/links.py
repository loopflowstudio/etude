"""Run links shared by publishing commands and the server's navigation."""

from typing import TextIO
from urllib.parse import quote


def run_path(address: str) -> str:
    return "/runs/" + quote(address, safe="/@=")


def print_server(run: str, *, origin: str | None, file: TextIO | None = None) -> None:
    if origin:
        print(f"server: {origin}{run_path(run)}", file=file, flush=True)
