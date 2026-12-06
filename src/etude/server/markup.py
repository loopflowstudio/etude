"""Formatting shared by the server's pages and projections."""

from datetime import datetime
from html import escape


def control_form(action: str, label: str, *, subject: str) -> str:
    target = escape(action)
    return (
        f'<form class="control" method="post" action="{target}">'
        f'<button id="{target}" type="submit" aria-label="{escape(f"{label} {subject}")}">'
        f"{escape(label)}</button></form>"
    )


def table(columns: tuple[str, ...], rows: list[str]) -> str:
    headers = "".join(f"<th>{escape(column)}</th>" for column in columns)
    return (
        f'<div class="scroll"><table><thead><tr>{headers}</tr></thead>'
        f"<tbody>{''.join(rows)}</tbody></table></div>"
    )


def age(at: datetime, now: datetime) -> str:
    seconds = max(0, int((now - at).total_seconds()))
    for unit, scale in (("d", 86400), ("h", 3600), ("min", 60)):
        if seconds >= scale:
            return f"{seconds // scale} {unit} ago"
    return f"{seconds} s ago"
