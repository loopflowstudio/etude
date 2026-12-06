"""Safe GFM Markdown rendering, heading slicing, and slot splitting for Etude reports.

Pure Python with zero external dependencies and strict HTML escaping: raw HTML
in author Markdown is escaped, and link/image URLs are limited to safe schemes.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from html import escape

from etude.records import Record

_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")
_FENCE_RE = re.compile(r"^(`{3,}|~{3,})([^\n]*)$")
_HR_RE = re.compile(r"^\s*(?:(?:\*\s*){3,}|(?:-\s*){3,}|(?:_\s*){3,})$")
_UL_RE = re.compile(r"^(\s*)[-*+]\s+(.*)$")
_OL_RE = re.compile(r"^(\s*)\d+[.)]\s+(.*)$")
_BQ_RE = re.compile(r"^\s*>\s?(.*)$")
_SLOT_RE = re.compile(r"<!--\s*etude:([A-Za-z0-9][A-Za-z0-9_.-]*)\s*-->")
_TABLE_SEP_RE = re.compile(r"^\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)*\|?\s*$")
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_SAFE_URL_RE = re.compile(r"^(?:https?://|mailto:|/|#|\./|\.\./)", re.IGNORECASE)


class Heading(Record):
    """A Markdown heading extracted for the report table of contents."""

    level: int
    text: str
    slug: str


@dataclass(frozen=True)
class RenderedMarkdown:
    """Sanitized HTML plus extracted headings from one Markdown block."""

    html: str
    headings: tuple[Heading, ...]


@dataclass(frozen=True)
class SlotPart:
    """One piece of a Markdown document split at `<!-- etude:NAME -->` markers."""

    kind: str  # "markdown" | "slot"
    value: str


def _slugify(text: str, seen: dict[str, int]) -> str:
    plain = _strip_inline_markup(text).lower()
    base = _SLUG_RE.sub("-", plain).strip("-") or "section"
    count = seen.get(base, 0)
    seen[base] = count + 1
    return base if count == 0 else f"{base}-{count + 1}"


def _strip_inline_markup(text: str) -> str:
    text = re.sub(r"`([^`]*)`", r"\1", text)
    text = re.sub(r"!\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"[*_~]+", "", text)
    return " ".join(text.split())


def _normalize_heading_name(text: str) -> str:
    return _strip_inline_markup(text).strip().lower()


def _safe_url(url: str) -> str | None:
    cleaned = url.strip()
    if not cleaned or any(ord(ch) < 32 for ch in cleaned):
        return None
    if _SAFE_URL_RE.match(cleaned):
        return cleaned
    return None


def _render_inline(text: str) -> str:
    # Protect inline code spans first so formatting characters inside code stay literal.
    codes: list[str] = []

    def stash_code(match: re.Match[str]) -> str:
        idx = len(codes)
        codes.append(f"<code>{escape(match.group(1))}</code>")
        return f"\x00CODE{idx}\x00"

    work = re.sub(r"`([^`\n]+)`", stash_code, text)
    work = escape(work)

    # Images before links.
    def render_image(match: re.Match[str]) -> str:
        alt, raw_url = match.group(1), match.group(2)
        safe = _safe_url(raw_url)
        if safe is None:
            return alt
        return f'<img src="{escape(safe, quote=True)}" alt="{alt}" loading="lazy">'

    work = re.sub(r"!\[([^\]]*)\]\(([^)\s]+)\)", render_image, work)

    def render_link(match: re.Match[str]) -> str:
        label, raw_url = match.group(1), match.group(2)
        safe = _safe_url(raw_url)
        if safe is None:
            return label
        extra = (
            ' target="_blank" rel="noopener noreferrer"'
            if safe.lower().startswith(("http://", "https://"))
            else ""
        )
        return f'<a href="{escape(safe, quote=True)}"{extra}>{label}</a>'

    work = re.sub(r"\[([^\]]+)\]\(([^)\s]+)\)", render_link, work)
    work = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", work)
    work = re.sub(r"__([^_]+)__", r"<strong>\1</strong>", work)
    work = re.sub(r"~~([^~]+)~~", r"<del>\1</del>", work)
    work = re.sub(r"(?<!\*)\*([^*\n]+)\*(?!\*)", r"<em>\1</em>", work)
    work = re.sub(r"(?<!\w)_([^_\n]+)_(?!\w)", r"<em>\1</em>", work)

    for idx, snippet in enumerate(codes):
        work = work.replace(f"\x00CODE{idx}\x00", snippet)
    return work


def _split_table_row(line: str) -> list[str]:
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [cell.strip() for cell in stripped.split("|")]


def _table_alignments(sep_line: str, count: int) -> list[str]:
    parts = _split_table_row(sep_line)
    aligns: list[str] = []
    for i in range(count):
        token = parts[i].strip() if i < len(parts) else "---"
        left = token.startswith(":")
        right = token.endswith(":")
        if left and right:
            aligns.append("center")
        elif right:
            aligns.append("right")
        else:
            aligns.append("left")
    return aligns


def _iter_outside_fences(lines: Sequence[str]) -> list[bool]:
    """Return whether each line is inside a fenced code block."""
    inside: list[bool] = []
    fence: str | None = None
    for line in lines:
        if fence is None:
            match = _FENCE_RE.match(line)
            if match:
                fence = match.group(1)
                inside.append(True)
            else:
                inside.append(False)
        else:
            inside.append(True)
            if line.strip().startswith(fence[0] * len(fence)) and not line.strip().strip(fence[0]):
                fence = None
    return inside


def extract_title(text: str) -> str | None:
    """Return the first H1 heading text outside fenced code blocks, if any."""
    lines = text.splitlines()
    in_fence = _iter_outside_fences(lines)
    for line, fenced in zip(lines, in_fence, strict=True):
        if fenced:
            continue
        match = _HEADING_RE.match(line)
        if match and len(match.group(1)) == 1:
            return _strip_inline_markup(match.group(2))
    return None


def extract_lead_paragraph(text: str) -> str | None:
    """Return the first plain prose paragraph outside headings, lists, tables, and code fences."""
    lines = text.splitlines()
    in_fence = _iter_outside_fences(lines)
    para: list[str] = []
    for line, fenced in zip(lines, in_fence, strict=True):
        if fenced:
            if para:
                break
            continue
        stripped = line.strip()
        if not stripped:
            if para:
                break
            continue
        if (
            _HEADING_RE.match(line)
            or _HR_RE.match(line)
            or _UL_RE.match(line)
            or _OL_RE.match(line)
            or _SLOT_RE.fullmatch(stripped)
            or stripped.startswith("|")
        ):
            if para:
                break
            continue
        if _BQ_RE.match(line):
            if para:
                break
            continue
        para.append(stripped)
    if not para:
        return None
    return _strip_inline_markup(" ".join(para))


def extract_section(text: str, heading: str, *, include_heading: bool = True) -> str:
    """Extract one Markdown heading section until the next heading of equal or higher level."""
    want = _normalize_heading_name(heading)
    lines = text.splitlines()
    in_fence = _iter_outside_fences(lines)
    start: int | None = None
    start_level = 0
    end = len(lines)
    for idx, (line, fenced) in enumerate(zip(lines, in_fence, strict=True)):
        if fenced:
            continue
        match = _HEADING_RE.match(line)
        if not match:
            continue
        level = len(match.group(1))
        name = _normalize_heading_name(match.group(2))
        if start is None:
            if name == want:
                start = idx if include_heading else idx + 1
                start_level = level
        elif level <= start_level:
            end = idx
            break
    if start is None:
        raise ValueError(f"markdown section {heading!r} not found")
    return "\n".join(lines[start:end]).strip()


def exclude_sections(text: str, names: Sequence[str]) -> str:
    """Remove any heading sections whose normalized title matches `names`."""
    if not names:
        return text
    drop = {_normalize_heading_name(name) for name in names}
    lines = text.splitlines()
    in_fence = _iter_outside_fences(lines)
    kept: list[str] = []
    skip_level: int | None = None
    for line, fenced in zip(lines, in_fence, strict=True):
        if not fenced:
            match = _HEADING_RE.match(line)
            if match:
                level = len(match.group(1))
                name = _normalize_heading_name(match.group(2))
                if skip_level is not None and level <= skip_level:
                    skip_level = None
                if skip_level is None and name in drop:
                    skip_level = level
                    continue
        if skip_level is None:
            kept.append(line)
    return "\n".join(kept).strip()


def split_slots(text: str) -> tuple[SlotPart, ...]:
    """Split Markdown at `<!-- etude:NAME -->` comments outside fenced code blocks."""
    lines = text.splitlines()
    in_fence = _iter_outside_fences(lines)
    parts: list[SlotPart] = []
    buffer: list[str] = []

    def flush() -> None:
        chunk = "\n".join(buffer).strip()
        buffer.clear()
        if chunk:
            parts.append(SlotPart("markdown", chunk))

    for line, fenced in zip(lines, in_fence, strict=True):
        if not fenced and _SLOT_RE.search(line):
            pos = 0
            for found in _SLOT_RE.finditer(line):
                before = line[pos : found.start()]
                if before.strip():
                    buffer.append(before)
                flush()
                parts.append(SlotPart("slot", found.group(1)))
                pos = found.end()
            after = line[pos:]
            if after.strip():
                buffer.append(after)
            continue
        buffer.append(line)
    flush()
    return tuple(parts)


def render_markdown(
    text: str,
    *,
    seen_slugs: dict[str, int] | None = None,
    strip_first_h1: bool = False,
) -> RenderedMarkdown:
    """Render GFM Markdown into sanitized HTML and return extracted headings."""
    slugs = seen_slugs if seen_slugs is not None else {}
    headings: list[Heading] = []
    lines = text.splitlines()
    out: list[str] = []
    i = 0
    n = len(lines)
    dropped_h1 = False

    while i < n:
        line = lines[i]
        stripped = line.strip()
        if not stripped:
            i += 1
            continue

        # Fenced code block.
        if fence_match := _FENCE_RE.match(line):
            fence = fence_match.group(1)
            lang = fence_match.group(2).strip().split()[0] if fence_match.group(2).strip() else ""
            code_lines: list[str] = []
            i += 1
            while i < n:
                end_line = lines[i]
                if end_line.strip().startswith(
                    fence[0] * len(fence)
                ) and not end_line.strip().strip(fence[0]):
                    i += 1
                    break
                code_lines.append(end_line)
                i += 1
            cls = f' class="language-{escape(lang, quote=True)}"' if lang else ""
            out.append(f"<pre><code{cls}>{escape(chr(10).join(code_lines))}</code></pre>")
            continue

        # Heading.
        if head_match := _HEADING_RE.match(line):
            level = len(head_match.group(1))
            raw_title = head_match.group(2).strip()
            if strip_first_h1 and level == 1 and not dropped_h1:
                dropped_h1 = True
                i += 1
                continue
            slug = _slugify(raw_title, slugs)
            headings.append(Heading(level=level, text=_strip_inline_markup(raw_title), slug=slug))
            out.append(f'<h{level} id="{slug}">{_render_inline(raw_title)}</h{level}>')
            i += 1
            continue

        # Horizontal rule.
        if _HR_RE.match(line):
            out.append("<hr>")
            i += 1
            continue

        # GFM Table.
        if "|" in line and i + 1 < n and _TABLE_SEP_RE.match(lines[i + 1]):
            headers = _split_table_row(line)
            aligns = _table_alignments(lines[i + 1], len(headers))
            i += 2
            body_rows: list[list[str]] = []
            while i < n and lines[i].strip() and "|" in lines[i]:
                body_rows.append(_split_table_row(lines[i]))
                i += 1
            thead = "".join(
                f'<th class="align-{aligns[c]}">{_render_inline(cell)}</th>'
                for c, cell in enumerate(headers)
            )
            tbody = "".join(
                "<tr>"
                + "".join(
                    f'<td class="align-{aligns[c]}">{_render_inline(row[c] if c < len(row) else "")}</td>'
                    for c in range(len(headers))
                )
                + "</tr>"
                for row in body_rows
            )
            out.append(
                f'<div class="md-table-wrap"><table class="md-table">'
                f"<thead><tr>{thead}</tr></thead><tbody>{tbody}</tbody></table></div>"
            )
            continue

        # Blockquote.
        if _BQ_RE.match(line):
            bq_lines: list[str] = []
            while i < n and (bq := _BQ_RE.match(lines[i])):
                bq_lines.append(bq.group(1))
                i += 1
            inner = render_markdown("\n".join(bq_lines), seen_slugs=slugs)
            headings.extend(inner.headings)
            out.append(f"<blockquote>{inner.html}</blockquote>")
            continue

        # Unordered or ordered list.
        if _UL_RE.match(line) or _OL_RE.match(line):
            ordered = bool(_OL_RE.match(line))
            tag = "ol" if ordered else "ul"
            item_re = _OL_RE if ordered else _UL_RE
            items: list[str] = []
            while i < n:
                if match := item_re.match(lines[i]):
                    buf = [match.group(2).strip()]
                    i += 1
                    while (
                        i < n
                        and lines[i].strip()
                        and not _UL_RE.match(lines[i])
                        and not _OL_RE.match(lines[i])
                        and not _HEADING_RE.match(lines[i])
                        and not _FENCE_RE.match(lines[i])
                    ):
                        buf.append(lines[i].strip())
                        i += 1
                    items.append(f"<li>{_render_inline(' '.join(buf))}</li>")
                else:
                    break
            out.append(f"<{tag}>{''.join(items)}</{tag}>")
            continue

        # Paragraph.
        para_lines: list[str] = [stripped]
        i += 1
        while i < n:
            nxt = lines[i]
            nxt_s = nxt.strip()
            if (
                not nxt_s
                or _HEADING_RE.match(nxt)
                or _FENCE_RE.match(nxt)
                or _HR_RE.match(nxt)
                or _UL_RE.match(nxt)
                or _OL_RE.match(nxt)
                or _BQ_RE.match(nxt)
                or ("|" in nxt and i + 1 < n and _TABLE_SEP_RE.match(lines[i + 1]))
            ):
                break
            para_lines.append(nxt_s)
            i += 1
        out.append(f"<p>{_render_inline(' '.join(para_lines))}</p>")

    return RenderedMarkdown(html="\n".join(out), headings=tuple(headings))
