"""Enforce DESIGN.md's permitted tokens, anti-slop rules, font assets, and WCAG 4.5:1 contrast."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from etude.page import read_asset, read_font_asset

ROOT = Path(__file__).resolve().parent.parent
DESIGN_MD = ROOT / "DESIGN.md"
PAGE_CSS = ROOT / "src/etude/page_assets/page.css"
FONTS_DIR = ROOT / "src/etude/page_assets/fonts"

_COLOUR_LITERAL = re.compile(
    r"#[0-9a-fA-F]{3,8}\b"
    r"|\b(?:rgba?|hsla?|oklch|lab|lch)\("
    r"|\b(?:white|black|red|green|blue|gray|grey|ivory|gold)\b",
    re.IGNORECASE,
)
_VAR = re.compile(r"^var\((--[\w-]+)\)$")
_PX = re.compile(r"^(\d+(?:\.\d+)?)px$")
_BORDER_WIDTH = re.compile(r"(?:^|\s)(\d+(?:\.\d+)?)px\b")


@dataclass(frozen=True)
class Permitted:
    families: frozenset[str]
    sizes: frozenset[float]
    line_heights: frozenset[float]
    weights: frozenset[str]
    radii: frozenset[str]
    shadows: frozenset[str]


@dataclass(frozen=True)
class Declaration:
    property: str
    value: str
    line: int
    selectors: tuple[str, ...]


def _read_permitted(markdown: str) -> Permitted:
    match = re.search(r"```permitted\n(.*?)```", markdown, re.DOTALL)
    assert match is not None, "DESIGN.md must contain a ```permitted block"
    lists: dict[str, list[str]] = {}
    for raw in match.group(1).strip().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, values = line.split(":", 1)
        lists[key.strip()] = [item.strip() for item in values.split(",") if item.strip()]

    sizes: set[float] = set()
    line_heights: set[float] = set()
    for pair in lists.get("sizes", ()):
        size_s, lh_s = pair.split("/", 1)
        sizes.add(float(size_s))
        line_heights.add(float(lh_s))

    return Permitted(
        families=frozenset((*lists.get("families", ()), *lists.get("fallbacks", ()))),
        sizes=frozenset(sizes),
        line_heights=frozenset(line_heights),
        weights=frozenset(lists.get("weights", ())),
        radii=frozenset(lists.get("radii", ())),
        shadows=frozenset(lists.get("shadows", ())),
    )


def _declarations(css: str) -> list[Declaration]:
    # Blank out comments while preserving line numbers.
    cleaned = re.sub(
        r"/\*.*?\*/",
        lambda m: re.sub(r"[^\n]", " ", m.group(0)),
        css,
        flags=re.DOTALL,
    )
    found: list[Declaration] = []
    contexts: list[str] = []
    start = 0
    for i, ch in enumerate(cleaned):
        if ch == "{":
            contexts.append(cleaned[start:i].strip())
            start = i + 1
        elif ch in (";", "}"):
            chunk = cleaned[start:i]
            colon = chunk.find(":")
            if colon > 0 and not chunk.lstrip().startswith("@"):
                prop = chunk[:colon].strip()
                if re.fullmatch(r"-?-?[a-zA-Z0-9-]+", prop):
                    offset = len(chunk) - len(chunk.lstrip())
                    line = cleaned.count("\n", 0, start + offset) + 1
                    found.append(
                        Declaration(
                            property=prop,
                            value=chunk[colon + 1 :].strip(),
                            line=line,
                            selectors=tuple(contexts),
                        )
                    )
            if ch == "}" and contexts:
                contexts.pop()
            start = i + 1
    return found


def _family_names(value: str) -> list[str]:
    return [part.strip().strip("'\"") for part in value.split(",") if part.strip()]


def _split_top(value: str, sep: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    buf: list[str] = []
    for ch in value:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if depth == 0 and ch == sep:
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf = []
        else:
            buf.append(ch)
    token = "".join(buf).strip()
    if token:
        parts.append(token)
    return parts


def _hex_to_rgb(hex_color: str) -> tuple[float, float, float]:
    h = hex_color.lstrip("#")
    assert len(h) == 6, f"expected 6-digit hex color, got {hex_color!r}"
    return (int(h[0:2], 16) / 255.0, int(h[2:4], 16) / 255.0, int(h[4:6], 16) / 255.0)


def _luminance(hex_color: str) -> float:
    def channel(c: float) -> float:
        return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4

    r, g, b = _hex_to_rgb(hex_color)
    return 0.2126 * channel(r) + 0.7152 * channel(g) + 0.0722 * channel(b)


def _contrast(fg: str, bg: str) -> float:
    l1, l2 = _luminance(fg), _luminance(bg)
    hi, lo = max(l1, l2), min(l1, l2)
    return (hi + 0.05) / (lo + 0.05)


def _theme_tokens(css: str) -> tuple[dict[str, str], dict[str, str]]:
    day: dict[str, str] = {}
    evening: dict[str, str] = {}
    for decl in _declarations(css):
        if not decl.property.startswith("--"):
            continue
        if decl.selectors == (":root",):
            day[decl.property] = decl.value
        elif decl.selectors == (':root[data-theme="dark"]',):
            evening[decl.property] = decl.value
    return day, {**day, **evening}


def test_page_css_obeys_design_md_permitted_list_and_anti_slop_rules() -> None:
    permitted = _read_permitted(DESIGN_MD.read_text(encoding="utf-8"))
    css = PAGE_CSS.read_text(encoding="utf-8")
    findings: list[str] = []

    for decl in _declarations(css):
        in_font_face = any(s.startswith("@font-face") for s in decl.selectors)
        in_print = any(s.startswith("@media print") for s in decl.selectors)
        is_var_def = decl.property.startswith("--")

        if "!important" in decl.value and not in_print:
            findings.append(f"line {decl.line}: !important is forbidden ({decl.property})")

        if in_font_face:
            if decl.property == "font-family":
                for fam in _family_names(decl.value):
                    if fam not in permitted.families:
                        findings.append(f"line {decl.line}: unpermitted @font-face family {fam!r}")
            continue

        if is_var_def:
            if decl.property.startswith("--font-"):
                for fam in _family_names(decl.value):
                    if fam not in permitted.families:
                        findings.append(f"line {decl.line}: unpermitted font token family {fam!r}")
            continue

        # Anti-slop bans from DESIGN.md §8 & impeccable.style/slop/
        if decl.property in ("backdrop-filter", "-webkit-backdrop-filter"):
            findings.append(f"line {decl.line}: glassmorphism ({decl.property}) is banned")
        if decl.property == "text-transform" and decl.value != "none":
            findings.append(f"line {decl.line}: text-transform {decl.value!r} is banned")
        if decl.property == "text-align" and decl.value == "justify":
            findings.append(f"line {decl.line}: justified text is banned")
        if "radial-gradient(" in decl.value:
            findings.append(f"line {decl.line}: radial-gradient halo/dot is banned")
        if decl.property.startswith("animation") and "infinite" in decl.value:
            findings.append(f"line {decl.line}: perpetual infinite animation is banned")
        if decl.property in ("border-left", "border-inline-start"):
            width = _BORDER_WIDTH.search(decl.value)
            if width and float(width.group(1)) >= 2.0:
                findings.append(
                    f"line {decl.line}: side-tab accent stripe ({decl.property}: {decl.value})"
                )

        if _COLOUR_LITERAL.search(decl.value):
            findings.append(
                f"line {decl.line}: raw colour literal outside :root ({decl.property}: {decl.value})"
            )

        if decl.property == "font-family" and decl.value != "inherit":
            if not re.fullmatch(r"var\(--font-(serif|sans|mono)\)", decl.value):
                findings.append(
                    f"line {decl.line}: font-family must use var(--font-serif|sans|mono), got {decl.value!r}"
                )

        if decl.property == "font-size" and decl.value != "inherit":
            px = _PX.fullmatch(decl.value)
            if not px or float(px.group(1)) not in permitted.sizes:
                findings.append(
                    f"line {decl.line}: font-size {decl.value!r} is outside DESIGN.md scale"
                )

        if decl.property == "line-height" and decl.value not in ("1", "inherit", "normal"):
            px = _PX.fullmatch(decl.value)
            if not px or float(px.group(1)) not in permitted.line_heights:
                findings.append(
                    f"line {decl.line}: line-height {decl.value!r} is outside DESIGN.md scale"
                )

        if decl.property == "font-weight" and decl.value != "inherit":
            if decl.value not in permitted.weights:
                findings.append(
                    f"line {decl.line}: font-weight {decl.value!r} is outside DESIGN.md weights"
                )

        if decl.property == "border-radius":
            for part in decl.value.split():
                if part in ("0", "50%", "inherit"):
                    continue
                token = _VAR.fullmatch(part)
                if not token or token.group(1) not in permitted.radii:
                    findings.append(
                        f"line {decl.line}: border-radius {part!r} is outside DESIGN.md radii"
                    )

        if decl.property == "box-shadow" and decl.value != "none":
            for part in _split_top(decl.value, ","):
                token = _VAR.fullmatch(part)
                if token:
                    if token.group(1) not in permitted.shadows:
                        findings.append(
                            f"line {decl.line}: shadow {token.group(1)!r} is not in DESIGN.md"
                        )
                    continue
                # Allow zero-blur token rings (e.g. inset 0 0 0 1px ...).
                lengths = [
                    w
                    for w in re.sub(r"^inset\s+", "", part).split()
                    if re.fullmatch(r"-?[\d.]+(?:px)?", w)
                ]
                if len(lengths) < 3 or float(lengths[2].removesuffix("px")) != 0.0:
                    findings.append(
                        f"line {decl.line}: blurred shadow must use a DESIGN.md token ({part!r})"
                    )

    assert findings == [], "page.css design violations:\n" + "\n".join(findings)


def test_day_and_evening_velvet_contrast_meets_wcag_aa() -> None:
    css = PAGE_CSS.read_text(encoding="utf-8")
    day, evening = _theme_tokens(css)

    pairs: tuple[tuple[str, str], ...] = (
        ("--ink", "--page"),
        ("--ink", "--surface"),
        ("--ink-2", "--page"),
        ("--ink-2", "--surface"),
        ("--ink-3", "--page"),
        ("--ink-3", "--surface"),
        ("--accent-ink", "--page"),
        ("--accent-ink", "--surface"),
        ("--on-accent", "--accent"),
        ("--good-ink", "--surface"),
        ("--good-ink", "--good-wash"),
        ("--warn-ink", "--surface"),
        ("--warn-ink", "--warn-wash"),
        ("--bad-ink", "--surface"),
        ("--bad-ink", "--bad-wash"),
        ("--live-ink", "--surface"),
        ("--live-ink", "--live-wash"),
        ("--velvet-ink", "--velvet"),
        ("--velvet-ink", "--velvet-active"),
        ("--velvet-muted", "--velvet"),
        ("--velvet-muted", "--velvet-hover"),
        ("--velvet-sec", "--velvet"),
    )

    failures: list[str] = []
    for mode, tokens in (("day", day), ("evening", evening)):
        for fg_tok, bg_tok in pairs:
            fg, bg = tokens[fg_tok], tokens[bg_tok]
            ratio = _contrast(fg, bg)
            if ratio < 4.5:
                failures.append(
                    f"{mode}: {fg_tok} ({fg}) on {bg_tok} ({bg}) has contrast {ratio:.2f}:1 (< 4.5:1)"
                )

    assert failures == [], "WCAG contrast failures:\n" + "\n".join(failures)


def test_charts_and_template_have_no_sub_12px_fonts() -> None:
    for asset in ("charts.js", "page.html"):
        source = read_asset(asset)
        sub_12 = re.findall(r"\b(?:10(?:\.\d+)?|11(?:\.\d+)?)px\b", source)
        assert sub_12 == [], f"{asset} contains sub-12px font sizes: {sub_12}"


def test_bundled_ofl_fonts_and_allowlist() -> None:
    expected_fonts = (
        "libre-baskerville-400.woff2",
        "libre-baskerville-700.woff2",
        "libre-baskerville-400-italic.woff2",
        "atkinson-next.woff2",
        "atkinson-next-italic.woff2",
        "spline-sans-mono.woff2",
    )
    for name in expected_fonts:
        data = read_font_asset(name)
        assert data is not None and len(data) > 10_000, f"missing or corrupt font {name}"
        assert data[:4] == b"wOF2", f"{name} is not a valid WOFF2 file"

    for license_file in (
        "OFL-libre-baskerville.txt",
        "OFL-atkinson-next.txt",
        "OFL-spline-sans-mono.txt",
    ):
        assert (FONTS_DIR / license_file).is_file(), f"missing license {license_file}"

    assert read_font_asset("../page.css") is None
    assert read_font_asset("unknown.woff2") is None
