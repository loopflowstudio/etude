"""Tests for editorial Markdown reports, structured revisit queries, CLI, and Colab notebooks."""

from __future__ import annotations

import base64
import json
import threading
from datetime import UTC, datetime
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from etude.experiment_declaration import ExperimentDeclaration
from etude.launch.schemas import (
    FindingEvidence,
    FindingView,
    InquiryView,
    PaperPlacement,
    PaperView,
)
from etude.markdown import (
    exclude_sections,
    extract_lead_paragraph,
    extract_section,
    extract_title,
    render_markdown,
)
from etude.notebook import build_notebook, publish_notebook
from etude.page import build_page, render
from etude.report import (
    Curve,
    Markdown,
    Matches,
    Report,
    Score,
    Series,
    Snippet,
    markdown_file,
)
from etude.run import RunListing
from etude.storage import DirectoryStorage


def _sample_bootstrap(xs: list[float]) -> float:
    return sum(xs) / len(xs)


def test_markdown_rendering_slicing_and_xss_sanitization() -> None:
    source = """# Mirror beta sweep

Loosening `beta` unlocks **+12.5 points** over raw policy.

## Method

| Arm | Win rate |
| --- | ---: |
| Loose | 61.7% |

> Quote with [safe link](https://lab.manabot.gg) and [bad](javascript:alert(1)).

<script>alert("xss")</script>

## Appendix

Procedural receipt to omit.
"""
    assert extract_title(source) == "Mirror beta sweep"
    assert extract_lead_paragraph(source) == "Loosening beta unlocks +12.5 points over raw policy."
    assert "61.7%" in extract_section(source, "Method")
    trimmed = exclude_sections(source, ("Appendix",))
    assert "Procedural receipt" not in trimmed
    assert "61.7%" in trimmed

    rendered = render_markdown(trimmed, strip_first_h1=True)
    assert [h.text for h in rendered.headings] == ["Method"]
    assert "<script>" not in rendered.html
    assert "&lt;script&gt;" in rendered.html
    assert "javascript:" not in rendered.html
    assert 'href="https://lab.manabot.gg"' in rendered.html
    assert 'class="align-right"' in rendered.html


def test_markdown_file_slots_and_strict_validation(tmp_path: Path) -> None:
    md = tmp_path / "study.md"
    md.write_text(
        "# Study title\n\n"
        "Lead takeaway paragraph.\n\n"
        "## Results\n\n"
        "<!-- etude:main-curve -->\n\n"
        "Behavior changed on contested roots.\n\n"
        "<!-- etude:code-cell -->\n",
        encoding="utf-8",
    )
    curve = Curve(title="Confirmation", matches=Matches(tag="confirm"), opponent="baseline")
    snippet = Snippet.from_function(_sample_bootstrap, label="Mean helper")
    blocks = markdown_file(md, slots={"main-curve": curve, "code-cell": snippet})
    assert [b.kind for b in blocks] == ["markdown", "curve", "markdown", "snippet"]

    with pytest.raises(ValueError, match="no matching entry in slots"):
        markdown_file(md, slots={"main-curve": curve})

    with pytest.raises(ValueError, match="unused markdown slots"):
        markdown_file(md, slots={"main-curve": curve, "code-cell": snippet, "extra": curve})

    sec = Markdown.section(md, "Results")
    assert "Behavior changed" in sec.text
    assert "Study title" not in sec.text


def test_editorial_report_page_article_and_notebook(tmp_path: Path) -> None:
    report = Report(
        verdict="promoted",
        tags=("search", "tla"),
        revisit=("value head Brier drops below 0.15",),
        colab_url="https://colab.research.google.com/github/org/nb/blob/main/demo.ipynb",
        score=Score(table="plays", value="won", reference=0.5),
        lead=Curve(
            title="Win rate vs native-v4",
            caption="Loosening beta unlocks +12.5 points at matched latency.",
            matches=Matches(tag="heuristic"),
            opponent="native-v4",
        ),
        body=(
            Markdown(
                text="# Mirror beta\n\nLoosening beta beats the incumbent.\n\n## Why\n\nOverrides jump."
            ),
            Series(title="Loss", keys=("rl/loss",), caption="Training stayed flat."),
            Snippet.from_function(_sample_bootstrap),
        ),
    )
    storage = DirectoryStorage(tmp_path)
    declaration = ExperimentDeclaration(
        experiment="mirror_beta",
        declared_at=datetime.now(UTC),
        report=report,
    )
    page = build_page("mirror_beta", declaration, RunListing.read(storage))
    assert page.article is not None
    assert page.article.title == "Mirror beta"
    assert page.article.summary == "Loosening beta beats the incumbent."
    assert page.article.verdict == "promoted"
    assert page.article.revisit == ("value head Brier drops below 0.15",)
    assert page.article.lead is not None
    assert page.article.lead.kind == "eval"
    assert page.article.lead.caption == "Loosening beta unlocks +12.5 points at matched latency."
    assert [h.text for h in page.article.toc] == ["Why"]

    # Explicit Report.title must still strip a leading Markdown H1 to avoid duplicate headings.
    titled_report = report.model_copy(update={"title": "Mirror beta"})
    titled_page = build_page(
        "mirror_beta",
        ExperimentDeclaration(
            experiment="mirror_beta",
            declared_at=datetime.now(UTC),
            report=titled_report,
        ),
        RunListing.read(storage),
    )
    assert titled_page.article is not None
    assert [h.text for h in titled_page.article.toc] == ["Why"]
    assert "<h1" not in (titled_page.article.blocks[0].html or "")

    html = render(page)
    assert "Mirror beta" in html
    assert "value head Brier drops below 0.15" in html

    nb = build_notebook("mirror_beta", report, server="https://lab.manabot.gg")
    assert nb["nbformat"] == 4
    cells = nb["cells"]
    assert isinstance(cells, list) and len(cells) >= 5
    joined = json.dumps(nb)
    assert "etude.open_experiment('mirror_beta', server='https://lab.manabot.gg')" in joined
    assert "When to revisit" in joined
    assert "value head Brier drops below 0.15" in joined


def test_publish_notebook_to_github_creates_and_updates() -> None:
    stored: dict[str, tuple[str, str]] = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path not in stored:
                self.send_response(404)
                self.end_headers()
                return
            sha, _ = stored[path]
            body = json.dumps({"sha": sha}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_PUT(self) -> None:  # noqa: N802
            length = int(self.headers["Content-Length"])
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            content = base64.b64decode(payload["content"]).decode("utf-8")
            path = self.path.split("?", 1)[0]
            if path in stored:
                assert payload.get("sha") == stored[path][0]
            new_sha = sha256(content.encode()).hexdigest()[:12]
            stored[path] = (new_sha, content)
            reply = json.dumps({"commit": {"sha": "abc123def456"}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        api_base = f"http://127.0.0.1:{server.server_port}"
        report = Report(
            title="Mirror beta",
            summary="Loosening beta wins.",
            body=(Markdown(text="## Results\n\nClean lift."),),
        )
        first = publish_notebook(
            "mirror_beta",
            report,
            repo="manabot-gg/lab-notebooks",
            branch="main",
            server="https://lab.manabot.gg",
            token="ghp_test_token",
            api_base=api_base,
        )
        assert (
            first.colab_url
            == "https://colab.research.google.com/github/manabot-gg/lab-notebooks/blob/main/mirror_beta.ipynb"
        )
        assert first.commit_sha == "abc123def456"

        # Second publish updates the same file path using the fetched blob SHA.
        second = publish_notebook(
            "mirror_beta",
            report.model_copy(update={"summary": "Updated summary."}),
            repo="manabot-gg/lab-notebooks",
            branch="main",
            server="https://lab.manabot.gg",
            token="ghp_test_token",
            api_base=api_base,
        )
        assert second.colab_url == first.colab_url
        assert second.sha256 != first.sha256
    finally:
        server.shutdown()
        server.server_close()


def test_report_two_tier_normalization_and_authorship_defaults() -> None:
    legacy_paper = Report.model_validate({"title": "Retrospective", "tier": "paper"})
    assert legacy_paper.tier == "milestone"
    assert legacy_paper.resolved_authorship() == "agent"

    digest = Report.model_validate(
        {"title": "Batch digest", "tier": "digest", "authorship": "human-edited"}
    )
    assert digest.tier == "milestone"
    assert digest.resolved_authorship() == "agent"

    human = Report(
        title="Manabot V1 Milestone",
        tier="milestone",
        authorship="human",
        published_at="2026-12-14",  # type: ignore[arg-type]
        inquiries=("credit-assignment", " belief-modeling ", "credit-assignment"),
    )
    assert human.tier == "milestone"
    assert human.resolved_authorship() == "human"
    assert human.published_at is not None
    assert human.published_at.date().isoformat() == "2026-12-14"
    assert human.inquiries == ("credit-assignment", "belief-modeling")

    experiment = Report(title="Single sweep")
    assert experiment.tier == "experiment"
    assert experiment.resolved_authorship() == "agent"
    assert experiment.published_at is None


def test_finding_paper_and_inquiry_dag_schemas() -> None:
    now = datetime(2026, 12, 14, tzinfo=UTC)
    inq = InquiryView(
        slug="belief-guided-search",
        title="Belief-guided search",
        parent="search-and-exit",
        refines=("search-and-exit", "belief-modeling"),
        scope="Closed-decklist Limited",
        useful_evidence="Matched-compute H2H over uniform determinization",
        finding_count=1,
        paper_count=1,
        updated_at=now,
    )
    assert inq.refines == ("search-and-exit", "belief-modeling")
    finding = FindingView(
        id="mirror-beats-puct",
        statement="Magnetic-mirror search beats PUCT at matched CPU latency.",
        standing="supported",
        result="positive",
        inquiries=("search-and-exit",),
        evidence=(FindingEvidence(experiment="search_beta_and_heuristic", stance="supports"),),
        created_at=now,
        updated_at=now,
    )
    assert finding.authorship == "agent"
    assert finding.reviewed_by is None
    paper = PaperView(
        id="ataraxos",
        identity_kind="arxiv",
        identity_value="2511.07312",
        title="Ataraxos",
        placements=(
            PaperPlacement(
                inquiry="self-play-recipe",
                reports="Damped self-play with top-quartile filtering.",
                transfer_limit="Stratego has fixed board and setup.",
            ),
        ),
        created_at=now,
        updated_at=now,
    )
    assert paper.placements[0].inquiry == "self-play-recipe"
