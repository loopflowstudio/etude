"""Tests for editorial Markdown reports, structured revisit queries, CLI, and Colab notebooks."""

from __future__ import annotations

import base64
import json
import threading
import time
from datetime import UTC, datetime
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request

import pytest

from etude.cli import main as cli_main
from etude.experiment_declaration import ExperimentDeclaration
from etude.launch.schemas import ReportCatalog
from etude.markdown import (
    exclude_sections,
    extract_lead_paragraph,
    extract_section,
    extract_title,
    render_markdown,
)
from etude.notebook import build_notebook, open_experiment, publish_notebook
from etude.page import build_page, render
from etude.push import (
    AttemptGrant,
    IssuerKey,
    ServerSigner,
    post_experiment,
)
from etude.records import RunRecord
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
from etude.server.http import EtudeServer
from etude.server.keys import create_key, generate_encryption_key
from etude.server.store import ServerStore
from etude.storage import DirectoryStorage
from etude.tls import open_http
from tests.postgres import fresh_database

_KEY = IssuerKey.generate()


def _fetch(url: str) -> tuple[int, dict[str, str], str]:
    req = Request(url, method="GET")
    try:
        with open_http(req, timeout=5) as response:
            return (
                int(response.status),
                {k.lower(): v for k, v in response.headers.items()},
                response.read().decode("utf-8"),
            )
    except HTTPError as error:
        return (
            int(error.code),
            {k.lower(): v for k, v in error.headers.items()},
            error.read().decode("utf-8"),
        )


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


def test_server_structured_report_queries_cli_and_public_colab_api(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    url = fresh_database()
    create_key(url, _KEY, owner="researcher")

    with ServerStore.open(url) as store:
        private = EtudeServer(
            ("127.0.0.1", 0),
            store,
            None,
            request_timeout=5.0,
            request_limit=8,
            public=False,
        )
        public = EtudeServer(
            ("127.0.0.1", 0),
            store,
            None,
            request_timeout=5.0,
            request_limit=8,
            public=True,
        )
        t1 = threading.Thread(target=private.serve_forever, daemon=True)
        t2 = threading.Thread(target=public.serve_forever, daemon=True)
        t1.start()
        t2.start()
        try:
            priv_origin = private.listen_origin
            pub_origin = public.listen_origin

            # Seed one run + rich editorial declaration with revisit triggers.
            exp = "value_search_v1"
            uid = "runuidvalue00000000001"
            now = int(time.time())
            grant = AttemptGrant.verify(
                AttemptGrant(
                    v=1,
                    kid=_KEY.kid,
                    origin=priv_origin,
                    iat=now,
                    exp=now + 120,
                    run=f"{exp}/train@0",
                    run_uid=uid,
                    attempt="att-1",
                    attempt_number=1,
                ).sign(_KEY),
                store.issuer_key,
                priv_origin,
            )
            rec = RunRecord(uid=uid, id=f"{exp}/train@0", experiment=exp, job="train", seed=0)
            body = rec.model_dump_json().encode()
            store.accept_file(grant, "run.json", sha256(body).hexdigest(), datetime.now(UTC), body)

            report = Report(
                title="Value-guided search vs flat rollouts",
                summary="Learned V lost to random rollouts because V ordering was near noise.",
                verdict="rejected",
                tags=("search", "value"),
                revisit=(
                    "value head Brier drops below 0.15 on undecided states",
                    "tree rollouts run batched on GPU",
                ),
                colab_url="https://colab.research.google.com/github/manabot-gg/lab-notebooks/blob/main/value_search_v1.ipynb",
                body=(Markdown(text="## What we tried\n\nReplaced rollout leaves with V."),),
            )
            decl = ExperimentDeclaration(
                experiment=exp,
                declared_at=datetime.now(UTC),
                report=report,
            )
            signer = ServerSigner(origin=priv_origin, key=_KEY)
            post_experiment(signer, decl.capture(), seconds=10.0)
            # Build and cache the report HTML.
            built_html = store.report(exp, refresh=True)
            assert "value head Brier drops below 0.15" in built_html

            # 1. Signed CLI `etude reports --revisit ...` queries the structured Postgres DB.
            monkeypatch.setenv("ETUDE_SERVER_URL", priv_origin)
            monkeypatch.setenv("ETUDE_SERVER_KEY", _KEY.text())
            code = cli_main(["reports", "--revisit", "Brier", "--verdict", "rejected", "--json"])
            assert code == 0
            catalog = ReportCatalog.model_validate_json(capsys.readouterr().out)
            assert len(catalog.reports) == 1
            entry = catalog.reports[0]
            assert entry.experiment == exp
            assert entry.verdict == "rejected"
            assert entry.tags == ("search", "value")
            assert entry.has_narrative is True
            assert "value head Brier drops below 0.15 on undecided states" in entry.revisit

            # Non-matching revisit query returns empty cleanly.
            assert cli_main(["reports", "--revisit", "nonexistent", "--json"]) == 0
            empty = ReportCatalog.model_validate_json(capsys.readouterr().out)
            assert empty.reports == ()

            # 2. Public `--public` server serves /api/public/v1/reports, /page, and .ipynb!
            monkeypatch.delenv("ETUDE_SERVER_KEY", raising=False)
            assert cli_main(["reports", "--server", pub_origin, "--has-revisit", "--json"]) == 0
            pub_catalog = ReportCatalog.model_validate_json(capsys.readouterr().out)
            assert len(pub_catalog.reports) == 1
            assert pub_catalog.reports[0].title == "Value-guided search vs flat rollouts"

            # 3. `etude.open_experiment` opens the public cached Page with zero credentials + _repr_html_!
            view = open_experiment(exp, server=pub_origin)
            assert view.page.experiment == exp
            assert view.page.article is not None
            assert view.page.article.revisit == report.revisit
            iframe_html = view.report()._repr_html_()
            assert "<iframe" in iframe_html and "Value-guided search" in iframe_html

            # 4. Generated .ipynb endpoint works on both public and private servers.
            st, headers, nb_raw = _fetch(f"{pub_origin}/experiments/{exp}/report.ipynb")
            assert st == 200
            assert "application/x-ipynb+json" in headers["content-type"]
            nb = json.loads(nb_raw)
            assert nb["nbformat"] == 4
            assert "value head Brier drops below 0.15" in nb_raw

            # 5. `/reports/<slug>` route serves the report directly and `/reports` renders ledger + revisit!
            st_slug, _, slug_html = _fetch(f"{pub_origin}/reports/{exp}")
            assert st_slug == 200 and "Value-guided search" in slug_html
            st_idx, _, idx_html = _fetch(f"{pub_origin}/reports")
            assert st_idx == 200
            assert "Value-guided search vs flat rollouts" in idx_html
            assert "Revisit when:" in idx_html
            assert "value head Brier drops below 0.15" in idx_html

            # 6. Private server refuses /api/public/v1/reports and /page.
            st_priv_rep, _, _ = _fetch(f"{priv_origin}/api/public/v1/reports")
            st_priv_page, _, _ = _fetch(f"{priv_origin}/api/public/v1/experiments/{exp}/page")
            assert st_priv_rep == 404
            assert st_priv_page == 404

            # 7. Two-level tiers (paper + experiment) with legacy milestone/digest normalization and authorship.
            digest_exp = "search_digest"
            digest_decl = ExperimentDeclaration(
                experiment=digest_exp,
                declared_at=datetime.now(UTC),
                report=Report(
                    title="Search & World Sampling Digest",
                    summary="Looser beta beat value-guided cutoffs across every deal split.",
                    tier="paper",
                    verdict="promoted",
                    tags=("search",),
                    sources=(exp,),
                    body=(Markdown(text="## Overview\n\nSynthesizes the search batch."),),
                ),
            )
            post_experiment(signer, digest_decl.capture(), seconds=10.0)
            store.report(digest_exp, refresh=True)

            milestone_exp = "tla_milestone"
            milestone_decl = ExperimentDeclaration(
                experiment=milestone_exp,
                declared_at=datetime.now(UTC),
                report=Report.model_validate(
                    {
                        "title": "TLA Milestone Retrospective",
                        "summary": "Everything we learned scaling from Elemental to TLA-v3.",
                        "tier": "milestone",
                        "tags": ("tla",),
                        "sources": (digest_exp,),
                        "body": (
                            Markdown(text="## State of play\n\nThree batches moved the needle."),
                        ),
                    }
                ),
            )
            assert milestone_decl.report is not None
            assert milestone_decl.report.tier == "paper"
            assert milestone_decl.report.resolved_authorship() == "human-edited"
            post_experiment(signer, milestone_decl.capture(), seconds=10.0)
            store.report(milestone_exp, refresh=True)

            # Catalog sorts papers before experiments, defaults authorship cleanly, and computes backlinks.
            assert cli_main(["reports", "--server", pub_origin, "--json"]) == 0
            all_cat = ReportCatalog.model_validate_json(capsys.readouterr().out)
            assert [r.experiment for r in all_cat.reports] == [digest_exp, milestone_exp, exp]
            assert [r.tier for r in all_cat.reports] == ["paper", "paper", "experiment"]
            assert [r.authorship for r in all_cat.reports] == [
                "human-edited",
                "human-edited",
                "agent",
            ]
            assert all_cat.reports[0].sources == (exp,)
            assert all_cat.reports[0].summarized_by == (milestone_exp,)
            assert all_cat.reports[1].sources == (digest_exp,)
            assert all_cat.reports[2].summarized_by == (digest_exp,)

            # Filter by --tier (including legacy digest alias) and --summarizes.
            assert cli_main(["reports", "--server", pub_origin, "--tier", "paper", "--json"]) == 0
            papers = ReportCatalog.model_validate_json(capsys.readouterr().out)
            assert [r.experiment for r in papers.reports] == [digest_exp, milestone_exp]
            assert cli_main(["reports", "--server", pub_origin, "--tier", "digest", "--json"]) == 0
            legacy_papers = ReportCatalog.model_validate_json(capsys.readouterr().out)
            assert [r.experiment for r in legacy_papers.reports] == [digest_exp, milestone_exp]
            assert cli_main(["reports", "--server", pub_origin, "--summarizes", exp, "--json"]) == 0
            parents = ReportCatalog.model_validate_json(capsys.readouterr().out)
            assert [r.experiment for r in parents.reports] == [digest_exp]

            # Child page gets live `summarized_by` without rebuilding the child report!
            st_child, _, child_html = _fetch(f"{pub_origin}/reports/{exp}")
            assert st_child == 200
            assert 'id="lineage"' in child_html
            assert child_html.index('id="lineage"') < child_html.index('id="data"')
            assert "Search & World Sampling Digest" in child_html
            child_view = open_experiment(exp, server=pub_origin)
            assert child_view.page.article is not None
            assert child_view.page.article.authorship == "agent"
            assert [p.experiment for p in child_view.page.article.summarized_by] == [digest_exp]

            # Ledger renders two-level labels, synthesis counts, and parent backlinks.
            st_idx2, _, idx_html2 = _fetch(f"{pub_origin}/reports")
            assert st_idx2 == 200
            assert "Research paper" in idx_html2 and "Agent-generated" in idx_html2
            assert "Synthesizes 1 experiment" in idx_html2
            assert "Part of" in idx_html2
        finally:
            private.shutdown()
            private.server_close()
            public.shutdown()
            public.server_close()
