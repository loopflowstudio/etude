"""Tests for open-invite `Ladder`, `Qualifying`, `AdaptivePairing`, Bradley-Terry and `Leaderboard`."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import JsonValue

from etude.cli import main as cli_main
from etude.errors import EtudeError
from etude.eval.ladder import (
    MatchOutcome,
    drain_ladder,
    fit_bradley_terry,
    plan_ladder,
)
from etude.eval.match import environment
from etude.eval.records import (
    AdaptivePairing,
    Code,
    ContainerRuntime,
    Entrant,
    Ladder,
    Panel,
    Qualifying,
    ResourceLimits,
    RoundRobinPairing,
    Submission,
    UvRuntime,
    panel_commitment,
)
from etude.page import render
from etude.reconciler.experiment import read_experiment
from etude.reconciler.report import build_report_page
from etude.storage import DirectoryStorage
from tests.eval.ladder_game import play_ladder_match

_DIGEST_A = "sha256:" + "a" * 64
_DIGEST_B = "sha256:" + "b" * 64
_DIGEST_C = "sha256:" + "c" * 64


def _entrant(author: str, name: str, digest_val: str, *, skill: int, latency_ms: float) -> Entrant:
    return Entrant(
        author=author,
        name=name,
        release="v1",
        runtime=ContainerRuntime(image=f"ghcr.io/{author}/{name}", digest=digest_val),
        config={"skill": skill, "latency_ms": latency_ms},
        compute_class="raw-gpu",
    )


def test_panel_commitments_and_public_view_strip_held_out_seeds() -> None:
    secret_cfg: dict[str, JsonValue] = {"pool": "tla-held-out-v1", "decks": 400}
    secret_seed = 987654
    commitment = panel_commitment(secret_cfg, secret_seed)

    public_panel = Panel(
        name="public",
        visibility="public",
        config={"pool": "tla-dev"},
        base_seed=7,
        games_per_pair=4,
    )
    standing_panel = Panel(
        name="standing",
        visibility="semi_private",
        config=secret_cfg,
        base_seed=secret_seed,
        games_per_pair=16,
        publish_replays=2,
    )
    assert standing_panel.config_sha256 == commitment

    ladder = Ladder(
        name="tla-s0",
        environment=environment("tla-limited"),
        anchors=(Code(name="heuristic", config={"skill": 5}),),
        anchor_origin=("heuristic", 1000.0),
        qualifying=Qualifying(opponents=(Code(name="heuristic", config={"skill": 5}),), games=4),
        panels=(public_panel, standing_panel),
    )

    public_ladder = ladder.public_view()
    assert public_ladder.panel("public").config == {"pool": "tla-dev"}
    assert public_ladder.panel("standing").config is None
    assert public_ladder.panel("standing").base_seed is None
    assert public_ladder.panel("standing").config_sha256 == commitment

    # Host must supply matching config/seed for a stripped held-out panel.
    with pytest.raises(EtudeError) as missing_err:
        public_ladder.matches((), panel="standing")
    assert missing_err.value.code == "held_out_panel_config_required"

    with pytest.raises(EtudeError) as mismatch_err:
        public_ladder.matches(
            (), panel="standing", panel_config={"pool": "tampered"}, panel_base_seed=secret_seed
        )
    assert mismatch_err.value.code == "panel_commitment_mismatch"

    # Matching host config verifies cleanly against the public commitment.
    matches = public_ladder.matches(
        (_entrant("ryan", "jace", _DIGEST_A, skill=7, latency_ms=25.0),),
        panel="standing",
        panel_config=secret_cfg,
        panel_base_seed=secret_seed,
    )
    assert len(matches) == 16


def test_bradley_terry_ranks_correctly_computes_cis_and_rejects_unscored() -> None:
    outcomes: list[MatchOutcome] = []
    # strong beats anchor 16-4; anchor beats weak 16-4; strong beats weak 19-1.
    for i in range(20):
        outcomes.append(
            MatchOutcome(
                match_key=f"sa-{i}",
                seat_a="strong",
                seat_b="anchor",
                score_a=1.0 if i < 16 else 0.0,
                block=f"deal-sa-{i}",
                efficiency_a=35.0,
                efficiency_b=4.0,
                replay_digest=f"rep-sa-{i}" if i < 2 else None,
            )
        )
        outcomes.append(
            MatchOutcome(
                match_key=f"aw-{i}",
                seat_a="anchor",
                seat_b="weak",
                score_a=1.0 if i < 16 else 0.0,
                block=f"deal-aw-{i}",
                efficiency_a=4.0,
                efficiency_b=120.0,
            )
        )
        outcomes.append(
            MatchOutcome(
                match_key=f"sw-{i}",
                seat_a="strong",
                seat_b="weak",
                score_a=1.0 if i < 19 else 0.0,
                block=f"deal-sw-{i}",
                efficiency_a=35.0,
                efficiency_b=120.0,
            )
        )

    table = fit_bradley_terry(
        outcomes,
        anchor="anchor",
        origin=1000.0,
        seat_aware=False,
        bootstrap_replicates=200,
        seed=42,
    )
    order = [row.player for row in table.standings]
    assert order == ["strong", "anchor", "weak"]
    by_player = {row.player: row for row in table.standings}
    assert by_player["anchor"].rating == pytest.approx(1000.0)
    assert by_player["anchor"].low == pytest.approx(1000.0)
    assert by_player["anchor"].high == pytest.approx(1000.0)
    assert by_player["strong"].rating > 1150.0
    assert by_player["strong"].low <= by_player["strong"].rating <= by_player["strong"].high
    assert by_player["weak"].rating < 850.0
    assert by_player["strong"].anchor_win_rate == pytest.approx(0.8)
    assert by_player["strong"].efficiency == pytest.approx(35.0)

    sa_cell = next(c for c in table.matchups if c.player_a == "strong" and c.player_b == "anchor")
    assert sa_cell.score_a == pytest.approx(0.8)
    assert sa_cell.replays == ("rep-sa-0", "rep-sa-1")

    # Unscored failures must reject the cohort rather than being silently dropped.
    with pytest.raises(EtudeError) as err:
        fit_bradley_terry(
            [
                *outcomes,
                MatchOutcome(match_key="fail-0", seat_a="strong", seat_b="weak", score_a=None),
            ],
            anchor="anchor",
        )
    assert err.value.code == "unscored_outcomes_reject_cohort"


def test_adaptive_pairing_calibrates_anchors_first_then_targets_neighbors() -> None:
    anchor = Code(name="heuristic", config={"skill": 5})
    e_a = _entrant("jack", "manabot", _DIGEST_A, skill=8, latency_ms=30.0)
    e_b = _entrant("ryan", "jace", _DIGEST_B, skill=8, latency_ms=25.0)
    e_c = _entrant("alex", "rookie", _DIGEST_C, skill=2, latency_ms=10.0)

    ladder = Ladder(
        name="adaptive-s0",
        environment=environment("adaptive-test"),
        anchors=(anchor,),
        anchor_origin=("heuristic", 1000.0),
        qualifying=Qualifying(opponents=(anchor,), games=2),
        panels=(
            Panel(name="standing", visibility="public", config={}, base_seed=0, games_per_pair=6),
        ),
        pairing=AdaptivePairing(
            anchor_games=2,
            target_ci_width=15.0,
            max_opponents=3,
            min_games_per_pair=2,
        ),
    )

    # First wave schedules anchor calibration matches before entrant-vs-entrant pairs.
    first_wave = plan_ladder(ladder, [e_a, e_b, e_c], [], max_matches=6)
    assert len(first_wave) == 6
    assert all(anchor.key in {p.key for p in match.players} for match in first_wave)

    # Simulate anchor outcomes: e_a & e_b tie-ish (strong), e_c loses badly (weak).
    played: list[MatchOutcome] = []
    for match in first_wave:
        pa, pb = match.players[0].key, match.players[1].key
        if e_c.key in (pa, pb):
            score_a = 0.0 if pa == e_c.key else 1.0
        else:
            score_a = 1.0 if pa != anchor.key else 0.0
        played.append(MatchOutcome(match_key=match.key, seat_a=pa, seat_b=pb, score_a=score_a))

    # Next wave reuses all 6 played match keys and prioritizes overlapping strong neighbors (e_a vs e_b).
    next_wave = plan_ladder(ladder, [e_a, e_b, e_c], played, max_matches=2)
    assert len(next_wave) == 2
    assert all(match.key not in {o.match_key for o in played} for match in next_wave)
    assert {p.key for p in next_wave[0].players} == {e_a.key, e_b.key}


def test_drain_ladder_qualifies_rates_and_renders_leaderboard_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    anchor = Code(name="heuristic", config={"skill": 5, "latency_ms": 4.0})
    strong = _entrant("jack", "manabot", _DIGEST_A, skill=9, latency_ms=32.0)
    weak = _entrant("bot", "broken", _DIGEST_B, skill=1, latency_ms=10.0)
    rival = _entrant("ryan", "jace", _DIGEST_C, skill=7, latency_ms=24.0)

    ladder = Ladder(
        name="magic-s0",
        environment=environment("ladder-game"),
        anchors=(anchor,),
        anchor_origin=("heuristic", 1000.0),
        qualifying=Qualifying(
            opponents=(anchor,),
            config={"mode": "qual"},
            base_seed=1,
            games=4,
            limits=ResourceLimits(max_decision_seconds=2.0),
            min_score=0.4,
        ),
        panels=(
            Panel(
                name="standing",
                visibility="public",
                config={"mode": "standing"},
                base_seed=10,
                games_per_pair=4,
            ),
        ),
        pairing=RoundRobinPairing(),
    )
    now = datetime(2026, 12, 5, tzinfo=UTC)
    submissions = (
        Submission(
            id="sub-1", ladder=ladder.name, entrant=strong, submitted_by="jack", submitted_at=now
        ),
        Submission(
            id="sub-2", ladder=ladder.name, entrant=weak, submitted_by="bot", submitted_at=now
        ),
        Submission(
            id="sub-3", ladder=ladder.name, entrant=rival, submitted_by="ryan", submitted_at=now
        ),
    )

    runs_dir = tmp_path / "runs"
    drain = drain_ladder(
        ladder,
        submissions,
        play_ladder_match,
        experiment="magic-open",
        directory=runs_dir,
        efficiency_column="decision_ms",
        workers=1,
    )

    by_sub = {r.submission_id: r for r in drain.receipts}
    assert by_sub["sub-1"].passed is True
    assert by_sub["sub-2"].passed is False
    assert "below floor" in (by_sub["sub-2"].reason or "")
    assert by_sub["sub-3"].passed is True
    assert drain.standings is not None
    # Only anchor + admitted entrants (strong, rival) are rated on the standing ladder.
    names = [row.name for row in drain.standings.standings]
    assert names == ["jack/manabot:v1", "ryan/jace:v1", "heuristic"]
    assert drain.standings.standings[0].rating > drain.standings.standings[1].rating
    assert drain.standings.standings[1].rating > drain.standings.standings[2].rating

    # Re-draining reuses 100% of already-played matches.
    admitted_subs = tuple(
        s.model_copy(update={"status": "admitted"}) for s in submissions if by_sub[s.id].passed
    )
    second = drain_ladder(
        ladder,
        admitted_subs,
        play_ladder_match,
        experiment="magic-open",
        directory=runs_dir,
        efficiency_column="decision_ms",
        workers=1,
    )
    assert second.played == 0

    # Render a full Report with a Leaderboard panel via etude.page.build & render.
    exp_file = tmp_path / "magic-open.py"
    exp_file.write_text(
        """
from etude.report import BradleyTerry, Leaderboard, Report, Score

def report() -> Report:
    return Report(
        score=Score(table="scores", value="won", reference=0.5),
        evals=(
            Leaderboard(
                tournament="magic-s0",
                title="Season 0",
                rating=BradleyTerry(anchor="heuristic", origin=1000.0, bootstrap_replicates=100),
                efficiency_column="decision_ms",
                efficiency_label="ms / decision",
            ),
        ),
    )
""".strip()
        + "\n"
    )
    page = build_report_page(DirectoryStorage(runs_dir), read_experiment(exp_file))
    assert "0" in page.leaderboards
    html = render(page)
    assert "Season 0" in html
    assert "jack/manabot:v1" in html or "manabot" in html

    # Verify CLI `etude ladder standings` and `etude entrant verify`.
    code = cli_main(
        [
            "ladder",
            "standings",
            "magic-open",
            "--anchor",
            "heuristic",
            "--source",
            str(runs_dir),
            "--efficiency",
            "decision_ms",
            "--format",
            "json",
        ]
    )
    assert code == 0
    cli_board = json.loads(capsys.readouterr().out)
    assert len(cli_board["standings"]) >= 3

    manifest_path = tmp_path / "entrant.json"
    manifest_path.write_text(strong.model_dump_json())
    verify_code = cli_main(["entrant", "verify", str(manifest_path), "--format", "json"])
    assert verify_code == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["key"] == strong.key
    assert verified["label"] == "jack/manabot:v1"
    # Verify UvRuntime entrant manifest also validates via CLI.
    uv_entrant = Entrant(
        author="jack",
        name="uv-bot",
        release="v2",
        runtime=UvRuntime(
            source="https://github.com/loopflowstudio/manabot.git",
            revision="abc123",
            entrypoint="manabot:serve",
            lock_sha256=hashlib.sha256(b"lock").hexdigest(),
        ),
    )
    uv_path = tmp_path / "uv_entrant.json"
    uv_path.write_text(uv_entrant.model_dump_json())
    assert cli_main(["entrant", "verify", str(uv_path)]) == 0
    assert uv_entrant.label in capsys.readouterr().out
