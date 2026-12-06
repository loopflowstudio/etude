"""Importable game fixture for testing `Ladder` qualifying, draining and rating."""

from __future__ import annotations

from random import Random

from etude.eval.records import Match
from etude.eval.result import Tables


def play_ladder_match(match: Match) -> Tables:
    """Deterministic noisy skill duel returning win scores and decision latency."""
    rng = Random(match.seed)
    skill_a = float(match.players[0].config.get("skill", 5))  # type: ignore[arg-type]
    skill_b = float(match.players[1].config.get("skill", 5))  # type: ignore[arg-type]
    lat_a = float(match.players[0].config.get("latency_ms", 10.0))  # type: ignore[arg-type]
    lat_b = float(match.players[1].config.get("latency_ms", 10.0))  # type: ignore[arg-type]
    # Probabilistic edge based on skill gap, deterministic for match.seed.
    diff = skill_a - skill_b
    prob_a = 1.0 / (1.0 + 10.0 ** (-diff / 4.0))
    won_a = 1.0 if rng.random() < prob_a else 0.0
    return {
        "scores": [
            {"seat": 0, "won": won_a, "decision_ms": lat_a},
            {"seat": 1, "won": 1.0 - won_a, "decision_ms": lat_b},
        ]
    }
