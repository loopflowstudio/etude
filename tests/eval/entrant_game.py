"""Importable eval game fixture for testing isolated `Entrant` matches through `evaluating`."""

from __future__ import annotations

import json
import os
from collections.abc import Sequence

from etude.eval.records import Entrant, Match, player_entrants
from etude.eval.result import Emit, Tables
from etude.eval.sandbox import ResourceLimits, open_entrants


def play_entrant_batch(matches: Sequence[Match], emit: Emit) -> None:
    """Run a homogeneous batch of two-entrant matches over isolated `EntrantChannel`s."""
    entrants = [
        entrant
        for match in matches
        for player in match.players
        for entrant in player_entrants(player)
    ]
    limits = ResourceLimits(max_decision_seconds=5.0, startup_seconds=15.0)
    hf_endpoint = os.environ.get("TEST_HF_ENDPOINT")
    with open_entrants(entrants, limits=limits, hf_endpoint=hf_endpoint) as channels:
        for match in matches:
            seat_a, seat_b = match.players
            assert isinstance(seat_a, Entrant) and isinstance(seat_b, Entrant)
            payload = json.dumps({"seed": match.seed}).encode()
            reply_a = json.loads(channels[seat_a.key].request(payload))
            reply_b = json.loads(channels[seat_b.key].request(payload))
            score_a = float(reply_a["bid"])
            score_b = float(reply_b["bid"])
            won_a = 1.0 if score_a > score_b else (0.5 if score_a == score_b else 0.0)
            tables: Tables = {
                "scores": [
                    {
                        "seat": 0,
                        "won": won_a,
                        "bid": score_a,
                        "leaked_secret": bool(reply_a["leaked_secret"]),
                    },
                    {
                        "seat": 1,
                        "won": 1.0 - won_a,
                        "bid": score_b,
                        "leaked_secret": bool(reply_b["leaked_secret"]),
                    },
                ]
            }
            emit(match, tables)
