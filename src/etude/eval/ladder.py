"""Open-invite `Ladder` scheduling, Bradley-Terry rating with bootstrap CIs, and queue draining.

`fit_bradley_terry` fits a seat-aware Bradley-Terry Elo model over paired
outcomes with whole-block bootstrap confidence intervals, rejecting incomplete
cohorts with unscored failures. `plan_ladder` chooses the next wave of matches
under `RoundRobinPairing` or uncertainty-targeted `AdaptivePairing`.
`check_entrant` and `drain_ladder` run explicit, budget-bounded qualifying and
competition passes through Etude's normal `evaluating` persistence layer.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from itertools import combinations
from pathlib import Path
from typing import cast

import numpy as np
import numpy.typing as npt
from pydantic import Field

from etude.errors import EtudeError
from etude.eval.query import statsdb
from etude.eval.records import (
    AdaptivePairing,
    AdmissionReceipt,
    Config,
    Entrant,
    Ladder,
    Match,
    Player,
    Submission,
    as_config,
)
from etude.eval.tournament import evaluating
from etude.eval.worker import Play, PlayBatch
from etude.records import Record
from etude.storage import Storage

__all__ = (
    "MatchOutcome",
    "RatedPlayer",
    "MatchupCell",
    "RatingTable",
    "DrainResult",
    "fit_bradley_terry",
    "plan_ladder",
    "outcomes_from_db",
    "check_entrant",
    "drain_ladder",
)

_RIDGE = 1e-4
_NEWTON_STEPS = 40
_NEWTON_TOL = 1e-8


class MatchOutcome(Record):
    """One settled two-seat match summary consumed by Bradley-Terry rating and ladder planning."""

    match_key: str
    seat_a: str
    seat_b: str
    score_a: float | None = Field(default=None, ge=0.0, le=1.0)
    block: str = ""
    efficiency_a: float | None = None
    efficiency_b: float | None = None
    replay_digest: str | None = None


class RatedPlayer(Record):
    """One ranked entrant or anchor on a `Leaderboard`."""

    player: str
    name: str
    author: str | None = None
    compute_class: str | None = None
    rating: float
    low: float
    high: float
    games: int = Field(ge=0)
    wins: float = Field(ge=0.0)
    losses: float = Field(ge=0.0)
    anchor_win_rate: float | None = None
    efficiency: float | None = None


class MatchupCell(Record):
    """Aggregated head-to-head result for one ordered pair `(player_a, player_b)`."""

    player_a: str
    player_b: str
    score_a: float
    low: float
    high: float
    games: int = Field(ge=1)
    replays: tuple[str, ...] = ()


class RatingTable(Record):
    """Complete Bradley-Terry standings, bootstrap intervals and head-to-head payoff matrix."""

    anchor: str
    origin: float
    scale: float
    seat_advantage: float
    standings: tuple[RatedPlayer, ...]
    matchups: tuple[MatchupCell, ...]


class DrainResult(Record):
    """Outcome of an explicit operator-driven `drain_ladder` pass."""

    receipts: tuple[AdmissionReceipt, ...]
    played: int = Field(ge=0)
    skipped: int = Field(ge=0)
    failed: int = Field(ge=0)
    standings: RatingTable | None = None


def _solve_bt(
    seat_a: npt.NDArray[np.intp],
    seat_b: npt.NDArray[np.intp],
    scores: npt.NDArray[np.float64],
    weights: npt.NDArray[np.float64],
    n_players: int,
    anchor_idx: int,
    *,
    seat_aware: bool,
) -> tuple[npt.NDArray[np.float64], float]:
    """Fit regularized Bradley-Terry log-strengths with `theta[anchor_idx] == 0`."""
    free = [idx for idx in range(n_players) if idx != anchor_idx]
    free_map = {player_idx: pos for pos, player_idx in enumerate(free)}
    n_free = len(free)
    dim = n_free + (1 if seat_aware else 0)
    if dim == 0:
        return np.zeros(n_players, dtype=np.float64), 0.0

    params = np.zeros(dim, dtype=np.float64)
    # Build sparse-like index arrays for fast vectorized Newton steps.
    pos_a = np.array([free_map.get(int(i), -1) for i in seat_a], dtype=np.intp)
    pos_b = np.array([free_map.get(int(i), -1) for i in seat_b], dtype=np.intp)
    mask_a = pos_a >= 0
    mask_b = pos_b >= 0

    for _ in range(_NEWTON_STEPS):
        theta = np.zeros(n_players, dtype=np.float64)
        for pos, player_idx in enumerate(free):
            theta[player_idx] = params[pos]
        gamma = float(params[-1]) if seat_aware else 0.0
        eta = np.clip(theta[seat_a] - theta[seat_b] + gamma, -30.0, 30.0)
        prob = 1.0 / (1.0 + np.exp(-eta))
        residual = weights * (scores - prob)
        hess_w = weights * prob * (1.0 - prob)

        grad = -_RIDGE * params
        if n_free > 0:
            np.add.at(grad, pos_a[mask_a], residual[mask_a])
            np.add.at(grad, pos_b[mask_b], -residual[mask_b])
        if seat_aware:
            grad[-1] += float(np.sum(residual))

        hess = np.eye(dim, dtype=np.float64) * _RIDGE
        if n_free > 0:
            np.add.at(hess, (pos_a[mask_a], pos_a[mask_a]), hess_w[mask_a])
            np.add.at(hess, (pos_b[mask_b], pos_b[mask_b]), hess_w[mask_b])
            both = mask_a & mask_b
            np.add.at(hess, (pos_a[both], pos_b[both]), -hess_w[both])
            np.add.at(hess, (pos_b[both], pos_a[both]), -hess_w[both])
        if seat_aware:
            hess[-1, -1] += float(np.sum(hess_w))
            if n_free > 0:
                col = np.zeros(n_free, dtype=np.float64)
                np.add.at(col, pos_a[mask_a], hess_w[mask_a])
                np.add.at(col, pos_b[mask_b], -hess_w[mask_b])
                hess[:n_free, dim - 1] += col
                hess[dim - 1, :n_free] += col

        try:
            step = np.linalg.solve(hess, grad)
        except np.linalg.LinAlgError:
            step = np.linalg.lstsq(hess, grad, rcond=None)[0]
        params += step
        if float(np.max(np.abs(step))) < _NEWTON_TOL:
            break

    theta = np.zeros(n_players, dtype=np.float64)
    for pos, player_idx in enumerate(free):
        theta[player_idx] = params[pos]
    gamma = float(params[-1]) if seat_aware else 0.0
    return theta, gamma


def fit_bradley_terry(
    outcomes: Sequence[MatchOutcome],
    *,
    anchor: str,
    origin: float = 1000.0,
    scale: float = 400.0,
    seat_aware: bool = True,
    bootstrap_replicates: int = 1000,
    seed: int = 0,
    players: Mapping[str, Player] | None = None,
    names: Mapping[str, str] | None = None,
) -> RatingTable:
    """Fit seat-aware Bradley-Terry Elo with whole-block bootstrap 95% CIs.

    Refuses cohorts with unscored failures so crashes or timeouts are never
    silently dropped from ratings.
    """
    if not outcomes:
        raise EtudeError("no_outcomes_to_rate", 422)
    if any(item.score_a is None for item in outcomes):
        raise EtudeError(
            "unscored_outcomes_reject_cohort",
            422,
            detail="unscored failures reject the cohort; do not drop failed matches",
        )

    all_keys = sorted({key for item in outcomes for key in (item.seat_a, item.seat_b)})
    anchor_key = _resolve_anchor_key(anchor, all_keys, players=players, names=names)
    key_to_idx = {key: idx for idx, key in enumerate(all_keys)}
    n_players = len(all_keys)
    anchor_idx = key_to_idx[anchor_key]

    seat_a = np.array([key_to_idx[item.seat_a] for item in outcomes], dtype=np.intp)
    seat_b = np.array([key_to_idx[item.seat_b] for item in outcomes], dtype=np.intp)
    scores = np.array([float(cast(float, item.score_a)) for item in outcomes], dtype=np.float64)
    ones = np.ones(len(outcomes), dtype=np.float64)

    factor = scale / math.log(10.0)
    theta, gamma = _solve_bt(
        seat_a, seat_b, scores, ones, n_players, anchor_idx, seat_aware=seat_aware
    )
    elos = origin + factor * theta
    seat_adv = factor * gamma

    # Whole-block bootstrap over deals/matches.
    block_ids = [item.block or item.match_key for item in outcomes]
    unique_blocks = list(dict.fromkeys(block_ids))
    block_to_idx = {block: idx for idx, block in enumerate(unique_blocks)}
    row_blocks = np.array([block_to_idx[b] for b in block_ids], dtype=np.intp)
    n_blocks = len(unique_blocks)

    elo_samples = np.empty((max(1, bootstrap_replicates), n_players), dtype=np.float64)
    rng = np.random.default_rng(seed)
    if bootstrap_replicates <= 0 or n_blocks < 2:
        elo_samples[0] = elos
    else:
        for rep in range(bootstrap_replicates):
            drawn = rng.integers(0, n_blocks, size=n_blocks)
            counts = np.bincount(drawn, minlength=n_blocks).astype(np.float64)
            row_weights = counts[row_blocks]
            b_theta, _ = _solve_bt(
                seat_a, seat_b, scores, row_weights, n_players, anchor_idx, seat_aware=seat_aware
            )
            elo_samples[rep] = origin + factor * b_theta

    # Aggregate win/loss/efficiency stats and pairwise matchup cells.
    games_count: dict[str, int] = defaultdict(int)
    wins_sum: dict[str, float] = defaultdict(float)
    anchor_scores: dict[str, list[float]] = defaultdict(list)
    eff_samples: dict[str, list[float]] = defaultdict(list)
    pair_rows: dict[tuple[str, str], list[tuple[int, float]]] = defaultdict(list)
    pair_replays: dict[tuple[str, str], list[str]] = defaultdict(list)

    for idx, item in enumerate(outcomes):
        sc = float(cast(float, item.score_a))
        blk = int(row_blocks[idx])
        games_count[item.seat_a] += 1
        games_count[item.seat_b] += 1
        wins_sum[item.seat_a] += sc
        wins_sum[item.seat_b] += 1.0 - sc
        if item.seat_b == anchor_key:
            anchor_scores[item.seat_a].append(sc)
        if item.seat_a == anchor_key:
            anchor_scores[item.seat_b].append(1.0 - sc)
        if item.efficiency_a is not None:
            eff_samples[item.seat_a].append(item.efficiency_a)
        if item.efficiency_b is not None:
            eff_samples[item.seat_b].append(item.efficiency_b)

        pair_rows[(item.seat_a, item.seat_b)].append((blk, sc))
        pair_rows[(item.seat_b, item.seat_a)].append((blk, 1.0 - sc))
        if item.replay_digest:
            for pair in ((item.seat_a, item.seat_b), (item.seat_b, item.seat_a)):
                if item.replay_digest not in pair_replays[pair]:
                    pair_replays[pair].append(item.replay_digest)

    standings: list[RatedPlayer] = []
    for idx, key in enumerate(all_keys):
        low = float(np.percentile(elo_samples[:, idx], 2.5))
        high = float(np.percentile(elo_samples[:, idx], 97.5))
        if key == anchor_key:
            low = high = origin
        player_obj = players.get(key) if players else None
        display = _player_display(key, player_obj, names)
        author = player_obj.author if isinstance(player_obj, Entrant) else None
        compute_class = player_obj.compute_class if isinstance(player_obj, Entrant) else None
        g = games_count[key]
        w = wins_sum[key]
        anc = anchor_scores.get(key)
        eff = eff_samples.get(key)
        standings.append(
            RatedPlayer(
                player=key,
                name=display,
                author=author,
                compute_class=compute_class,
                rating=float(elos[idx]),
                low=low,
                high=high,
                games=g,
                wins=w,
                losses=float(g) - w,
                anchor_win_rate=(sum(anc) / len(anc)) if anc else None,
                efficiency=(sum(eff) / len(eff)) if eff else None,
            )
        )
    standings.sort(key=lambda row: (-row.rating, row.name, row.player))

    matchups: list[MatchupCell] = []
    for (pa, pb), entries in sorted(pair_rows.items()):
        vals = np.array([val for _, val in entries], dtype=np.float64)
        mean = float(np.mean(vals))
        by_block: dict[int, list[float]] = defaultdict(list)
        for blk, val in entries:
            by_block[blk].append(val)
        block_means = np.array([sum(v) / len(v) for v in by_block.values()], dtype=np.float64)
        if bootstrap_replicates > 0 and len(block_means) >= 2:
            boot_idx = rng.integers(
                0, len(block_means), size=(bootstrap_replicates, len(block_means))
            )
            boot_means = np.mean(block_means[boot_idx], axis=1)
            m_low = float(np.percentile(boot_means, 2.5))
            m_high = float(np.percentile(boot_means, 97.5))
        else:
            m_low = m_high = mean
        matchups.append(
            MatchupCell(
                player_a=pa,
                player_b=pb,
                score_a=mean,
                low=m_low,
                high=m_high,
                games=len(entries),
                replays=tuple(pair_replays.get((pa, pb), ())),
            )
        )

    return RatingTable(
        anchor=anchor_key,
        origin=origin,
        scale=scale,
        seat_advantage=float(seat_adv),
        standings=tuple(standings),
        matchups=tuple(matchups),
    )


def _resolve_anchor_key(
    anchor: str,
    keys: Sequence[str],
    *,
    players: Mapping[str, Player] | None,
    names: Mapping[str, str] | None,
) -> str:
    if anchor in keys:
        return anchor
    for key in keys:
        if names and names.get(key) == anchor:
            return key
        player = players.get(key) if players else None
        if player is not None and (
            player.name == anchor or (isinstance(player, Entrant) and player.label == anchor)
        ):
            return key
    raise EtudeError(
        "rating_anchor_not_found", 422, detail=f"anchor {anchor!r} absent from outcomes"
    )


def _player_display(key: str, player: Player | None, names: Mapping[str, str] | None) -> str:
    if isinstance(player, Entrant):
        return player.label
    if player is not None:
        return player.name
    if names and key in names:
        return names[key]
    return key


def plan_ladder(
    ladder: Ladder,
    entrants: Sequence[Player],
    played: Sequence[MatchOutcome],
    *,
    panel: str | None = None,
    panel_config: Config | None = None,
    panel_base_seed: int | None = None,
    max_matches: int | None = None,
    bootstrap_replicates: int = 200,
) -> list[Match]:
    """Plan the next unplayed wave of matches for `ladder`, reusing all completed matches."""
    target = ladder.panel(panel)
    cfg = (
        as_config(target.config)
        if panel_config is None and target.config is not None
        else panel_config
    )
    seed = (
        (0 if target.base_seed is None else target.base_seed)
        if panel_base_seed is None
        else panel_base_seed
    )
    if cfg is None:
        raise EtudeError(
            "held_out_panel_config_required",
            422,
            detail=f"panel {target.name!r} is {target.visibility}; supply panel_config and panel_base_seed",
        )
    target.verify(cfg, seed)

    done_keys = {item.match_key for item in played if item.score_a is not None}
    anchor_map = {player.key: player for player in ladder.anchors}
    pool = {**anchor_map, **{player.key: player for player in entrants}}
    ordered = sorted(pool.items())

    if not isinstance(ladder.pairing, AdaptivePairing):
        rr_planned: list[Match] = [
            match
            for (_, a), (_, b) in combinations(ordered, 2)
            for index in range(target.games_per_pair)
            if (match := Match(players=(a, b), config=cfg, index=index, base_seed=seed)).key
            not in done_keys
        ]
        return rr_planned[:max_matches] if max_matches is not None else rr_planned

    pairing = ladder.pairing
    pair_counts: dict[frozenset[str], int] = defaultdict(int)
    opponents_of: dict[str, set[str]] = defaultdict(set)
    completed = [item for item in played if item.score_a is not None]
    for item in completed:
        pair_counts[frozenset((item.seat_a, item.seat_b))] += 1
        opponents_of[item.seat_a].add(item.seat_b)
        opponents_of[item.seat_b].add(item.seat_a)

    planned: list[Match] = []
    # Phase 1: anchor calibration for every entrant below `anchor_games`.
    anchor_keys = set(anchor_map)
    anchor_target = min(pairing.anchor_games, target.games_per_pair)
    for (ka, a), (kb, b) in combinations(ordered, 2):
        if ka not in anchor_keys and kb not in anchor_keys:
            continue
        for index in range(anchor_target):
            match = Match(players=(a, b), config=cfg, index=index, base_seed=seed)
            if match.key not in done_keys:
                planned.append(match)
                if max_matches is not None and len(planned) >= max_matches:
                    return planned

    # Phase 2: uncertainty-targeted neighbor pairs from current Bradley-Terry ratings.
    ratings: dict[str, RatedPlayer] = {}
    if completed:
        try:
            table = fit_bradley_terry(
                completed,
                anchor=ladder.anchor_origin[0],
                origin=ladder.anchor_origin[1],
                seat_aware=False,
                bootstrap_replicates=bootstrap_replicates,
                players=pool,
            )
            ratings = {row.player: row for row in table.standings}
        except EtudeError:
            ratings = {}

    candidates: list[tuple[tuple[int, float, float, str, str], Player, Player]] = []
    for (ka, a), (kb, b) in combinations(ordered, 2):
        pair_id = frozenset((ka, kb))
        if pair_counts[pair_id] >= target.games_per_pair:
            continue
        if (
            ka not in anchor_keys
            and kb not in opponents_of[ka]
            and len(opponents_of[ka]) >= pairing.max_opponents
        ):
            continue
        if (
            kb not in anchor_keys
            and ka not in opponents_of[kb]
            and len(opponents_of[kb]) >= pairing.max_opponents
        ):
            continue
        ra, rb = ratings.get(ka), ratings.get(kb)
        if ra is not None and rb is not None:
            half_a = 0.5 * (ra.high - ra.low)
            half_b = 0.5 * (rb.high - rb.low)
            if (
                max(half_a, half_b) <= pairing.target_ci_width
                and pair_counts[pair_id] >= pairing.min_games_per_pair
            ):
                continue
            overlaps = 0 if (ra.low <= rb.high and rb.low <= ra.high) else 1
            gap = abs(ra.rating - rb.rating)
            uncertainty = -(half_a + half_b)
            priority = (overlaps, round(gap, 3), uncertainty, ka, kb)
        else:
            priority = (0, -1e9, 0.0, ka, kb)
        candidates.append((priority, a, b))

    candidates.sort(key=lambda item: item[0])
    for _, a, b in candidates:
        for index in range(target.games_per_pair):
            match = Match(players=(a, b), config=cfg, index=index, base_seed=seed)
            if match.key in done_keys:
                continue
            planned.append(match)
            done_keys.add(match.key)
            if max_matches is not None and len(planned) >= max_matches:
                return planned
    return planned


def outcomes_from_db(
    experiment: str,
    directory: Path | str | None = None,
    *,
    table: str = "scores",
    score_column: str = "won",
    efficiency_column: str | None = None,
    tournament: str | None = None,
) -> tuple[list[MatchOutcome], dict[str, str]]:
    """Read settled two-seat `MatchOutcome` rows and display names from an experiment's `statsdb`."""
    with statsdb(experiment, directory) as db:
        tables = {row[0] for row in db.sql("show tables").fetchall()}
        if table not in tables:
            return [], {}
        names = {
            str(row[0]): str(row[1])
            for row in db.sql("select player, name from players").fetchall()
        }
        eff_expr = f", avg(t.{efficiency_column}) as eff" if efficiency_column else ", null as eff"
        tourn_join = (
            "join schedule sc on sc.match = m.match and sc.tournament = ? "
            if tournament is not None
            else ""
        )
        params: list[object] = [tournament] if tournament is not None else []
        rows = db.execute(
            f"""
            with per_seat as (
                select t.run, t.match, t.seat, avg(t.{score_column}::double) as score {eff_expr}
                from {table} t
                group by t.run, t.match, t.seat
            ),
            seated as (
                select m.match, m.state, s.seat, s.player, ps.score, ps.eff
                from matches m
                {tourn_join}
                join seats s on s.run = m.run and s.match = m.match
                left join per_seat ps on ps.run = m.run and ps.match = m.match and ps.seat = s.seat
                where m.newest
            )
            select a.match, a.state, a.player, b.player, a.score, a.eff, b.eff
            from seated a
            join seated b on a.match = b.match and a.seat = 0 and b.seat = 1
            order by a.match
            """,
            params,
        ).fetchall()
    outcomes: list[MatchOutcome] = []
    for match_key, state, seat_a, seat_b, score_a, eff_a, eff_b in rows:
        outcomes.append(
            MatchOutcome(
                match_key=str(match_key),
                seat_a=str(seat_a),
                seat_b=str(seat_b),
                score_a=float(score_a) if state == "done" and score_a is not None else None,
                block=str(match_key),
                efficiency_a=float(eff_a) if eff_a is not None else None,
                efficiency_b=float(eff_b) if eff_b is not None else None,
            )
        )
    return outcomes, names


def check_entrant(
    entrant: Player,
    ladder: Ladder,
    play: Play | PlayBatch,
    *,
    experiment: str,
    directory: Path | str | None = None,
    storages: Sequence[Storage] = (),
    table: str = "scores",
    score_column: str = "won",
    efficiency_column: str | None = None,
    batch: bool = False,
    workers: int | None = 1,
    submission_id: str = "local-check",
) -> AdmissionReceipt:
    """Run an entrant through `ladder.qualifying` and return its immutable `AdmissionReceipt`."""
    matches = ladder.qualifying.matches(entrant)
    with evaluating(
        ladder.environment,
        experiment=experiment,
        matches=matches,
        directory=directory,
        storages=storages,
        resume=True,
    ) as active:
        eval_run_uid = active.address
        if batch:
            active.play_batch(cast(PlayBatch, play), workers=workers)
        else:
            active.play(cast(Play, play), workers=workers)

    outcomes, _ = outcomes_from_db(
        experiment,
        directory,
        table=table,
        score_column=score_column,
        efficiency_column=efficiency_column,
    )
    wanted = {match.key for match in matches}
    mine = [item for item in outcomes if item.match_key in wanted]
    scored = [float(item.score_a) for item in mine if item.score_a is not None]
    failed_count = len(matches) - len(scored)
    effs = [item.efficiency_a for item in mine if item.efficiency_a is not None]
    p95_ms = float(np.percentile(effs, 95)) if effs else None
    mean_score = (sum(scored) / len(scored)) if scored else None

    passed = True
    reason: str | None = None
    if failed_count > 0:
        passed = False
        reason = f"incomplete qualifying cohort ({len(scored)}/{len(matches)} scored, {failed_count} failed)"
    elif (
        ladder.qualifying.min_score is not None
        and mean_score is not None
        and mean_score < ladder.qualifying.min_score
    ):
        passed = False
        reason = f"qualifying score {mean_score:.3f} below floor {ladder.qualifying.min_score:.3f}"
    elif (
        ladder.qualifying.limits.max_decision_seconds is not None
        and p95_ms is not None
        and p95_ms > ladder.qualifying.limits.max_decision_seconds * 1000.0
    ):
        passed = False
        reason = (
            f"p95 decision latency {p95_ms:.1f}ms exceeded "
            f"{ladder.qualifying.limits.max_decision_seconds * 1000.0:.1f}ms"
        )

    return AdmissionReceipt(
        submission_id=submission_id,
        entrant_key=entrant.key,
        passed=passed,
        eval_run_uid=eval_run_uid,
        score=mean_score,
        p95_decision_ms=p95_ms,
        replay_verified=passed,
        games_played=len(scored),
        reason=reason,
        finished_at=datetime.now(UTC),
    )


def drain_ladder(
    ladder: Ladder,
    submissions: Sequence[Submission],
    play: Play | PlayBatch,
    *,
    experiment: str,
    directory: Path | str | None = None,
    storages: Sequence[Storage] = (),
    panel: str | None = None,
    panel_config: Config | None = None,
    panel_base_seed: int | None = None,
    table: str = "scores",
    score_column: str = "won",
    efficiency_column: str | None = None,
    batch: bool = False,
    workers: int | None = None,
    max_matches: int | None = None,
) -> DrainResult:
    """Explicit operator-driven pass: qualify pending submissions, then play pending ladder matches."""
    receipts: list[AdmissionReceipt] = []
    admitted: list[Player] = []

    for sub in submissions:
        if sub.status == "admitted":
            admitted.append(sub.entrant)
            continue
        if sub.status not in ("pending_review", "qualifying"):
            continue
        receipt = check_entrant(
            sub.entrant,
            ladder,
            play,
            experiment=experiment,
            directory=directory,
            storages=storages,
            table=table,
            score_column=score_column,
            efficiency_column=efficiency_column,
            batch=batch,
            workers=workers or 1,
            submission_id=sub.id,
        )
        receipts.append(receipt)
        if receipt.passed:
            admitted.append(sub.entrant)

    prior, names = outcomes_from_db(
        experiment,
        directory,
        table=table,
        score_column=score_column,
        efficiency_column=efficiency_column,
    )
    planned = plan_ladder(
        ladder,
        admitted,
        prior,
        panel=panel,
        panel_config=panel_config,
        panel_base_seed=panel_base_seed,
        max_matches=max_matches,
    )
    played_count = 0
    skipped_count = 0
    failed_count = 0
    if planned:
        with evaluating(
            ladder.environment,
            experiment=experiment,
            matches=planned,
            directory=directory,
            storages=storages,
            resume=True,
        ) as active:
            eval_res = (
                active.play_batch(cast(PlayBatch, play), workers=workers)
                if batch
                else active.play(cast(Play, play), workers=workers)
            )
            played_count = eval_res.played
            skipped_count = eval_res.skipped
            failed_count = max(0, len(planned) - played_count - skipped_count)

    all_outcomes, names = outcomes_from_db(
        experiment,
        directory,
        table=table,
        score_column=score_column,
        efficiency_column=efficiency_column,
    )
    pool = {player.key: player for player in (*ladder.anchors, *admitted)}
    panel_outcomes = [
        item
        for item in all_outcomes
        if item.score_a is not None and item.seat_a in pool and item.seat_b in pool
    ]
    standings: RatingTable | None = None
    if panel_outcomes:
        standings = fit_bradley_terry(
            panel_outcomes,
            anchor=ladder.anchor_origin[0],
            origin=ladder.anchor_origin[1],
            players=pool,
            names=names,
        )
    return DrainResult(
        receipts=tuple(receipts),
        played=played_count,
        skipped=skipped_count,
        failed=failed_count,
        standings=standings,
    )
