"""Project report panels and charts from stored runs and captured declarations."""

from __future__ import annotations

import json
import re
import sys
from functools import partial
from pathlib import Path

import pytest

from etude.cli import main
from etude.page import (
    MAX_OTHER_METRICS,
    Drawn,
    PanelSelection,
    Point,
    build_page,
    render,
    run_chart_data,
    run_metrics_selection,
)
from etude.reconciler.experiment import read_experiment
from etude.reconciler.report import build_report_page
from etude.records import Clock
from etude.report import (
    Anchors,
    Curve,
    Flame,
    Matches,
    Matrix,
    Ranking,
    Report,
    Score,
    Series,
)
from etude.run import RunListing, sync
from etude.s3 import BucketProvider, open_bucket
from etude.storage import DirectoryStorage, storage_from_uri
from etude.train.read import read, read_all, read_located
from tests.experiments import experiment_file
from tests.run.storage import MeasuredStorage, MemoryBucket
from tests.train.tracking import open_run

LAB = """
from etude.report import Matrix, Report, Score


def train(config: object) -> None: ...


def report() -> Report:
    return Report(
        score=Score(table="plays", value="won", reference=0.5),
        evals=(Matrix(rows="opponent_deck", columns="deck"),),
        baseline="uniform",
    )
"""


@pytest.fixture(autouse=True)
def _restore_imports(monkeypatch: pytest.MonkeyPatch) -> None:
    # Running an experiment file puts its folder on the import path.
    monkeypatch.setattr(sys, "path", list(sys.path))


def trained(runs: Path, experiment: str, run: str) -> None:
    with open_run(
        experiment=experiment,
        run=run,
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=runs,
    ):
        pass


def test_file_selects_the_experiment_and_its_authored_panels(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    trained(runs, "lab", "a")
    trained(runs, "other", "b")
    page = build_report_page(
        DirectoryStorage(runs),
        read_experiment(experiment_file(tmp_path / "experiments", "lab", LAB)),
    )
    assert (page.experiment, page.origin, page.notes) == ("lab", "lab.py:report", ())
    assert page.report.evals == (Matrix(rows="opponent_deck", columns="deck"),)
    assert [run.name for run in page.training.runs] == ["a"]


def test_checkpoints_with_no_etude_clock_are_named_with_the_reason(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    run = open_run(
        experiment="lab",
        run="a",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=runs,
    )
    run.checkpoint("s3://models/10.pt", updates=10)
    run.finish(timeout=30)
    file = experiment_file(tmp_path / "experiments", "lab", LAB)
    assert build_report_page(DirectoryStorage(runs), read_experiment(file)).notes == ()
    # As an older client saved it, copied without its attempt records.
    for path in (runs / "lab/a/checkpoints").glob("*.json"):
        record = json.loads(path.read_text())
        record["at"] = {"updates": record["at"]["updates"]}
        path.write_text(json.dumps(record))
    for path in (runs / "lab/a/metrics").glob("*.json"):
        path.unlink()
    (note,) = build_report_page(DirectoryStorage(runs), read_experiment(file)).notes
    assert "No running_hours or hours_since_start for some checkpoints of a" in note
    assert "attempt records (metrics/WRITER.json) of a are not in this source" in note


def test_without_a_report_the_page_is_the_default_and_says_so(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    run = open_run(
        experiment="lab",
        run="a",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=runs,
    )
    run.log({"custom/score": 1.0}, updates=1)
    run.finish(timeout=30)
    page = build_report_page(
        DirectoryStorage(runs),
        read_experiment(
            experiment_file(tmp_path, "lab", "def train(config: object) -> None: ...\n")
        ),
    )
    assert page.report == Report(other_metrics=True, ml=()) and page.origin is None
    assert page.notes == ("lab.py defines no report(), so this is the default report.",)
    assert page.report.evals == (Curve(), Anchors())
    assert "custom/score" in page.training.metrics  # nothing declared, so everything is drawn

    declared = "from etude.report import Report\n\ndef report() -> Report:\n    return Report()\n"
    page = build_report_page(
        DirectoryStorage(runs),
        read_experiment(experiment_file(tmp_path / "declared", "lab", declared)),
    )
    assert "custom/score" not in page.training.metrics


def test_an_absent_experiment_names_the_ones_the_source_holds(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    trained(tmp_path / "runs", "lab", "a")
    elsewhere = experiment_file(tmp_path, "elsewhere")
    assert main(["report", str(elsewhere), "--source", str(tmp_path / "runs")]) == 1
    assert "it holds lab" in capsys.readouterr().err


@pytest.mark.parametrize("provider", ["s3", "r2"])
def test_report_exports_bucket_results_to_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: BucketProvider
) -> None:
    monkeypatch.chdir(tmp_path)
    for name in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "R2_ACCOUNT_ID",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
    ):
        monkeypatch.setenv(name, "fixture")
    bucket = MemoryBucket("bucket", "auto" if provider == "r2" else "us-east-1")
    monkeypatch.setattr("etude.storage.open_bucket", partial(open_bucket, send=bucket))
    uri = f"{provider}://bucket/runs"
    runs = tmp_path / "runs"
    trained(runs, "lab", "a")
    assert sync(runs, storages=[storage_from_uri(uri)]) == {}
    listed = bucket.list_pages

    assert main(["report", "--experiment", "lab", "--source", uri]) == 0
    assert "uPlot" in (tmp_path / "reports/lab.html").read_text(encoding="utf-8")
    assert bucket.list_pages - listed == 1


def test_a_report_names_the_eval_columns_its_panels_split_by() -> None:
    report = Report(
        evals=(
            Curve(split="seat", matches=Matches(tag="anchor")),
            Matrix(rows="opponent_deck", columns="deck"),
            Ranking(by="seat"),
        )
    )
    assert report.columns() == ("seat", "opponent_deck", "deck")
    assert "rl/entropy" in Report().keys()


REPORTED = "from etude.report import Report\n\n\ndef report() -> Report:\n    return Report()\n"


def test_a_page_carries_its_charts_and_needs_no_network(tmp_path: Path) -> None:
    trained(tmp_path / "runs", "lab", "a")
    definition = read_experiment(experiment_file(tmp_path, "lab", REPORTED))
    html = render(build_report_page(DirectoryStorage(tmp_path / "runs"), definition))
    assert "uPlot" in html and "<script src" not in html and "<link" not in html


def test_a_panels_matches_are_a_seating_or_a_tag_of_a_tournament_never_both() -> None:
    assert Curve(matches=Matches(tournament="ladder", tag="anchor")).matches is not None
    with pytest.raises(ValueError, match="matches_name_a_seating_or_a_tag_not_both"):
        Matches(seating="vs heuristic", tag="anchor")


def test_an_absent_experiments_error_names_the_source_as_it_was_given(tmp_path: Path) -> None:
    trained(tmp_path / "runs", "lab", "a")
    given = re.escape(f"no runs of 'fresh' in {tmp_path / 'runs'};")
    with pytest.raises(ValueError, match=given):
        build_page("fresh", None, DirectoryStorage(tmp_path / "runs"))


def test_planned_marker_uses_the_current_continuation_not_an_older_overrun(
    tmp_path: Path,
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path, "lab", REPORTED)
    with open_run(
        experiment="lab",
        run="a",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=runs,
    ) as run:
        run.log({"rl/loss": 1.0}, updates=1500)
    with open_run(
        resume=True,
        experiment="lab",
        run="a",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=runs,
    ) as run:
        run.log({"rl/loss": 0.5}, updates=1200)
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert page.training.runs[0].at["updates"] == 1200
    with open_run(
        resume=True,
        experiment="lab",
        run="a",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=runs,
    ):
        pass
    assert (
        build_report_page(DirectoryStorage(runs), read_experiment(file))
        .training.runs[0]
        .at["updates"]
        == 1200
    )


def test_report_experiment_override_selects_runs_and_names_the_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    source = tmp_path / "runs"
    file = tmp_path / "coin.py"
    file.write_text(
        "from etude.report import Report\ndef report():\n    return Report(other_metrics=True)\n"
    )
    for name, score in (("coin", 1), ("wide", 9)):
        with open_run(experiment=name, run=name, directory=source) as run:
            run.log({"score": score}, updates=1)
    assert main(["report", str(file), "--experiment", "wide", "--source", str(source)]) == 0
    assert capsys.readouterr().out.strip() == str(source / "reports/wide.html")
    assert (source / "reports/wide.html").is_file()
    assert not (source / "reports/coin.html").exists()
    assert main(["report", str(tmp_path), "--experiment", "wide"]) == 1
    assert "experiment_file_must_be_python" in capsys.readouterr().err


def test_report_accepts_experiment_name_without_a_file_and_requires_one_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    source = tmp_path / "runs"
    with open_run(experiment="inline-exp", run="inline-exp/train@0", directory=source) as run:
        run.log({"score": 4.0}, updates=1)

    out = tmp_path / "export"
    assert (
        main(["report", "--experiment", "inline-exp", "--source", str(source), "--out", str(out)])
        == 0
    )
    assert capsys.readouterr().out.strip() == str(out / "inline-exp.html")
    assert (out / "inline-exp.html").is_file()

    assert main(["report", "--source", str(source)]) == 1
    assert "give FILE or --experiment NAME" in capsys.readouterr().err


@pytest.mark.parametrize("explicit", [False, True])
def test_default_rl_panels_use_logged_keys_but_explicit_panels_keep_missing_keys(
    tmp_path: Path, explicit: bool
) -> None:
    runs = tmp_path / "runs"
    with open_run(experiment="lab", run="a", directory=runs) as run:
        run.log({"rl/loss": 0.5}, updates=1)
    panels = "ml=(Series(title='Losses', keys=('rl/loss', 'rl/value_loss')),)" if explicit else ""
    code = (
        "from etude.report import Report, Series\n"
        f"def report() -> Report:\n    return Report({panels})\n"
    )
    page = build_report_page(
        DirectoryStorage(runs), read_experiment(experiment_file(tmp_path, "lab", code))
    )
    assert page.report.ml == (
        Series(title="Losses", keys=("rl/loss", "rl/value_loss") if explicit else ("rl/loss",)),
    )
    assert page.training.series["updates"]["rl/loss"][0].mean == [0.5]
    assert page.headline() == "rl/loss 0.5"


def test_report_headline_keeps_the_logged_endpoint_of_a_reduced_curve(tmp_path: Path) -> None:
    with open_run(experiment="lab", run="a", clocks=["updates"], directory=tmp_path) as run:
        for updates in range(1, 601):
            run.log({"rl/loss": updates / 2}, updates=updates)
    page = build_page("lab", None, DirectoryStorage(tmp_path))
    trace = page.training.series["updates"]["rl/loss"][0]
    assert (len(trace.mean), trace.mean[-1], trace.last) == (120, 299, 300)
    assert page.headline() == "rl/loss 300"


def test_selective_report_finds_the_first_ungrouped_metric_drawable_across_runs(
    tmp_path: Path,
) -> None:
    source = MeasuredStorage(DirectoryStorage(tmp_path / "runs"))
    file = experiment_file(tmp_path, "lab", REPORTED)
    for name, loss in (("a", float("nan")), ("b", 0.42), ("c", 0.25)):
        with open_run(
            experiment="lab", run=name, clocks=["updates"], directory=tmp_path / "runs"
        ) as run:
            run.log({"loss": loss, "reward": 7.0}, updates=150)
    page = build_report_page(source, read_experiment(file))
    assert page.headline() == "loss 0.25–0.42" and not page.training.metrics
    assert source.listings == 1
    assert not any(key.endswith((".index.json", ".permanent.json")) for key in source.got)


def test_card_skips_empty_ungrouped_metrics_and_keeps_authored_series_together(
    tmp_path: Path,
) -> None:
    storage = DirectoryStorage(tmp_path)
    with open_run(experiment="lab", run="a", clocks=["updates"], directory=tmp_path) as run:
        run.log({"empty": float("nan"), "loss": 3, "reward": 7}, updates=1)
    (data,) = read_all(storage)
    card = run_chart_data(storage, data, Report(), "updates").headline
    assert card and (card.title, card.latest()) == ("loss", ["loss 3"])
    report = Report(ml=(Series(title="Training", keys=("reward", "loss")),))
    card = run_chart_data(storage, data, report, "updates").headline
    assert card and (card.title, card.latest()) == ("Training", ["reward 7", "loss 3"])


def test_seated_headline_uses_the_latest_evaluated_checkpoint_of_the_job(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    uids = ("coin-run-zero", "coin-run-one")
    for seed in (0, 1):
        with open_run(
            experiment="coin",
            run=f"coin@{seed}",
            uid=uids[seed],
            job="coin",
            seed=seed,
            clocks=["updates"],
            directory=runs,
        ) as run:
            for step in (100, 200):
                weights = run.out / f"weights-{step}"
                weights.write_text(str(step))
                run.checkpoint(weights, updates=step)
    seating = Matches(seating="prediction")
    score = Score(table="scores", value="won")
    pinned = Score(table="scores", value="margin")
    points = tuple(
        Point(
            selection=0,
            score=0,
            run=uids[seed],
            ordinal=ordinal,
            line=None,
            at={"updates": 100 * ordinal},
            value=value,
        )
        for seed, ordinal, value in ((0, 1, 0), (1, 1, 0.5), (0, 2, 1))
    )
    page = build_page("coin", None, DirectoryStorage(runs)).model_copy(
        update={
            "report": Report(
                score=score, evals=(Curve(matches=seating, score=pinned), Curve(matches=seating))
            ),
            "selections": (seating,),
            "scores": (score, pinned),
            "panel_selections": (PanelSelection(selection=0),) * 2,
            "drawn": (Drawn(seated=True, tournaments=("coin",)),),
            "points": points,
        }
    )
    assert page.headline() == "scores.won 0.25"
    whole = (*points[:-1], points[-1].model_copy(update={"whole": True}))
    assert page.model_copy(update={"points": whole}).headline() == "scores.won 1"


def test_policy_key_report_resolves_cross_experiment_seats_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = DirectoryStorage(tmp_path / "source")
    for experiment, seed in (("frontier", 0), ("frontier", 1), ("rival", 0)):
        with open_run(
            experiment=experiment,
            run=f"small@{seed}",
            job="small",
            seed=seed,
            directory=source.root,
            clocks=["updates"],
            strict=True,
        ) as run:
            weights = run.out / "weights.pt"
            weights.write_bytes(b"weights")
            run.checkpoint(weights, updates=100)
    file = tmp_path / "rival.py"
    file.write_text("""
from etude.checkpoints import PolicyKey
from etude.eval.match import environment
from etude.eval.records import Benchmark, Final, Seating
from tests.eval.stored import stored_inference
from etude.jobs import EvalJob
from tests.eval.games import play

def eval_jobs(state):
    direct = stored_inference()
    return [EvalJob(tournament=Benchmark(name=name, environment=environment("duel"),
        seatings=(Seating(name="vs frontier", players=(direct,
            Final(experiment="frontier", job="small")), configs=({},), games=8),)),
        checkpoints=state.policy(PolicyKey()).checkpoints, play=play, repo=None, max_hours=1)
        for name in ("first", "second")]
""")
    local = tmp_path / "local"
    monkeypatch.setenv("ETUDE_TRACK_DIR", str(local))
    local_listings = 0
    versions = DirectoryStorage.versions

    def count_local(storage: DirectoryStorage, prefix: str) -> dict[str, str]:
        nonlocal local_listings
        if storage.root == local:
            local_listings += 1
        return versions(storage, prefix)

    monkeypatch.setattr(DirectoryStorage, "versions", count_local)
    measured = MeasuredStorage(source)
    page = build_report_page(measured, read_experiment(file))
    assert [(c.tournament, c.unplayed) for c in page.coverage] == [("first", 2), ("second", 2)]
    # Declaration capture and projection each read rival's metadata, sharing discovery.
    assert measured.requests == 16
    assert (measured.listings, local_listings) == (1, 0)
    for seed in (0, 1):
        # The report, both tournaments and statsdb share the same declarations.
        assert measured.got.count(f"frontier/small@{seed}/run.json") == 1
        assert measured.got.count(f"frontier/small@{seed}/checkpoints/updates-100.json") == 1
        assert measured.got.count(f"frontier/small@{seed}/outcome.json") == 1
    assert not any(key.endswith("weights.pt") for key in measured.got)


def test_report_include_and_displace_starts(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    clock = [Clock(name="updates", kind="step", meaning="updates")]
    with open_run(
        experiment="base_exp",
        run="baseline@1",
        job="baseline",
        clocks=clock,
        directory=runs,
    ) as base:
        base.log({"loss": 2.0}, updates=0)
        base.log({"loss": 1.0}, updates=400)
        weights = base.out / "00000400.pt"
        weights.write_bytes(b"base-400")
        base.checkpoint(weights, updates=400)
        base.log({"loss": 0.5}, updates=800)

    with open_run(
        experiment="child_exp",
        run="warm@1",
        job="warm",
        clocks=clock,
        directory=runs,
    ) as warm:
        warm.log({"loss": 1.1}, updates=0)
        warm.log({"loss": 0.6}, updates=400)
        weights = warm.out / "00000400.pt"
        weights.write_bytes(b"warm-400")
        warm.checkpoint(weights, updates=400)

    # Record job_name and start checkpoint pointer in run declarations (as TrainingJob(start=...) does).
    base_json = runs / "base_exp" / "baseline@1" / "run.json"
    base_data = json.loads(base_json.read_text())
    base_data["job_name"] = "baseline"
    base_json.write_text(json.dumps(base_data))

    warm_json = runs / "child_exp" / "warm@1" / "run.json"
    warm_data = json.loads(warm_json.read_text())
    warm_data["job_name"] = "warm"
    warm_data["start"] = "base_exp/baseline@1/out/00000400.pt"
    warm_json.write_text(json.dumps(warm_data))

    file = experiment_file(
        tmp_path / "experiments",
        "child_exp",
        """
from etude.report import Include, Report, Series

def report() -> Report:
    return Report(
        clock="updates",
        baseline="baseline",
        displace_starts=True,
        include=(Include(experiment="base_exp", jobs=("baseline",)),),
        ml=(Series(title="Loss", keys=("loss",)),),
    )
""",
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert page.report.baseline == "baseline"
    assert page.report.displace_starts is True
    assert {job.name for job in page.training.jobs} == {"baseline", "warm"}

    runs_by_name = {r.name: r for r in page.training.runs}
    assert runs_by_name["baseline@1"].at["updates"] == 800.0
    assert runs_by_name["warm@1"].at["updates"] == 800.0

    marks_by_run = {m.run: m for m in page.training.checkpoints}
    assert marks_by_run[runs_by_name["warm@1"].key].at["updates"] == 800.0
    assert marks_by_run[runs_by_name["warm@1"].key].align == 800.0

    traces = {t.owner: t for t in page.training.series["updates"]["loss"]}
    warm_x = [x for x in traces[runs_by_name["warm@1"].key].x if x is not None]
    base_x = [x for x in traces[runs_by_name["baseline@1"].key].x if x is not None]
    assert warm_x[0] >= 400.0
    assert warm_x[-1] >= 790.0
    assert base_x[0] < 100.0
    assert base_x[-1] >= 790.0


def test_wide_ungrouped_metrics_are_bounded_in_reports_and_run_charts(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    shallow = [f"scalar_{i:02d}" for i in range(10)]
    deep = [f"deck_schedule/pairs/g{i}/g{j}" for i in range(12) for j in range(12)]
    with open_run(
        experiment="wide", run="job@0", job="job", seed=0, clocks=["updates"], directory=runs
    ) as run:
        for step in (1, 2):
            row: dict[str, float] = {"declared/loss": 1.0 / step, "time/step": 0.5}
            row.update({k: float(step) for k in deep})
            row.update({k: float(step) for k in shallow})
            run.log(row, updates=step)

    storage = DirectoryStorage(runs)
    # Direct training reads still expose every recorded metric.
    full = read(storage, "wide", "job@0")
    assert len(full.metrics()) == 2 + len(shallow) + len(deep)

    # Default reports keep Flame timers ("time/step") plus at most MAX_OTHER_METRICS
    # ungrouped metrics, preferring shallower keys over deep grids.
    page = build_page("wide", None, storage)
    assert len(page.training.metrics) == 1 + MAX_OTHER_METRICS
    assert {"time/step", "declared/loss", *shallow} <= set(page.training.metrics)
    assert any(
        f"Showing {MAX_OTHER_METRICS} of {1 + len(shallow) + len(deep)} ungrouped metrics" in note
        for note in page.notes
    )

    # Explicit panel keys and Flame prefixes are always retained on top of the ungrouped budget.
    report = Report(
        ml=(Series(title="Loss", keys=("declared/loss",)),),
        perf=(Flame(title="Time", prefix="time/"),),
        other_metrics=True,
    )
    listing = RunListing.read(storage)
    (located,) = listing.declarations
    selection = run_metrics_selection(report, include_other=True)
    projected = read_located(storage, located, listing.keys, selection=selection, whole_blocks=True)
    # Block headers were filtered before Pydantic model construction.
    assert len(projected.metrics()) == 2 + MAX_OTHER_METRICS
    assert {"declared/loss", "time/step", *shallow} <= set(projected.metrics())

    charts = run_chart_data(storage, projected, report, "updates", selection=selection)
    payload = json.loads(charts.payload)
    assert len(payload["training"]["metrics"]) == 2 + MAX_OTHER_METRICS
    assert any("ungrouped metrics" in note for note in payload["notes"])
