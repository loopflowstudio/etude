"""Block lifecycle and chart reads through the public tracking interfaces."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import boto3  # type: ignore[import-untyped]
import numpy as np
import pytest
from botocore.awsrequest import AWSResponse  # type: ignore[import-untyped]
from moto import mock_aws
from moto.core.botocore_stubber import MockRawResponse

from etude.block_file import block_key, tail_key
from etude.cache import Artifact, Cache, Content, ContentMismatch
from etude.carriage import publication
from etude.errors import EtudeError
from etude.page import Pages, build
from etude.records import Clock, RunWriter
from etude.run import RunFiles, RunListing, StorageDestination, runs, sync
from etude.storage import (
    DirectoryStorage,
    S3Storage,
    Storage,
    place_artifact,
    run_prefix,
    storage_from_uri,
)
from etude.train.block import Builder, LoggedRow
from etude.train.manifest import Index, Manifest
from etude.train.read import buckets, read, read_all
from etude.train.tracking import log_line, seal_runs, write_block
from tests.experiments import experiment_file
from tests.run.storage import CountedClient, MeasuredStorage
from tests.train.tracking import open_run


def test_reports_fetch_each_runs_metadata_once(tmp_path: Path) -> None:
    for name in ("one", "two"):
        with open_run(experiment="e", run=name, clocks=[], directory=tmp_path):
            pass
    measured = MeasuredStorage(DirectoryStorage(tmp_path))
    assert len(build(measured, experiment_file(tmp_path / "experiments", "e")).training.runs) == 2
    # One declaration, one attempt and one state per run, from one publication of
    # the source. An empty run needs no metric reads.
    assert measured.requests == 6
    assert measured.listings == 1


def test_seed_band_reuses_the_run_traces_to_find_its_span(tmp_path: Path) -> None:
    writer = "abcdef123456"
    for seed, last in enumerate((2, 4)):
        with open_run(
            experiment="e",
            run=f"arm@{seed}",
            job="arm",
            seed=seed,
            clocks=["step"],
            directory=tmp_path,
        ) as run:
            root = run.out.parent
        block = Builder(["step"])
        for step in (0, last):
            block.add(step, {"step": float(step)}, {"loss": step + 2 * seed})
        write_block(root, block_key(2, 0, 0, writer), block.columns(writer, 0))

    measured = MeasuredStorage(DirectoryStorage(tmp_path))
    file = experiment_file(tmp_path / "experiments", "e")
    training = build(measured, file).training
    assert [trace.mean for trace in training.series["step"]["loss"]] == [[0, 2], [2, 6]]
    (band,) = training.bands["step"]["loss"]
    assert band.mean == [1, 2, 6] and band.seeds == [2, 1, 1]
    # Each seed's block is loaded once in full during training(), never via per-array range reads.
    assert measured.ranges == 0
    assert sum(key.endswith(".blk") for key in measured.got) == 4  # describe + one load per seed


def test_a_folder_listed_without_a_declaration_is_not_asked_for_one(tmp_path: Path) -> None:
    with open_run(experiment="e", run="r", clocks=[], directory=tmp_path):
        pass
    # A launcher's journal beside the run can hold folders shaped like a run's.
    (tmp_path / "r/attempts/a1/share/blocks").mkdir(parents=True)
    (tmp_path / "r/attempts/a1/share/blocks/block.json").write_text("{}")
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="runs")
        bucket = S3Storage("runs", client=client, cache=Cache(tmp_path / "cache"))
        local = DirectoryStorage(tmp_path)
        for key in local.keys(""):
            if not key.startswith("cache/"):
                bucket.put(key, local.get(key))
        measured = MeasuredStorage(bucket)
        (observed,) = read_all(measured)
        assert observed.name == "r"
        objects = client.list_objects_v2(Bucket="runs", Prefix="e/r/")["Contents"]
        assert observed.last_write == max(item["LastModified"] for item in objects)
        assert measured.listings == 1
        assert client.requests == len(client.read) == 3  # declaration, attempt, state
        client.requests = 0
        assert runs(bucket) == [("e", "r")]
        assert client.requests == 0  # The listing confirms the cached declaration’s ETag.
        pages = client.list_pages
        warm = read(bucket, "e", "r")
        assert warm.outcome == observed.outcome and warm.writers == observed.writers
        assert (client.list_pages - pages, client.requests) == (1, 0)


def test_a_run_whose_declaration_is_invalid_reads_without_one(tmp_path: Path) -> None:
    with open_run(experiment="e", run="r", clocks=[], directory=tmp_path):
        pass
    (tmp_path / run_prefix("e/r") / "run.json").write_text("{}")
    data = read(tmp_path, "e", "r")
    assert data.file is None
    assert len(data.writers) == 1


@pytest.mark.parametrize(
    ("head", "tail", "accepted"),
    [
        (b"", b'{"id":"r","experiment":"e"}', True),
        (b'{"i', b'd":"r","experiment":"e"}', True),
        (b'{"id":"r","config":"\xc3', b'\xa9","experiment":"e"}', True),
        (b'{"resume_after":1e-', b'2,"id":"r","experiment":"e"}', True),
        (
            b'{"source_key":{"namespace":"local","kind":"run","source_id":"r"},',
            b'"experiment":"e","declaration":{}}',
            True,
        ),
        (b'{"params":{"foreign":[1,2]},"id":"r","experiment":"e"', b"}", True),
        (b'{"id":"r","calendar_seconds"', b":42}", False),
        (b'{"params":{"broken":truX', b"}}", False),
        (b'{"id":"\xff', b'"}', False),
    ],
)
def test_large_declaration_reads_only_beyond_an_inconclusive_prefix(
    tmp_path: Path, head: bytes, tail: bytes, accepted: bool
) -> None:
    source = MeasuredStorage(DirectoryStorage(tmp_path))
    body = head.rjust(4096) + tail + b" " * 8192
    source.put("r/run.json", body)
    assert runs(source) == ([("e", "r")] if accepted else [])
    assert source.ranges == 1 and source.bytes == 4096 + (len(body) if accepted else 0)


@pytest.mark.parametrize("attributed", [False, True])
def test_resuming_does_not_inherit_a_previous_attempts_finished_state(
    tmp_path: Path, attributed: bool
) -> None:
    local = tmp_path / "local"
    bucket = DirectoryStorage(tmp_path / "bucket")
    with open_run(experiment="e", run="r", clocks=[], directory=local):
        pass
    if not attributed:
        # Earlier evidence has no writer on its completion; retain those bytes.
        path = local / "e/r/outcome.json"
        state = json.loads(path.read_text())
        state.pop("writer")
        path.write_text(json.dumps(state))
    assert sync(local, storages=[bucket]) == {}
    finished = read(bucket, "e", "r").outcome
    assert finished is not None and finished.state == "finished"

    resumed = open_run(resume=True, experiment="e", run="r", clocks=[], directory=local)
    try:
        assert sync(local, storages=[bucket]) == {}
        assert read(local, "e", "r").outcome is None
        assert read(bucket, "e", "r").outcome is None
    finally:
        resumed.finish("failed")
    assert sync(local, storages=[bucket]) == {}
    failed = read(bucket, "e", "r").outcome
    assert failed is not None and failed.state == "failed"


@pytest.mark.parametrize("backend", ["directory", "s3"])
@pytest.mark.parametrize("suffix", [".pt", ".json"])
def test_a_new_model_at_a_recorded_step_is_a_new_version(
    tmp_path: Path, backend: str, suffix: str
) -> None:
    local = tmp_path / "local"
    model = tmp_path / ("weights" + suffix)
    with mock_aws():
        destination: Storage = DirectoryStorage(tmp_path / "bucket")
        if backend == "s3":
            client = boto3.client("s3", region_name="us-east-1")
            client.create_bucket(Bucket="etude-checkpoints")
            destination = S3Storage("etude-checkpoints", client=client)
        measured = MeasuredStorage(destination)
        extension = suffix + ".data" if suffix == ".json" else suffix
        # Each process: an attempt record and the state, then any new checkpoint and its record.
        # Every run has an out, so the first delivery also publishes its (empty) membership.
        kept = {"": b"first", ".ordinal-2": b"other"}
        for body, uploads, recorded in ((b"first", 6, 1), (b"other", 4, 2), (b"other", 2, 2)):
            model.write_bytes(body)
            with open_run(
                resume=recorded > 1,
                experiment="e",
                run="r",
                clocks=[Clock(name="step", kind="step", meaning="steps")],
                directory=local,
            ) as run:
                run.checkpoint(model, step=10)
                model.write_bytes(b"overwritten by training")
            before = measured.uploads
            assert sync(local, storages=[measured]) == {}
            assert measured.uploads - before == uploads
            checkpoints = read(destination, "e", "r").checkpoints
            assert [c.ordinal for c in checkpoints] == list(range(1, recorded + 1))
            # Nothing delivered is replaced: a new model at the same step is a new version.
            for version, held in list(kept.items())[:recorded]:
                assert destination.get(f"e/r/checkpoints/step-10{version}{extension}") == held
            assert checkpoints[-1].artifact.size_bytes == len(body)
            before = measured.uploads
            assert sync(local, storages=[measured]) == {}
            assert measured.uploads == before


def test_recent_blocks_compact_and_delete_covered_uploads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.train.tracking.RECENT_BLOCKS", 2)
    bucket = DirectoryStorage(tmp_path / "bucket")
    run = open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=tmp_path / "local",
        segment_seconds=0.01,
        storages=[bucket],
    )
    for step in range(3):
        run.log({"value": step}, step=step)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if read(bucket, "e", "r").rows == step + 1:
                break
            time.sleep(0.01)
        else:
            pytest.fail("recent rows were not delivered")
    run.finish()
    keys = bucket.keys(run_prefix("e/r"))
    assert not any(key.endswith(".tail") for key in keys)
    assert len([key for key in keys if "/metrics/2-" in key]) == 2
    assert not any("/metrics/1-" in key for key in keys)
    (note,) = [key for key in keys if key.endswith(".removed")]
    removed = bucket.get(note).decode().splitlines()
    # Only what could have been delivered is listed: a live writer's tails never were.
    assert removed and all(key.startswith("metrics/1-") for key in removed)
    assert all(not (run.files.root / key).exists() for key in removed)
    assert read(bucket, "e", "r").points("value", "step").y.tolist() == [0, 1, 2]
    assert run.problems == {}


def test_stale_tail_and_explicit_sealing(tmp_path: Path) -> None:
    run = open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=tmp_path,
    )
    run.finish()
    writer = "abcdef123456"
    builder = Builder(["step"])
    builder.add(1000, {"step": 1}, {"value": 7})
    key = tail_key(0, writer)
    write_block(run.files.root, key, builder.columns(writer, 0))
    assert key not in publication(run.files.root, tail_seconds=60).keys
    os.utime(run.files.root / key, (time.time() - 61, time.time() - 61))
    assert key in publication(run.files.root, tail_seconds=60).keys
    os.utime(run.files.root / key, None)
    # A dead process's unsealed log becomes the next block; stopped writers' tails go at once.
    (run.files.root / f"metrics/00000001-{writer}.open").write_text(
        log_line(LoggedRow(wall_ms=2000, clocks={"step": 2.0}, values={"value": 8}))
    )
    seal_runs(tmp_path)
    bucket = DirectoryStorage(tmp_path / "bucket")
    assert sync(tmp_path, storages=[bucket], stopped=True) == {}
    assert read(bucket, "e", "r").points("value", "step").y.tolist() == [7, 8]


@pytest.mark.parametrize("backend", ["directory", "s3"])
@pytest.mark.parametrize("failure", [OSError, FileNotFoundError])
def test_removals_wait_for_successful_replacement_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: str, failure: type[OSError]
) -> None:
    root = tmp_path / "local"
    (root / "metrics").mkdir(parents=True)
    files = RunFiles(root)
    first = block_key(1, 0, 0, "abcdef123456")
    replacement = block_key(2, 0, 0, "abcdef123456")
    (root / first).write_bytes(b"first")
    prefix = run_prefix("r")
    with mock_aws():
        storage: Storage = DirectoryStorage(tmp_path / "destination")
        if backend == "s3":
            client = boto3.client("s3", region_name="us-east-1")
            client.create_bucket(Bucket="etude-removals")
            storage = S3Storage("etude-removals", client=client)
        destination = StorageDestination(storage)
        destination.ship(files, "r")
        (root / replacement).write_bytes(b"replacement")
        (root / "metrics/abcdef123456.removed").write_text(first + "\n")
        (root / first).unlink()
        put_file = storage.put_file

        def unavailable(key: str, path: Path) -> None:
            raise failure("unavailable")

        monkeypatch.setattr(storage, "put_file", unavailable)
        with pytest.raises(failure, match="unavailable"):
            destination.ship(files, "r")
        assert storage.get(prefix + first) == b"first"
        monkeypatch.setattr(storage, "put_file", put_file)
        destination.ship(files, "r")
        assert storage.get(prefix + replacement) == b"replacement"
        assert prefix + first not in storage.keys(prefix)
        assert files.shipped(destination.name, first) is None


def test_permanent_and_recent_duplicate_is_read_once(tmp_path: Path) -> None:
    prefix = run_prefix("r")
    writer = "abcdef123456"
    builder = Builder(["step"])
    builder.add(1000, {"step": 1}, {"value": 7})
    table = builder.columns(writer, 0)
    write_block(tmp_path / prefix, block_key(1, 0, 0, writer), table)
    permanent = block_key(2, 0, 0, writer)
    write_block(tmp_path / prefix, permanent, table)
    data = read(tmp_path, "e", "r")
    assert [block.key for block in data.blocks] == [prefix + permanent]
    assert data.rows == 1
    np.testing.assert_array_equal(data.points("value", "step").y, [7])


def test_rollups_preserve_spikes_counts_and_nonfinite_values(tmp_path: Path) -> None:
    builder = Builder(["step", "seconds"])
    for row in range(8192):
        value = float(row % 17)
        if row == 123:
            value = 10000.0
        if row == 124:
            value = float("nan")
        builder.add(row * 1000, {"step": float(row), "seconds": row * 0.1}, {"value": value})
    writer = "abcdef123456"
    write_block(tmp_path / run_prefix("r"), block_key(1, 0, 0, writer), builder.columns(writer, 0))
    data = read(tmp_path, "e", "r")
    assert set(data.columns[0].reductions) == {16, 256, 4096}
    for clock in ("step", "seconds"):
        reduced = data.chart("value", clock, 32)
        if not len(reduced):
            continue
        assert len(reduced) <= 32
        assert int(reduced.count.sum()) == 8192
        assert int(reduced.nonfinite.sum()) == 1
        assert float(reduced.max.max()) == 10000
        assert reduced.first[0] == 0 and reduced.last[-1] == 8191 % 17
        raw = data.points("value", clock).y
        assert np.nansum(reduced.mean * (reduced.count - reduced.nonfinite)) == pytest.approx(
            np.nansum(raw)
        )
    zoom = data.chart("value", "step", 20, span=(100, 200))
    assert int(zoom.count.sum()) == 101
    assert zoom.max.max() == 10000


def test_repeated_clock_and_attempt_overlap_use_raw_rows(tmp_path: Path) -> None:
    builder = Builder(["step"])
    for row in range(256):
        builder.add(row * 1000, {"step": float(row // 2)}, {"value": row})
    write_block(
        tmp_path / run_prefix("r"),
        block_key(1, 0, 0, "abcdef123456"),
        builder.columns("abcdef123456", 0),
    )
    data = read(tmp_path, "e", "r")
    reduced = data.chart("value", "step", 10)
    assert int(reduced.count.sum()) == 128
    assert reduced.first[0] == 1 and reduced.last[-1] == 255


@pytest.mark.parametrize("backend", ["directory", "s3"])
def test_manifest_chart_fetches_only_reduced_columns(tmp_path: Path, backend: str) -> None:
    writer = "abcdef123456"
    prefix = run_prefix("r")
    builder = Builder(["step"])
    for row in range(32768):
        builder.add(
            row * 1000, {"step": float(row)}, {"value": float(row), "other": float(row * 2)}
        )
    root = tmp_path / prefix
    key = block_key(2, 0, 0, writer)
    write_block(root, key, builder.columns(writer, 0))
    Index(root, writer).write()
    with mock_aws():
        storage: Storage = DirectoryStorage(tmp_path)
        if backend == "s3":
            client = boto3.client("s3", region_name="us-east-1")
            client.create_bucket(Bucket="etude-chart")
            storage = S3Storage("etude-chart", client=client)
            for path in root.rglob("*"):
                if path.is_file():
                    storage.put(prefix + path.relative_to(root).as_posix(), path.read_bytes())
        measured = MeasuredStorage(storage)
        data = read(measured, "e", "r")
        assert data.blocks  # blocks are read on first use: here, the manifest alone
        assert measured.ranges == 0
        before = measured.bytes
        chart = data.chart("value", "step", 8)
        assert len(chart) == 8
        assert int(chart.count.sum()) == 32768
        assert chart.max.max() == 32767
        assert measured.bytes == before
        chart = data.chart("value", "step", 32)
        assert len(chart) == 32
        assert int(chart.count.sum()) == 32768
        assert measured.ranges == 2
        zoom = data.chart("value", "step", 32, span=(100, 200))
        assert zoom.count.sum() == 101
        assert measured.ranges > 0
        assert "tables" not in data.__dict__
        assert data.metrics() == ["value", "other"]
        assert data.rows == 32768


@pytest.mark.parametrize("rows", [4000, 60000])
def test_overview_preserves_requested_chart_resolution(tmp_path: Path, rows: int) -> None:
    writer = "abcdef123456"
    root = tmp_path / run_prefix("r")
    builder = Builder(["step"])
    for row in range(rows):
        builder.add(row * 1000, {"step": float(row)}, {"value": float(row)})
    write_block(root, block_key(2, 0, 0, writer), builder.columns(writer, 0))
    Index(root, writer).write()
    chart = read(tmp_path, "e", "r").chart("value", "step", limit=1000)
    assert len(chart) == 1000
    assert chart.count.sum() == rows
    assert chart.first[0] == 0 and chart.last[-1] == rows - 1


def test_a_read_is_a_snapshot_that_survives_compaction(tmp_path: Path) -> None:
    writer = "abcdef123456"
    root = tmp_path / run_prefix("r")
    builder = Builder(["step"])
    for row in range(256):
        builder.add(row * 1000, {"step": float(row)}, {"value": row})
    write_block(root, block_key(1, 0, 0, writer), builder.columns(writer, 0))
    Index(root, writer).write()
    snapshot = read(tmp_path, "e", "r")
    assert snapshot.blocks  # blocks are read when first used, and kept from then on
    for row in range(256, 512):
        builder.add(row * 1000, {"step": float(row)}, {"value": row})
    write_block(root, block_key(2, 0, 0, writer), builder.columns(writer, 0))
    (root / block_key(1, 0, 0, writer)).unlink()
    Index(root, writer).write()
    # The recent block was taken whole when its blocks were first used, so the
    # earlier read still answers from it; a new read sees the permanent block.
    assert int(snapshot.chart("value", "step", 10).count.sum()) == 256
    chart = read(tmp_path, "e", "r").chart("value", "step", 10, span=(0, 511))
    assert int(chart.count.sum()) == 512
    assert chart.last[-1] == 511


def test_reader_refreshes_vanished_tails_and_sequence_gaps(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writer = "abcdef123456"
    prefix = run_prefix("r")
    root = tmp_path / prefix
    builder = Builder(["step"])
    builder.add(1000, {"step": 1}, {"value": 1})
    write_block(root, tail_key(0, writer), builder.columns(writer, 0))
    snapshot = read(tmp_path, "e", "r")
    write_block(root, block_key(1, 0, 0, writer), builder.columns(writer, 0))
    (root / tail_key(0, writer)).unlink()
    assert snapshot.chart("value", "step").last.tolist() == [1]
    builder = Builder(["step"])
    builder.add(2000, {"step": 2}, {"value": 2})
    write_block(root, block_key(1, 1, 1, writer), builder.columns(writer, 1))
    storage = DirectoryStorage(tmp_path)
    versions = storage.versions

    def omit_first_block(prefix: str) -> dict[str, str]:
        result = versions(prefix)
        if not prefix:  # The initial discovery saw only sequence 1.
            del result[run_prefix("r") + block_key(1, 0, 0, writer)]
        return result

    monkeypatch.setattr(storage, "versions", omit_first_block)
    measured = MeasuredStorage(storage)
    assert read(measured, "e", "r").chart("value", "step").last.tolist() == [1, 2]
    assert measured.listings == 2


def test_range_read_refuses_a_damaged_permanent_array(tmp_path: Path) -> None:
    writer = "abcdef123456"
    prefix = run_prefix("r")
    builder = Builder(["step"])
    for row in range(256):
        builder.add(row * 1000, {"step": float(row)}, {"value": row})
    key = block_key(2, 0, 0, writer)
    write_block(tmp_path / prefix, key, builder.columns(writer, 0))
    data = read(tmp_path, "e", "r")
    block = data.blocks[0]
    span = block.header.rollups[0].series[0].data
    path = tmp_path / prefix / key
    body = bytearray(path.read_bytes())
    body[block.description.start + span.offset] ^= 1
    path.write_bytes(body)
    with pytest.raises(EtudeError, match="block_array_damaged"):
        data.chart("value", "step", 4)


class AppendOnlyDirectory(DirectoryStorage):
    def delete(self, key: str) -> bool:
        return False


def test_s3_reads_use_one_request_and_normalize_missing_objects() -> None:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="etude-reads")
        storage = S3Storage("etude-reads", client=client)
        storage.put("block", b"abcdef")
        requests = 0

        def count_get(**fields: object) -> None:
            nonlocal requests
            requests += 1

        client.meta.events.register("after-call.s3.GetObject", count_get)
        assert storage.get("block") == b"abcdef"
        assert requests == 1
        assert storage.get_range("block", 2, 3) == b"cde"
        assert requests == 2
        assert storage.get_range("block", 0, 0) == b""
        assert requests == 2
        with pytest.raises(FileNotFoundError):
            storage.get("missing")
        with pytest.raises(FileNotFoundError):
            storage.get_range("missing", 0, 1)
        assert requests == 4


def test_refused_bucket_credentials_are_one_diagnostic_with_a_fix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="etude-keys")
        storage = S3Storage("etude-keys", client=client)
        monkeypatch.setattr(client._request_signer, "_credentials", None)
        with pytest.raises(EtudeError) as missing:
            storage.versions("experiment/")
        assert missing.value.code == "storage_credentials_refused"
        assert "NoCredentialsError" in str(missing.value)
        assert missing.value.fix is not None


def test_incomplete_bucket_credentials_are_reported_before_the_first_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(boto3, "DEFAULT_SESSION", None)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_PROFILE", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "fixture")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")

    with pytest.raises(EtudeError) as incomplete:
        S3Storage("etude-keys", region="us-east-1")
    assert incomplete.value.code == "storage_credentials_refused"
    assert "PartialCredentialsError" in str(incomplete.value)
    assert incomplete.value.fix is not None


def test_destination_without_delete_keeps_covered_blocks_readable(tmp_path: Path) -> None:
    bucket = AppendOnlyDirectory(tmp_path / "bucket")
    run = open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=tmp_path / "local",
        storages=[bucket],
        segment_seconds=0.01,
    )
    run.log({"value": 1}, step=1)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and read(bucket, "e", "r").rows != 1:
        time.sleep(0.01)
    assert read(bucket, "e", "r").rows == 1
    run.finish()
    keys = bucket.keys(run_prefix("e/r"))
    assert any("/metrics/1-" in key for key in keys)
    assert any("/metrics/2-" in key for key in keys)
    assert read(bucket, "e", "r").chart("value", "step").count.sum() == 1
    assert run.problems == {}


def test_size_threshold_promotes_before_finish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.train.tracking.PERMANENT_BYTES", 1)
    run = open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=tmp_path,
        segment_seconds=0.01,
    )
    run.log({"value": 1}, step=1)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and not list((run.files.root / "metrics").glob("2-*.blk")):
        time.sleep(0.01)
    assert list((run.files.root / "metrics").glob("2-*.blk"))
    run.finish()
    assert read(tmp_path, "e", "r").rows == 1


def test_attempt_resume_cuts_metrics_even_when_the_new_attempt_omits_them(tmp_path: Path) -> None:
    prefix = run_prefix("r")
    builder = Builder(["step"])
    for row in range(20):
        builder.add(row * 1000, {"step": float(row)}, {"value": row})
    write_block(
        tmp_path / prefix, block_key(2, 0, 0, "abcdef123456"), builder.columns("abcdef123456", 0)
    )
    builder = Builder(["step"])
    builder.add(30000, {"step": 10}, {"other": 1})
    builder.add(31000, {"step": 11}, {"value": 100})
    write_block(
        tmp_path / prefix, block_key(2, 0, 0, "abcdef123457"), builder.columns("abcdef123457", 0)
    )
    data = read(tmp_path, "e", "r")
    # The first attempt counts up to and including where the second began.
    assert data.points("value", "step").x.tolist() == [*range(11), 11]
    assert data.chart("value", "step").last[-1] == 100


@pytest.mark.parametrize("resume", [5, 15])
def test_multiple_attempts_apply_the_earliest_later_checkpoint(tmp_path: Path, resume: int) -> None:
    root = tmp_path / run_prefix("r")
    storage = DirectoryStorage(root)
    for index, (start, steps) in enumerate(
        ((None, range(20)), (10, range(12, 20)), (resume, range(17, 18)))
    ):
        writer = f"{index:012x}"
        attempt = RunWriter(
            writer=writer,
            started_ms=index * 1000,
            host="fixture",
            resumed_at={} if start is None else {"step": float(start)},
        )
        storage.put(f"metrics/{writer}.json", attempt.model_dump_json().encode())
        builder = Builder(["step"])
        for step in steps:
            builder.add(index * 100000 + step, {"step": float(step)}, {"value": index * 100 + step})
        write_block(root, block_key(2, 0, 0, writer), builder.columns(writer, 0))

    data = read(tmp_path, "e", "r")
    expected_x = [*range(6), 17] if resume == 5 else [*range(11), 12, 13, 14, 15, 17]
    expected_y = [*range(6), 217] if resume == 5 else [*range(11), 112, 113, 114, 115, 217]
    assert data.points("value", "step").x.tolist() == expected_x
    assert data.points("value", "step").y.tolist() == expected_y
    assert data.chart("value", "step").last.tolist() == expected_y
    assert data.rows == 29  # Superseded rows remain available for inspection.


def test_manifest_latest_and_overview_retain_nonfinite_numbers(tmp_path: Path) -> None:
    prefix = run_prefix("r")
    writer = "abcdef123456"
    builder = Builder(["step"])
    builder.add(1000, {"step": 1}, {"value": float("inf")})
    write_block(tmp_path / prefix, block_key(2, 0, 0, writer), builder.columns(writer, 0))
    Index(tmp_path / prefix, writer).write()
    manifest = Manifest.model_validate_json(
        (tmp_path / prefix / f"metrics/{writer}.index.json").read_bytes()
    )
    assert manifest.latest["value"] == "Infinity"
    chart = read(tmp_path, "e", "r").chart("value", "step")
    assert chart.first[0] == float("inf")
    assert chart.nonfinite.sum() == 1


def test_sparse_metrics_have_row_order_levels_and_exact_chart_reads(tmp_path: Path) -> None:
    builder = Builder(["step"])
    for row in range(512):
        values = {"sparse": float(row)} if row % 7 == 0 else {"dense": float(row)}
        builder.add(row * 1000, {"step": float(row)}, values)
    writer = "abcdef123456"
    write_block(tmp_path / run_prefix("r"), block_key(2, 0, 0, writer), builder.columns(writer, 0))
    data = read(tmp_path, "e", "r")
    reduced = data.columns[0].reductions[16].series["sparse"]
    assert reduced[:, 6].sum() == len(range(0, 512, 7))
    assert data.chart("sparse", "step").last.tolist() == list(range(0, 512, 7))


@pytest.mark.parametrize("manifest", [False, True])
@pytest.mark.parametrize("rows", [1, 8192])
def test_chart_uses_shared_span_coordinates(tmp_path: Path, manifest: bool, rows: int) -> None:
    """A shorter seed occupies its part of a cohort's shared chart, even with roll-ups."""
    writer = "abcdef123456"
    root = tmp_path / run_prefix("r")
    builder = Builder(["step"])
    for row in range(rows):
        builder.add(row * 1000, {"step": float(row)}, {"value": float(row)})
    write_block(root, block_key(2, 0, 0, writer), builder.columns(writer, 0))
    if manifest:
        Index(root, writer).write()
    data = read(tmp_path, "e", "r")
    span = (0.0, float(2 * rows - 1))
    chart = data.chart("value", "step", 16, span=span)
    assert chart.index[0] == 0
    assert chart.index[-1] == (7 if rows > 1 else 0)
    assert chart.count.sum() == rows
    assert chart.first[0] == 0 and chart.last[-1] == rows - 1
    # A zero-width zoom of a singleton is still one bucket with its original value.
    singleton = data.chart("value", "step", 16, span=(0, 0))
    assert singleton.index.tolist() == [0]
    assert singleton.count.tolist() == [1]
    assert singleton.last.tolist() == [0]


def test_a_resumed_run_reads_roll_ups_on_both_sides_of_the_resume_point(tmp_path: Path) -> None:
    root = tmp_path / run_prefix("r")
    storage = DirectoryStorage(root)
    # The first attempt reached step 40,000; the second resumed from the
    # checkpoint at 30,000, so its first row is step 30,001.
    for index, (resumed, steps) in enumerate(((None, range(40000)), (30000, range(30001, 70001)))):
        writer = f"{index:012x}"
        attempt = RunWriter(
            writer=writer,
            started_ms=index * 10**9,
            host="fixture",
            resumed_at={} if resumed is None else {"step": float(resumed)},
        )
        storage.put(f"metrics/{writer}.json", attempt.model_dump_json().encode())
        for sequence, start in enumerate(range(steps.start, steps.stop, 10000)):
            builder = Builder(["step"])
            for step in range(start, start + 10000):
                builder.add(
                    index * 10**9 + step,
                    {"step": float(step)},
                    {"value": float(index * 10**6 + step)},
                )
            write_block(
                root, block_key(2, sequence, sequence, writer), builder.columns(writer, sequence)
            )
        Index(root, writer).write()

    measured = MeasuredStorage(DirectoryStorage(tmp_path))
    data = read(measured, "e", "r")
    before = measured.bytes
    chart = data.chart("value", "step", limit=100)
    fetched = measured.bytes - before
    exact = buckets(data.points("value", "step"), 100)
    # One point per step: the first attempt up to the resume point, then the second.
    assert int(chart.count.sum()) == int(exact.count.sum()) == 70001
    assert chart.first[0] == 0 and chart.last[-1] == 10**6 + 70000
    assert chart.max.max() == exact.max.max() and chart.min.min() == exact.min.min()
    # Reading two raw columns for every row would be 80,000 rows of 16 bytes;
    # the 16-row level is a quarter of that.
    assert fetched < 80000 * 16 / 2


@pytest.mark.parametrize("permanent_blocks", [1, 8, 32])
def test_index_refresh_work_does_not_grow_with_permanent_history(
    tmp_path: Path, permanent_blocks: int
) -> None:
    writer = "abcdef123456"
    root = tmp_path / run_prefix("r")
    index = Index(root, writer)
    measured = MeasuredStorage(index.storage)
    index.storage = measured

    def block(level: int, sequence: int) -> str:
        builder = Builder(["step"])
        values = {"value": float(sequence)}
        if sequence == 0:
            values["only_first"] = 42
        builder.add(sequence, {"step": float(sequence)}, values)
        key = block_key(level, sequence, sequence, writer)
        write_block(root, key, builder.columns(writer, sequence))
        return key

    for sequence in range(permanent_blocks):
        index.add(block(2, sequence))
    # Each new permanent block: the block read whole once, and its tiny raw overview.
    assert measured.requests == 2 * permanent_blocks
    index.write()
    permanent = root / f"metrics/{writer}.permanent.json"
    before = permanent.stat().st_mtime_ns
    requests = measured.requests
    key = block(1, permanent_blocks)
    index.add(key)
    assert measured.requests - requests == 1  # Only the new recent block.
    measured.requests = measured.bytes = measured.written = 0
    index.write()
    assert measured.requests == measured.bytes == 0
    assert measured.written < 200
    assert permanent.stat().st_mtime_ns == before
    latest = Manifest.model_validate_json((root / f"metrics/{writer}.index.json").read_bytes())
    assert latest.latest == {"value": permanent_blocks, "only_first": 42}

    # Compact the recent window. The older permanent blocks are not read again.
    index.add(block(2, permanent_blocks))
    assert measured.requests == 2
    index.write()
    assert measured.requests == 2
    lasting = Manifest.model_validate_json(permanent.read_bytes())
    assert len(lasting.blocks) == permanent_blocks + 1
    assert lasting.latest == latest.latest
    before = permanent.stat().st_mtime_ns
    written = measured.written
    index.write()
    assert permanent.stat().st_mtime_ns == before
    assert measured.written - written < 200
    # Rebuilding after restart is allowed to read the persisted evidence once.
    Index(root, writer).write()
    assert Manifest.model_validate_json(permanent.read_bytes()) == lasting
    data = read(tmp_path, "e", "r")
    assert data.points("value", "step").y.tolist() == list(range(permanent_blocks + 1))
    assert data.points("only_first", "step").y.tolist() == [42]


def test_a_run_split_across_machine_folders_reads_as_one(tmp_path: Path) -> None:
    """The launcher keeps each machine's files under its own folder in the bucket."""
    for machine, writer, steps, start in (
        ("s1", "aaaaaaaaaaaa", range(15), 0),
        ("s2", "bbbbbbbbbbbb", range(11, 20), 1),
    ):
        root = tmp_path / f"pool/{machine}/out/track" / run_prefix("r")
        storage = DirectoryStorage(root)
        resumed = {} if machine == "s1" else {"step": 10.0}
        attempt = RunWriter(writer=writer, started_ms=start, host=machine, resumed_at=resumed)
        storage.put(f"metrics/{writer}.json", attempt.model_dump_json().encode())
        storage.put(
            "run.json",
            json.dumps(
                {
                    "schema_version": 1,
                    "experiment": "e",
                    "namespace": "local",
                    "declaration": {
                        "schema_version": 1,
                        "source_key": {"namespace": "local", "kind": "run", "source_id": "r"},
                        "clocks": [Clock(name="step", kind="step", meaning="steps").model_dump()],
                    },
                }
            ).encode(),
        )
        builder = Builder(["step"])
        for step in steps:
            builder.add(
                start * 10**6 + step, {"step": float(step)}, {"value": float(step + start * 100)}
            )
        write_block(root, block_key(2, 0, 0, writer), builder.columns(writer, 0))
        Index(root, writer).write()
    assert runs(tmp_path) == [("e", "r")]
    (data,) = read_all(tmp_path)
    assert [attempt.host for attempt in data.writers] == ["s1", "s2"]
    points = data.points("value", "step")
    # Up to the resume point from the first machine, after it from the second.
    assert points.x.tolist() == list(range(20))
    assert points.y.tolist() == [*range(11), *(step + 100 for step in range(11, 20))]
    assert read(tmp_path, "e", "r").rows == 24


def test_watched_reports_read_each_bucket_file_once_per_computer(tmp_path: Path) -> None:
    local = tmp_path / "local"
    with open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=local,
    ) as run:
        for step in range(5000):
            run.log({"loss": 1 / (step + 1), "reward": float(step)}, step=step)
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="etude-watched")
        assert sync(local, storages=[S3Storage("etude-watched", client=client)]) == {}
        written = client.stored("etude-watched")
        # `etude report --watch` builds the page every few seconds.
        file = experiment_file(tmp_path / "experiments", "e")
        first = build(S3Storage("etude-watched", client=client), file)
        assert 0 < client.bytes <= written
        read_once = client.bytes
        requests_once = client.requests
        for _ in range(5):
            assert build(S3Storage("etude-watched", client=client), file) == first
        assert client.bytes == read_once
        assert client.requests == requests_once
        # Kept between builds, a page is checked by publication alone while nothing changes.
        pages = Pages(S3Storage("etude-watched", client=client))
        for _ in range(3):
            assert pages.build(file) == first
        assert client.bytes == read_once
        assert client.requests == requests_once


def test_a_long_run_uploads_a_small_multiple_of_what_it_finally_stores(tmp_path: Path) -> None:
    """Each fold uploads its new rows, never the run's whole history again."""
    bucket = DirectoryStorage(tmp_path / "bucket")
    measured = MeasuredStorage(bucket)
    run = open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=tmp_path / "local",
        segment_seconds=0.01,
        storages=[measured],
    )
    for step in range(40_000):
        run.log({"loss": 1 / (step + 1), "reward": float(step)}, step=step)
        if step % 500 == 0:
            time.sleep(0.02)  # many segments, so many folds and deliveries
    run.finish()
    stored = sum(len(bucket.get(key)) for key in bucket.keys(""))
    (note,) = [key for key in bucket.keys("") if key.endswith(".removed")]
    assert len(bucket.get(note).splitlines()) >= 5  # replaced blocks were delivered first
    # A row travels as a tail, in a recent block and in its permanent block.
    assert stored < measured.written <= 3 * stored


def test_directory_listing_skips_missing_prefixes_and_disappeared_targets(tmp_path: Path) -> None:
    source = DirectoryStorage(tmp_path)
    source.put("lab/kept", b"complete")
    source.put("lab/covered", b"replaced")
    (tmp_path / "lab" / "link").symlink_to("covered")
    assert source.keys("lab") == ["lab/covered", "lab/kept", "lab/link"]
    source.delete("lab/covered")
    assert source.keys("lab") == ["lab/kept"]
    assert source.keys("missing") == []


def test_a_printed_directory_uri_reads_the_same_runs_as_its_path(tmp_path: Path) -> None:
    folder = tmp_path / "runs with space"
    DirectoryStorage(folder).put("lab/a/run.json", b"{}")
    printed = DirectoryStorage(folder).uri("run.json").removesuffix("/run.json")
    assert storage_from_uri(printed).keys("") == ["lab/a/run.json"]
    with pytest.raises(ValueError, match="no other host"):
        storage_from_uri("file://elsewhere/runs")


def test_an_r2_uri_reaches_the_accounts_endpoint_with_r2_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY_ID"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(EtudeError, match="r2_requires_r2_account_id"):
        storage_from_uri("r2://manabot/runs")
    monkeypatch.setenv("R2_ACCOUNT_ID", "fixture")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "fixture-access")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "fixture-secret")
    # moto answers for this endpoint as it does for S3's own.
    monkeypatch.setenv("MOTO_S3_CUSTOM_ENDPOINTS", "https://fixture.r2.cloudflarestorage.com")
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    with mock_aws():
        storage = storage_from_uri("r2://manabot/runs")
        assert isinstance(storage, S3Storage)
        assert storage.client.meta.endpoint_url == "https://fixture.r2.cloudflarestorage.com"
        assert storage.client.meta.region_name == "auto"
        storage.client.create_bucket(
            Bucket="manabot", CreateBucketConfiguration={"LocationConstraint": "auto"}
        )
        local = tmp_path / "local"
        with open_run(
            experiment="e",
            run="r",
            clocks=[Clock(name="step", kind="step", meaning="steps")],
            directory=local,
        ) as run:
            run.log({"loss": 0.5}, step=1)
        assert sync(local, storages=[storage]) == {}
        assert storage.uri("r/run.json") == "r2://manabot/runs/r/run.json"
        assert storage.name == "r2-manabot-runs"
        assert read(storage_from_uri("r2://manabot/runs"), "e", "r").rows == 1


def test_r2_listing_preserves_botocore_object_versions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("R2_ACCOUNT_ID", "fixture")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "fixture-access")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "fixture-secret")
    timestamps = {
        "fractional": "2026-11-22T01:02:03.123Z",
        "seconds": "2026-11-22T01:02:03Z",
        "http-date": "Sun, 22 Nov 2026 01:02:03 GMT",
    }
    contents = "".join(
        f'<Contents><Key>{key}</Key><ETag>"abc"</ETag><Size>7</Size>'
        f"<LastModified>{stamp}</LastModified></Contents>"
        for key, stamp in timestamps.items()
    )

    def _list_response(**_: object) -> AWSResponse:
        body = MockRawResponse(f"<ListBucketResult>{contents}</ListBucketResult>")
        return AWSResponse("https://fixture", 200, {}, body)

    with mock_aws():
        s3 = S3Storage("bucket")
        r2 = S3Storage("bucket", provider="r2")
        for storage in (s3, r2):
            storage.client.meta.events.register_first(
                "before-send.s3.ListObjectsV2", _list_response
            )
        expected = s3.versions("")
        assert expected.keys() == timestamps.keys()
        assert r2.versions("") == expected


def test_live_writer_describes_each_permanent_block_only_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests = 0

    class CountedDirectory(DirectoryStorage):
        def get(self, key: str) -> bytes:
            nonlocal requests
            requests += 1
            return super().get(key)

        def get_range(self, key: str, start: int, length: int) -> bytes:
            nonlocal requests
            requests += 1
            return super().get_range(key, start, length)

    monkeypatch.setattr("etude.train.manifest.DirectoryStorage", CountedDirectory)
    # Tiny real blocks make each of these three rows a separate permanent fold.
    monkeypatch.setattr("etude.train.tracking.PERMANENT_BYTES", 1)
    with open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=tmp_path,
        segment_rows=1,
    ) as run:
        for step in range(3):
            run.log({"loss": step}, step=step)
    assert run.problems == {} and run.dropped == 0
    # Each fold reads its new recent block whole (1 read), then its permanent
    # block whole and its overview (2). Earlier permanent blocks add no reads.
    assert requests == 9
    data = read(tmp_path, "e", "r")
    assert len(data.blocks) == 3
    assert data.points("loss", "step").y.tolist() == [0, 1, 2]


def test_selective_report_reads_bound_metadata_and_preserve_absolute_coordinates(
    tmp_path: Path,
) -> None:
    root = tmp_path / "e/r"
    with open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=tmp_path,
    ):
        pass
    writer = "abcdef123456"
    for block in range(3):
        builder = Builder(["step"])
        builder.add(
            1000 + block,
            {"step": 1000.0 + block},
            {
                "wanted": float(block),
                "time/train": 0.5,
                **{f"unused/{i}": float(i) for i in range(16)},
            },
        )
        write_block(root, block_key(2, block, block, writer), builder.columns(writer, block))
    # This index must never be parsed on the selective read path. A tiny poison
    # fixture verifies the path without manufacturing memory pressure.
    (root / f"metrics/{writer}.permanent.json").write_text("not an index")
    measured = MeasuredStorage(DirectoryStorage(tmp_path))
    (data,) = read_all(measured, "e", metrics=frozenset({"wanted"}), prefixes=("time/",))
    assert data.metrics() == ["wanted", "time/train"]
    assert len(data.blocks) == 3
    assert all(len(b.header.series) == 2 for b in data.blocks)
    assert all(len(level.series) == 2 for b in data.blocks for level in b.header.rollups)
    assert measured.ranges == 0  # each block read once, whole; no cumulative index
    assert measured.requests == 6  # plus declaration, attempt and state
    assert data.points("wanted", "step").x.tolist() == [1000, 1001, 1002]
    assert data.points("wanted", "step").y.tolist() == [0, 1, 2]
    assert data.points("time/train", "step").y.tolist() == [0.5, 0.5, 0.5]
    file = experiment_file(
        tmp_path / "experiments",
        "e",
        """
from etude.report import Flame, Report, Series

def report():
    return Report(perf=(Flame(),),
                  ml=(Series(title="Wanted", keys=("wanted",)),))
""",
    )
    page = build(measured, file)
    assert page.training.metrics == ("wanted", "time/train")
    assert page.training.runs[0].at["step"] == 1002


def test_a_selective_page_reads_each_block_once_from_a_bucket(tmp_path: Path) -> None:
    writer = "abcdef123456"
    root = tmp_path / "runs" / "e/r"
    with open_run(
        experiment="e",
        run="r",
        clocks=[Clock(name="step", kind="step", meaning="steps")],
        directory=root.parent.parent,
    ):
        pass
    for block in range(4):
        builder = Builder(["step"])
        for row in range(2000):
            step = block * 2000 + row
            builder.add(1000 + step, {"step": float(step)}, {"wanted": float(step), "unused": 0.0})
        write_block(root, block_key(2, block, block, writer), builder.columns(writer, block))
    file = experiment_file(
        tmp_path / "experiments",
        "e",
        """
from etude.report import Report, Series

def report():
    return Report(perf=(), ml=(Series(title="Wanted", keys=("wanted",)),))
""",
    )
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="runs")
        cache = Cache(tmp_path / "cache")
        bucket = S3Storage("runs", client=client, cache=cache)
        local = DirectoryStorage(root.parent)
        for key in local.keys(""):
            bucket.put(key, local.get(key))
        first = build(S3Storage("runs", client=client, cache=cache), file)
        assert first.training.metrics == ("wanted",)
        blocks = [key for key in client.read if key.endswith(".blk")]
        # One read of each block, whole; every array the charts need comes from the cache.
        assert len(blocks) == 4
        assert all(client.read[key] == len(local.get(key)) for key in blocks)
        read_once = client.bytes
        assert build(S3Storage("runs", client=client, cache=cache), file) == first
        assert client.bytes == read_once
        assert client.list_pages == 2  # one page per render on a small source


@pytest.mark.parametrize("uri", ["s3://runs/producer/out/weights%?#.pt", "file"])
def test_placing_a_checkpoint_verifies_and_reuses_its_bytes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    uri: str,
) -> None:
    body = b"earlier experiment weights"
    content = Content.of(body)
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="runs")
        client.put_object(Bucket="runs", Key="producer/out/weights%?#.pt", Body=body)
        monkeypatch.setattr("etude.storage._client", lambda provider, *, region: client)
        if uri == "file":
            path = tmp_path / "weights%?#.pt"
            path.write_bytes(body)
            uri = path.as_uri()
        artifact = Artifact(location=uri, sha256=content.sha256, size_bytes=content.size_bytes)
        assert place_artifact(artifact, tmp_path / "first").read_bytes() == body
        assert place_artifact(artifact, tmp_path / "second").read_bytes() == body
        assert client.requests == (1 if uri.startswith("s3:") else 0)
        assert client.bytes == (len(body) if uri.startswith("s3:") else 0)
        wrong = artifact.model_copy(update={"sha256": "0" * 64})
        with pytest.raises(ContentMismatch):
            place_artifact(wrong, tmp_path / "refused")
        assert not (tmp_path / "refused").exists()


def test_report_lists_current_versions_across_stale_bucket_splits(tmp_path: Path) -> None:
    file = experiment_file(tmp_path / "experiments", "exp")
    local = DirectoryStorage(tmp_path / "runs")
    with open_run(experiment="exp", run="historical", clocks=[], directory=local.root):
        pass

    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="big")
        bucket = S3Storage("big", "jobs/exp", client=client, cache=Cache(tmp_path / "cache"))
        for key in local.keys(""):
            bucket.put(key, local.get(key))
        # Nested and flat run folders share the source. Its 1,040 artifacts exceed a LIST page.
        for i in range(40):
            for j in range(26):
                bucket.put(f"exp/eval-{i:02d}/artifacts/b-{j:02d}", b"first")
        first = build(bucket, file)
        assert [run.name for run in first.training.runs] == ["historical"]
        inventory = bucket.versions("")
        assert len(inventory) == 1040 + len(local.keys(""))
        (boundary,) = bucket._split_points(sorted(inventory))

        before = client.list_pages
        assert build(bucket, file) == first
        assert client.list_pages - before == 2

        bucket.delete(boundary)
        bucket.put(boundary + "-new", b"after the deleted split")
        bucket.put("00-first", b"below every previous key")
        bucket.put("zz-last", b"above every previous key")
        with open_run(experiment="exp", run="later", clocks=[], directory=local.root):
            pass
        for key in local.keys(""):
            if key not in inventory:
                bucket.put(key, local.get(key))
        # Compare every fresh version with boto3's serial paginator, including a key
        # newly inserted at a supplied boundary and one removed from the middle.
        pages = client.get_paginator("list_objects_v2").paginate(Bucket="big", Prefix=bucket.prefix)
        expected = {
            item["Key"].removeprefix(
                bucket.prefix
            ): f"{item['ETag']}:{item['Size']}:{item['LastModified']}"
            for page in pages
            for item in page["Contents"]
        }
        assert (
            boundary not in expected
            and {boundary + "-new", "00-first", "zz-last"} <= expected.keys()
        )
        assert bucket.versions("", split_points=(boundary, boundary + "-new")) == expected
        before = client.list_pages
        assert {run.name for run in build(bucket, file).training.runs} == {"historical", "later"}
        assert client.list_pages - before == 2

        # A fresh S3Storage sharing the cache (as Pages or statsdb opens) reuses the same hints.
        other = S3Storage("big", "jobs/exp", client=client, cache=Cache(tmp_path / "cache"))
        before = client.list_pages
        assert other.versions("") == expected
        assert client.list_pages - before == 2

        # When the prefix shrinks below one LIST page, stale split points are cleared.
        for key in list(expected):
            if key.startswith("exp/eval-"):
                bucket.delete(key)
        bucket.versions("")
        before = client.list_pages
        bucket.versions("")
        assert client.list_pages - before == 1


def test_cold_bucket_listing_covers_a_partially_read_nested_prefix(tmp_path: Path) -> None:
    # Tiny LIST pages exercise both levels of cold discovery with a few objects.
    def small_pages(params: dict[str, object], **_: object) -> None:
        params["MaxKeys"] = 3

    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="nested")
        client.meta.events.register("before-parameter-build.s3.ListObjectsV2", small_pages)
        bucket = S3Storage("nested", "runs", client=client, cache=Cache(tmp_path / "cache"))
        keys = {"a", "exp/b", "exp/run-c", "exp/z", "final"}
        keys.update(f"exp/run-{run}/{i}" for run in ("a", "b", "d") for i in range(5))
        for key in keys:
            bucket.put(key, key.encode())
        assert bucket.versions("").keys() == keys


def test_a_report_listing_validates_only_its_own_reads(tmp_path: Path) -> None:
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="scoped")
        storage = S3Storage("scoped", client=client, cache=Cache(tmp_path / "cache"))
        storage.put("run.json", b"first")
        report = RunListing.read(storage).storage
        assert report.get("run.json") == report.get("run.json") == b"first"
        assert report.get_range("run.json", 1, 3) == b"irs"
        assert client.requests == 1

        storage.put("run.json", b"second")
        assert storage.get_range("run.json", 1, 3) == b"eco"
        assert storage.get("run.json") == b"second"
        assert client.requests == 3
