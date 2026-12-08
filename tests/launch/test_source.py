"""Run source is frozen in Git and delivered as a repeatable archive."""

import gzip
import json
import subprocess
from base64 import b64decode, b64encode
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pytest
from pydantic import ValidationError

from etude.errors import EtudeError, LauncherError
from etude.launch.client import ServerClient
from etude.launch.listing import show_runs
from etude.launch.records import Pool
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import LaunchOrder, SourceUploadRequest
from etude.launch.source import checkout, line, source_archive
from etude.push import IssuerKey, ServerSigner
from etude.spec import Job, RunRequest, SourcePosition
from tests.launch.fake import open_store, submit
from tests.postgres import fresh_database


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture
def repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/dev/null")
    origin, repo = tmp_path / "origin.git", tmp_path / "repo"
    origin.mkdir()
    repo.mkdir()
    git(origin, "init", "--bare", "--initial-branch=main")
    git(repo, "init", "--initial-branch=main")
    git(repo, "config", "user.name", "Fixture")
    git(repo, "config", "user.email", "fixture@example.test")
    (repo / "train").write_text("base\n")
    (repo / ".gitignore").write_text("ignored\n")
    git(repo, "add", ".")
    git(repo, "commit", "-m", "Base training")
    git(repo, "tag", "v1")
    git(repo, "remote", "add", "origin", str(origin))
    git(repo, "push", "origin", "main", "--tags")
    return repo, origin


def test_source_archive_is_a_repeatable_gzip_of_the_frozen_commit(
    repository: tuple[Path, Path],
) -> None:
    repo, _ = repository
    commit = git(repo, "rev-parse", "HEAD")
    (repo / "train").write_text("uncommitted\n")
    original = subprocess.run(
        ["git", "-C", str(repo), "archive", "--format=tar", commit],
        check=True,
        capture_output=True,
    ).stdout

    archive = source_archive(str(repo), commit)

    assert archive[:10] == b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff"
    assert gzip.decompress(archive) == original
    assert source_archive(str(repo), commit) == archive


@pytest.mark.parametrize(
    "fields",
    [
        {"source_archive_sha256": "a" * 64},
        {"source_archive_size_bytes": 9},
        {
            "source_archive_sha256": "a" * 64,
            "source_archive_size_bytes": 9,
            "source_archive": "YQ==",
        },
        {"source_archive_sha256": "a" * 64, "source_archive_size_bytes": True},
    ],
)
def test_launch_order_rejects_ambiguous_source_archive_fields(fields: dict[str, object]) -> None:
    runs = (RunRequest(job=Job(command="true", experiment="demo")),)
    with pytest.raises(ValidationError):
        LaunchOrder.model_validate({"experiment": "demo", "runs": runs, **fields})


@pytest.mark.parametrize("mode", ["direct", "race", "inline", "legacy", "refused"])
def test_launch_sends_source_directly_or_uses_the_old_inline_wire(
    repository: tuple[Path, Path], mode: str
) -> None:
    repo, _ = repository
    commit = git(repo, "rev-parse", "HEAD")
    archive = source_archive(str(repo), commit)
    digest = sha256(archive).hexdigest()
    plans: list[SourceUploadRequest] = []
    orders: list[bytes] = []
    bucket: dict[str, bytes] = {}
    puts: list[tuple[str, bytes]] = []
    storages = ("local", "rental")

    class Handler(BaseHTTPRequestHandler):
        def _body(self) -> bytes:
            return self.rfile.read(int(self.headers["Content-Length"]))

        def _reply(self, status: int, *, body: bytes = b"") -> None:
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:  # noqa: N802
            body = self._body()
            if self.path == "/api/source-uploads":
                request = SourceUploadRequest.model_validate_json(body)
                plans.append(request)
                if mode == "legacy":
                    return self._reply(404)
                if mode == "refused":
                    return self._reply(503, body=b'{"code":"source_storage_unavailable"}')
                uploads = []
                for storage in () if mode == "inline" else storages:
                    key = f"/{storage}/sources/{request.sha256}.tar"
                    target: dict[str, object] = {
                        "storage": storage,
                        "key": key,
                        "present": key in bucket,
                    }
                    if key not in bucket:
                        target.update(
                            upload_url=f"{origin}{key}?signature=test",
                            headers={
                                "Content-Length": str(request.size_bytes),
                                "If-None-Match": "*",
                                "x-amz-checksum-sha256": b64encode(
                                    bytes.fromhex(request.sha256)
                                ).decode(),
                            },
                        )
                    uploads.append(target)
                return self._reply(
                    200,
                    body=json.dumps(
                        {
                            "sha256": request.sha256,
                            "size_bytes": request.size_bytes,
                            "uploads": uploads,
                        }
                    ).encode(),
                )
            if self.path == "/api/launch":
                orders.append(body)
                if mode in ("direct", "race") and len(bucket) != len(storages):
                    return self._reply(422, body=b'{"code":"source_archive_not_staged"}')
                return self._reply(
                    200,
                    body=(
                        b'{"id":"request","runs":[{"uid":"run","address":"demo/base@0",'
                        b'"experiment":"demo","rent":null,"state":"queued"}]}'
                    ),
                )
            self._reply(404)

        def do_PUT(self) -> None:  # noqa: N802
            path, _, query = self.path.partition("?")
            body = self._body()
            if (
                query != "signature=test"
                or self.headers["If-None-Match"] != "*"
                or self.headers["Content-Type"] != "application/octet-stream"
                or self.headers["x-amz-checksum-sha256"]
                != b64encode(sha256(body).digest()).decode()
            ):
                return self._reply(400)
            puts.append((path, body))
            if mode == "race":
                bucket[path] = archive  # A competing uploader won the conditional PUT.
                return self._reply(412)
            bucket[path] = body
            self._reply(200)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            client = ServerClient(ServerSigner(origin=origin, key=IssuerKey.generate()))
            job = Job(command="true", experiment="demo", repo=str(repo), revision=commit)
            if mode == "refused":
                with pytest.raises(EtudeError, match="source_storage_unavailable"):
                    client.launch(job, pool="local", rent="rental")
            else:
                assert client.launch(job, pool="local", rent="rental") == ("demo/base@0",)
                if mode in ("direct", "race"):
                    # A new launch of the same frozen commit never sends the bytes twice.
                    assert client.launch(job, pool="local", rent="rental") == ("demo/base@0",)
        finally:
            server.shutdown()
            worker.join()

    assert len(plans) == (2 if mode in ("direct", "race") else 1)
    assert all(
        (p.sha256, p.size_bytes, p.pool, p.rent) == (digest, len(archive), "local", "rental")
        for p in plans
    )
    if mode in ("direct", "race"):
        assert puts == [(f"/{storage}/sources/{digest}.tar", archive) for storage in storages]
        assert len(orders) == 2
        for wire in orders:
            assert len(wire) < 4096
            assert "source_archive" not in json.loads(wire)
            order = LaunchOrder.model_validate_json(wire)
            assert (order.source_archive_sha256, order.source_archive_size_bytes) == (
                digest,
                len(archive),
            )
    else:
        assert puts == []
        if mode == "refused":
            assert orders == []
        else:
            (wire,) = orders
            assert json.loads(wire).keys() == {
                "experiment",
                "pool",
                "rent",
                "runs",
                "source_archive",
                "declaration",
                "require_ceiling",
            }
            assert b64decode(json.loads(wire)["source_archive"]) == archive


def test_position_snapshot_publication_and_checkout(repository: tuple[Path, Path]) -> None:
    repo, origin = repository
    head = git(repo, "rev-parse", "HEAD")
    git(repo, "switch", "-c", "feature")
    (repo / "train").write_text("feature\n")
    git(repo, "commit", "-am", "Feature")
    parent = git(repo, "rev-parse", "HEAD")
    (repo / "train").write_text("staged\n")
    git(repo, "add", "train")
    (repo / "train").write_text("working\n")
    (repo / "new").write_text("new\n")
    (repo / "ignored").write_text("secret\n")
    index = (repo / ".git/index").read_bytes()
    url = fresh_database()
    scheduler = Scheduler(open_store(url), {})
    scheduler.add_pool(Pool(name="waiting"))
    (first,) = submit(scheduler, Job(command="true", max_hours=1, repo=str(repo)), "waiting")
    (second,) = submit(scheduler, Job(command="true", max_hours=1, repo=str(repo)), "waiting")
    run = scheduler._store.run(first)
    position = run.launch.source
    assert position is not None
    assert position.commit == scheduler._store.run(second).launch.spec.revision
    assert position.base_commit == head and position.base_subject == "Base training"
    assert position.base_date and position.ahead == 2 and position.release is not None
    assert position.release.startswith("v1-2-")
    assert position.branch == "feature" and position.base_branch == "main" and position.snapshot
    assert git(repo, "rev-parse", "HEAD") == parent
    assert (repo / ".git/index").read_bytes() == index
    assert git(origin, "rev-parse", f"refs/etude/runs/{first}") == position.commit
    assert not git(origin, "for-each-ref", f"refs/etude/runs/{second}")
    assert git(repo, "show", position.commit + ":train") == "working"
    assert "ignored" not in git(repo, "ls-tree", "--name-only", position.commit).splitlines()
    repo.rename(repo.with_name("moved"))
    recovered = checkout(run, repo.parent / "recovered")
    assert (recovered / "train").read_text() == "working\n"
    assert (recovered / "new").read_text() == "new\n"
    assert git(recovered, "rev-parse", "HEAD") == position.commit
    with pytest.raises(LauncherError, match="already exists"):
        checkout(run, recovered)
    assert open_store(url).run(first).launch.source == position


def test_explicit_revision_and_failed_push(repository: tuple[Path, Path]) -> None:
    repo, origin = repository
    head = git(repo, "rev-parse", "HEAD")
    (repo / "train").write_text("not part of explicit HEAD\n")
    scheduler = Scheduler(open_store(), {})
    scheduler.add_pool(Pool(name="waiting"))
    (id,) = submit(
        scheduler, Job(command="true", max_hours=1, repo=str(repo), revision="HEAD"), "waiting"
    )
    run = scheduler._store.run(id)
    assert (
        run.launch.spec.revision == head
        and run.launch.source is not None
        and not run.launch.source.snapshot
    )
    assert not git(origin, "for-each-ref", "refs/etude/runs")
    hook = origin / "hooks/pre-receive"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o700)
    with pytest.raises(LauncherError, match="git push failed"):
        submit(scheduler, Job(command="true", max_hours=1, repo=str(repo)), "waiting")
    assert [r.id for r in scheduler.runs(done=True)] == [id]


def test_local_only_snapshot(
    repository: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    repo, _ = repository
    git(repo, "remote", "remove", "origin")
    (repo / "new").write_text("retained locally\n")
    scheduler = Scheduler(open_store(), {})
    scheduler.add_pool(Pool(name="waiting"))
    (id,) = submit(scheduler, Job(command="true", max_hours=1, repo=str(repo)), "waiting")
    record = scheduler._store.run(id)
    assert record.launch.source is not None and record.launch.source.origin is None
    assert git(repo, "rev-parse", f"refs/etude/runs/{id}") == record.launch.spec.revision
    show_runs(scheduler.standing())
    assert "local-only" in capsys.readouterr().out
    assert (checkout(record, repo.parent / "copy") / "new").read_text() == "retained locally\n"


def test_a_local_only_tag_is_not_publication_on_origin(repository: tuple[Path, Path]) -> None:
    repo, _ = repository
    git(repo, "switch", "-c", "feature")
    (repo / "train").write_text("feature\n")
    git(repo, "commit", "-am", "Feature")
    scheduler = Scheduler(open_store(), {})
    scheduler.add_pool(Pool(name="waiting"))
    submit(scheduler, Job(command="true", max_hours=1, repo=str(repo)), "waiting")
    git(repo, "switch", "main")
    git(repo, "merge", "--squash", "feature")
    git(repo, "commit", "-m", "Squashed feature")
    squash = git(repo, "rev-parse", "HEAD")
    # A local-only tag must not be mistaken for publication on origin.
    git(repo, "tag", "unpublished")
    (new,) = submit(scheduler, Job(command="true", max_hours=1, repo=str(repo)), "waiting")
    assert git(repository[1], "rev-parse", f"refs/etude/runs/{new}") == squash


def test_the_source_line_counts_real_commits_and_names_the_branch() -> None:
    snapshot = SourcePosition(
        commit="e11053da6dfa" + "0" * 28,
        origin="git@example.invalid:me/repo.git",
        branch="distributed",
        base_branch="main",
        base_commit="6c7c5ac" + "0" * 33,
        base_date="2026-10-13",
        base_subject="Tune the learning rate",
        ahead=2,  # one real commit and the snapshot
        release="v0.1.0-3-ge11053d",
        snapshot=True,
    )
    assert line(snapshot, snapshot.commit) == (
        'e11053da6dfa on distributed, main@6c7c5ac "Tune the learning rate", '
        "v0.1.0 + 2, 1 commit ahead, plus uncommitted changes"
    )

    released = snapshot.model_copy(
        update={"snapshot": False, "ahead": 0, "release": "v0.1.0", "origin": None}
    )
    assert line(released, released.commit) == (
        'e11053da6dfa on distributed, main@6c7c5ac "Tune the learning rate", v0.1.0, local-only'
    )
    assert line(None, "abc123") == "abc123"
