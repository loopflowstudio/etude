"""Tests for external `Entrant` records, `hf://` artifact staging, routing and isolation."""

from __future__ import annotations

import hashlib
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import cast

import pytest
from pydantic import JsonValue, ValidationError

from etude.artifacts import PinnedArtifact, parse_hf_uri, resolve_hf_url, stage_artifacts
from etude.cache import Cache, ContentMismatch
from etude.call import Function
from etude.errors import EtudeError
from etude.eval.match import environment
from etude.eval.query import statsdb
from etude.eval.records import (
    Code,
    ContainerRuntime,
    Entrant,
    EntrantMetadata,
    Match,
    ResourceLimits,
    RoundRobin,
    UvRuntime,
    compose,
    player_entrants,
    restore,
)
from etude.eval.sandbox import (
    EntrantFault,
    _uv_build_env,
    build_container_command,
    open_entrants,
)
from etude.eval.schedule import Scheduled, bucket_matches, ordered
from etude.eval.tournament import evaluating
from etude.records import Record
from tests.eval.entrant_game import play_entrant_batch

_LOCK_SHA = "a" * 64
_WEIGHTS_SHA = "b" * 64
_IMAGE_DIGEST = "sha256:" + "c" * 64


class _WrappedEntrant(Record):
    over: Entrant
    budget: int


class _MockHfServer:
    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = files
        self.requests: list[str] = []
        self.auth_headers: list[str | None] = []


@contextmanager
def _serve_hf(files: dict[str, bytes]) -> Iterator[tuple[str, _MockHfServer]]:
    state = _MockHfServer(files)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            state.requests.append(self.path)
            state.auth_headers.append(self.headers.get("Authorization"))
            body = state.files.get(self.path)
            if body is None:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", f'"{hashlib.sha256(body).hexdigest()}"')
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            del format, args

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host = server.server_address[0]
    port = server.server_address[1]
    host_text = host.decode("ascii") if isinstance(host, bytes) else host
    try:
        yield f"http://{host_text}:{port}", state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)


def _make_uv_bot(
    directory: Path,
    *,
    module_name: str,
    body: str,
    author: str,
    name: str,
    release: str,
    artifacts: tuple[PinnedArtifact, ...] = (),
    config: dict[str, JsonValue] | None = None,
) -> Entrant:
    directory.mkdir(parents=True, exist_ok=True)
    lock_bytes = f"# test lock for {name}\n".encode()
    (directory / "uv.lock").write_bytes(lock_bytes)
    (directory / f"{module_name}.py").write_text(body)
    return Entrant(
        author=author,
        name=name,
        release=release,
        runtime=UvRuntime(
            source=str(directory),
            revision=f"rev-{name}-{release}",
            entrypoint=f"{module_name}:handle",
            lock_sha256=hashlib.sha256(lock_bytes).hexdigest(),
        ),
        artifacts=artifacts,
        config=config or {},
        compute_class="cpu-scripted",
    )


def test_entrant_key_ignores_mirrors_and_display_metadata() -> None:
    artifact_r2 = PinnedArtifact(
        name="weights/policy.safetensors",
        uri="r2://manabot/policies/jace-v4.safetensors",
        sha256=_WEIGHTS_SHA,
        bytes=1024,
    )
    artifact_hf = artifact_r2.model_copy(
        update={"uri": "hf://ryansaxe/jace@0123456789abcdef/policy.safetensors"}
    )
    a = Entrant(
        author="ryansaxe",
        name="jace",
        release="v4",
        runtime=UvRuntime(
            source="https://github.com/ryansaxe/jace.git",
            revision="0123456789abcdef",
            entrypoint="jace.policy:handle",
            lock_sha256=_LOCK_SHA,
        ),
        artifacts=(artifact_r2,),
        config={"temperature": 0.5},
        compute_class="raw-gpu",
        metadata=EntrantMetadata(
            repo="https://github.com/ryansaxe/jace",
            license="MIT",
            description="first description",
            submitted_at=datetime(2026, 12, 4, tzinfo=UTC),
        ),
    )
    b = a.model_copy(
        update={
            "runtime": a.runtime.model_copy(update={"source": "https://mirror.example/jace.git"}),
            "artifacts": (artifact_hf,),
            "metadata": EntrantMetadata(description="updated description"),
        }
    )
    assert a.key == b.key
    assert a.label == "ryansaxe/jace:v4"

    # Match keys stay identical when weights move from R2 to Hugging Face.
    m_a = Match(players=(a, Code(name="heuristic")), index=0)
    m_b = Match(players=(b, Code(name="heuristic")), index=0)
    assert m_a.key == m_b.key

    # Changing execution facts changes the key.
    changed_config = a.model_copy(update={"config": {"temperature": 1.0}})
    changed_class = a.model_copy(update={"compute_class": "search-5s"})
    changed_sha = a.model_copy(
        update={"artifacts": (artifact_hf.model_copy(update={"sha256": "d" * 64}),)}
    )
    assert len({a.key, changed_config.key, changed_class.key, changed_sha.key}) == 4


def test_entrant_validation_rejects_unsafe_artifacts_and_unpinned_containers() -> None:
    with pytest.raises(ValidationError):
        PinnedArtifact(name="../escape.bin", uri="file:///tmp/x", sha256=_WEIGHTS_SHA, bytes=1)
    with pytest.raises(ValidationError):
        PinnedArtifact(name="/abs.bin", uri="file:///tmp/x", sha256=_WEIGHTS_SHA, bytes=1)
    with pytest.raises(ValidationError):
        PinnedArtifact(name="ok.bin", uri="ftp://example.com/x", sha256=_WEIGHTS_SHA, bytes=1)
    with pytest.raises(ValidationError):
        ContainerRuntime(image="ghcr.io/ryansaxe/jace", digest="latest")
    dup = PinnedArtifact(name="weights.bin", uri="file:///tmp/x", sha256=_WEIGHTS_SHA, bytes=1)
    with pytest.raises(ValidationError):
        Entrant(
            author="a",
            name="b",
            release="v1",
            runtime=ContainerRuntime(image="ghcr.io/a/b", digest=_IMAGE_DIGEST),
            artifacts=(dup, dup),
        )


def test_entrant_works_in_composition_and_match_json_roundtrip() -> None:
    entrant = Entrant(
        author="ryansaxe",
        name="jace",
        release="v1",
        runtime=ContainerRuntime(image="ghcr.io/ryansaxe/jace", digest=_IMAGE_DIGEST),
        compute_class="raw-gpu",
    )
    player = compose(_WrappedEntrant(over=entrant, budget=16))
    match = Match(players=(player, entrant), index=0)
    reloaded = Match.model_validate_json(match.model_dump_json())
    assert reloaded.key == match.key
    assert player_entrants(reloaded.players[0]) == (entrant,)
    restored = cast(_WrappedEntrant, restore(reloaded.players[0]))
    assert restored.over == entrant
    assert restored.budget == 16


def test_hf_uri_parsing_and_cached_download_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ref = parse_hf_uri("hf://ryansaxe/jace@rev123/weights/model.safetensors")
    assert ref.repo_type == "model"
    assert ref.owner == "ryansaxe"
    assert ref.repo == "jace"
    assert ref.revision == "rev123"
    assert ref.path == "weights/model.safetensors"
    assert (
        resolve_hf_url(ref, endpoint="https://hf.example")
        == "https://hf.example/ryansaxe/jace/resolve/rev123/weights/model.safetensors"
    )

    dataset_ref = parse_hf_uri("hf://datasets/manabot/tla-pools@abc123/corpus.json")
    assert dataset_ref.repo_type == "dataset"
    assert (
        resolve_hf_url(dataset_ref, endpoint="https://hf.example")
        == "https://hf.example/datasets/manabot/tla-pools/resolve/abc123/corpus.json"
    )

    with pytest.raises(EtudeError):
        parse_hf_uri("hf://ryansaxe/jace/model.safetensors")  # missing @revision
    with pytest.raises(EtudeError):
        parse_hf_uri("hf://ryansaxe/jace@rev123/../secret")

    payload = b"safetensors-mock-bytes-v1"
    digest = hashlib.sha256(payload).hexdigest()
    pinned = PinnedArtifact(
        name="model.safetensors",
        uri="hf://ryansaxe/jace@rev123/weights/model.safetensors",
        sha256=digest,
        bytes=len(payload),
    )
    cache = Cache(tmp_path / "cache")
    monkeypatch.setenv("HF_TOKEN", "hf_test_secret_token")
    with _serve_hf({"/ryansaxe/jace/resolve/rev123/weights/model.safetensors": payload}) as (
        endpoint,
        server,
    ):
        first = stage_artifacts(
            (pinned,), tmp_path / "stage1", holder="h1", cache=cache, hf_endpoint=endpoint
        )
        assert first["model.safetensors"].read_bytes() == payload
        assert len(server.requests) == 1
        assert server.auth_headers == ["Bearer hf_test_secret_token"]

        # Second staging reuses verified content in Etude's cache with zero HTTP calls.
        second = stage_artifacts(
            (pinned,), tmp_path / "stage2", holder="h2", cache=cache, hf_endpoint=endpoint
        )
        assert second["model.safetensors"].read_bytes() == payload
        assert len(server.requests) == 1

        # Digest mismatch fails verification and never stages corrupt bytes.
        bad = pinned.model_copy(update={"sha256": "0" * 64})
        with pytest.raises(ContentMismatch):
            stage_artifacts(
                (bad,), tmp_path / "stage3", holder="h3", cache=cache, hf_endpoint=endpoint
            )


def test_bucket_matches_and_ordered_preserve_entrant_locality() -> None:
    e1 = Entrant(
        author="a",
        name="bot1",
        release="v1",
        runtime=ContainerRuntime(image="ghcr.io/a/bot1", digest=_IMAGE_DIGEST),
        artifacts=(
            PinnedArtifact(name="w.bin", uri="file:///tmp/w1", sha256=_WEIGHTS_SHA, bytes=500),
        ),
    )
    e2 = Entrant(
        author="b",
        name="bot2",
        release="v1",
        runtime=ContainerRuntime(image="ghcr.io/b/bot2", digest="sha256:" + "d" * 64),
        artifacts=(PinnedArtifact(name="w.bin", uri="file:///tmp/w2", sha256="e" * 64, bytes=700),),
    )
    anchor = Code(name="heuristic")
    m1 = Match(players=(e1, anchor), index=0)
    m2 = Match(players=(e2, anchor), index=0)
    m3 = Match(players=(e1, anchor), index=1)

    seq = list(ordered([m1, m2, m3]))
    # m1 and m3 share entrant e1 so ordered() groups them adjacently.
    assert [m.key for m in seq] == [m1.key, m3.key, m2.key]

    fn = Function(module="tests.eval.entrant_game", name="play_entrant_batch")
    buckets = bucket_matches([(fn, True, "env", Scheduled(0, m)) for m in (m1, m2, m3)])
    assert len(buckets) == 2
    assert buckets[0].key.entrants == frozenset({e1.key})
    assert buckets[0].checkpoint_bytes == 500
    assert buckets[1].key.entrants == frozenset({e2.key})
    assert buckets[1].checkpoint_bytes == 700


def test_build_container_command_enforces_hardening() -> None:
    entrant = Entrant(
        author="ryansaxe",
        name="jace",
        release="v2",
        runtime=ContainerRuntime(
            image="ghcr.io/ryansaxe/jace",
            digest=_IMAGE_DIGEST,
            command=("--serve",),
        ),
        config={"beam": 4},
        compute_class="raw-gpu",
    )
    limits = ResourceLimits(max_cpus=4.0, max_memory_mb=4096, allow_gpu=True, pids_limit=128)
    cmd = build_container_command(
        entrant,
        socket_dir=Path("/tmp/sock"),
        artifacts_dir=Path("/tmp/art"),
        limits=limits,
        container_name="etude-entrant-test",
        device="cuda",
    )
    assert cmd[:6] == ["docker", "run", "--rm", "--init", "--name", "etude-entrant-test"]
    assert "--user" in cmd
    assert "--cpus" in cmd and "4" in cmd
    assert "--network=none" in cmd
    assert "--read-only" in cmd
    assert "--cap-drop=ALL" in cmd
    assert "--security-opt=no-new-privileges:true" in cmd
    assert "type=bind,source=/tmp/art,target=/entrant/artifacts,readonly" in cmd
    assert "type=bind,source=/tmp/sock,target=/run/etude" in cmd
    assert "--memory" in cmd and "4096m" in cmd
    assert "--pids-limit" in cmd and "128" in cmd
    assert "--gpus" in cmd and "all" in cmd
    assert f"ghcr.io/ryansaxe/jace@{_IMAGE_DIGEST}" in cmd
    assert cmd[-1] == "--serve"


def test_uv_build_env_strips_host_secrets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETUDE_SERVER_KEY", "etudekey_secret")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "aws-secret")
    monkeypatch.setenv("R2_API_TOKEN", "r2-secret")
    monkeypatch.setenv("HF_TOKEN", "hf-secret")
    env = _uv_build_env(tmp_path / "venv")
    assert env["UV_PROJECT_ENVIRONMENT"] == str(tmp_path / "venv")
    for secret in ("ETUDE_SERVER_KEY", "AWS_SECRET_ACCESS_KEY", "R2_API_TOKEN", "HF_TOKEN"):
        assert secret not in env


def test_isolated_uv_entrants_play_round_robin_end_to_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    weights_a = b"10"
    weights_b = b"3"
    art_a = PinnedArtifact(
        name="bias.txt",
        uri="hf://jack/manabot@rev1/bias.txt",
        sha256=hashlib.sha256(weights_a).hexdigest(),
        bytes=len(weights_a),
    )
    art_b = PinnedArtifact(
        name="bias.txt",
        uri="hf://ryan/jace@rev2/bias.txt",
        sha256=hashlib.sha256(weights_b).hexdigest(),
        bytes=len(weights_b),
    )
    bot_code = """
import json, os
from pathlib import Path

def handle(payload: bytes) -> bytes:
    # Stray stdout must never corrupt the Unix-socket channel.
    print("noisy entrant stdout line", flush=True)
    req = json.loads(payload)
    cfg = json.loads(os.environ["ETUDE_ENTRANT_CONFIG"])
    art = Path(os.environ["ETUDE_ENTRANT_ARTIFACTS_DIR"]) / "bias.txt"
    bias = float(art.read_text().strip())
    leaked = any(
        k in os.environ
        for k in ("ETUDE_SERVER_KEY", "AWS_SECRET_ACCESS_KEY", "HF_TOKEN")
    )
    bid = bias + float(cfg.get("bonus", 0)) + (req["seed"] % 3)
    return json.dumps({"bid": bid, "leaked_secret": leaked}).encode()
"""
    entrant_a = _make_uv_bot(
        tmp_path / "bot_a",
        module_name="bot_a_mod",
        body=bot_code,
        author="jack",
        name="manabot",
        release="v1",
        artifacts=(art_a,),
        config={"bonus": 1.0},
    )
    entrant_b = _make_uv_bot(
        tmp_path / "bot_b",
        module_name="bot_b_mod",
        body=bot_code,
        author="ryan",
        name="jace",
        release="v1",
        artifacts=(art_b,),
        config={"bonus": 0.0},
    )

    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "etude_home"))
    monkeypatch.setenv("ETUDE_SERVER_KEY", "super-secret-operator-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "super-secret-aws-key")
    monkeypatch.setenv("HF_TOKEN", "super-secret-hf-token")

    hf_files = {
        "/jack/manabot/resolve/rev1/bias.txt": weights_a,
        "/ryan/jace/resolve/rev2/bias.txt": weights_b,
    }
    with _serve_hf(hf_files) as (endpoint, server):
        monkeypatch.setenv("TEST_HF_ENDPOINT", endpoint)
        tournament = RoundRobin(
            name="season-0-smoke",
            environment=environment("entrant-smoke"),
            games=4,
            base_seed=7,
        )
        runs_dir = tmp_path / "runs"
        with evaluating(
            tournament,
            experiment="magic-s0",
            enter=(entrant_a, entrant_b),
            directory=runs_dir,
        ) as active:
            result = active.play_batch(play_entrant_batch, workers=1)

        assert result.played == 4
        assert result.skipped == 0
        # Each artifact downloaded at most once across all 4 matches in the batch.
        assert len(server.requests) == 2

        with statsdb("magic-s0", runs_dir) as db:
            rows = db.sql(
                "select p.name, p.kind, avg(s.won) as win_rate, max(s.leaked_secret::int) as leaked "
                "from scores s "
                "join seats st using (run, match, seat) "
                "join players p on p.player = st.player "
                "group by p.name, p.kind order by p.name"
            ).fetchall()
        assert rows == [
            ("jace", "entrant", 0.0, 0),
            ("manabot", "entrant", 1.0, 0),
        ]


def test_sandbox_isolates_timeouts_crashes_and_lock_mismatches(tmp_path: Path) -> None:
    slow_bot = _make_uv_bot(
        tmp_path / "slow",
        module_name="slow_mod",
        body="import time\ndef handle(payload: bytes) -> bytes:\n    time.sleep(2.0)\n    return payload\n",
        author="a",
        name="slow",
        release="v1",
    )
    crash_bot = _make_uv_bot(
        tmp_path / "crash",
        module_name="crash_mod",
        body="import sys\ndef handle(payload: bytes) -> bytes:\n    sys.stderr.write('boom_detail\\n')\n    sys.exit(2)\n",
        author="a",
        name="crash",
        release="v1",
    )
    good_bot = _make_uv_bot(
        tmp_path / "good",
        module_name="good_mod",
        body="def handle(payload: bytes) -> bytes:\n    return payload[::-1]\n",
        author="a",
        name="good",
        release="v1",
    )

    cache = Cache(tmp_path / "cache")
    env_root = tmp_path / "envs"

    # Timeout faults only the slow entrant; peer entrant keeps working cleanly.
    with open_entrants(
        (slow_bot, good_bot),
        limits=ResourceLimits(max_decision_seconds=0.15, startup_seconds=10.0),
        cache=cache,
        env_root=env_root,
    ) as channels:
        assert channels[good_bot.key].request(b"abc") == b"cba"
        with pytest.raises(EntrantFault) as exc_info:
            channels[slow_bot.key].request(b"abc")
        assert exc_info.value.code == "entrant_timeout"
        assert exc_info.value.entrant_key == slow_bot.key
        # Peer channel is unaffected and reports usage stats.
        assert channels[good_bot.key].request(b"1234") == b"4321"
        usage = channels[good_bot.key].stats()
        assert usage.calls == 2
        assert usage.max_decision_ms >= 0.0

    # Crash surfaces entrant_crashed with sanitized stderr detail.
    with open_entrants(
        (crash_bot,),
        limits=ResourceLimits(max_decision_seconds=5.0, startup_seconds=10.0),
        cache=cache,
        env_root=env_root,
    ) as channels:
        with pytest.raises(EntrantFault) as crash_info:
            channels[crash_bot.key].request(b"hi")
        assert crash_info.value.code == "entrant_crashed"
        assert "boom_detail" in str(crash_info.value)

    # Tampered uv.lock is rejected before launching.
    bad_lock = good_bot.model_copy(
        update={"runtime": good_bot.runtime.model_copy(update={"lock_sha256": "0" * 64})}
    )
    with pytest.raises(EtudeError) as lock_err:
        with open_entrants((bad_lock,), cache=cache, env_root=env_root):
            pass
    assert lock_err.value.code == "entrant_lock_mismatch"
