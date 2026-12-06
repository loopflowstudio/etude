"""Tests for checkpoint publishing (`hf://`, `file://`) and outbound machine telemetry."""

from __future__ import annotations

import base64
import json
import threading
from datetime import UTC, datetime
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Literal

import pytest

from etude import publish_checkpoint
from etude.artifacts import stage_artifact
from etude.cache import Cache
from etude.cli import main
from etude.errors import EtudeError
from etude.hardware import sample_telemetry
from etude.launch.schemas import MachineHeartbeat
from etude.push import (
    MachineGPU,
    MachineHardware,
    Telemetry,
)
from etude.records import PinnedArtifact
from etude.server.machines import MachineRow, _JoinedMachine, render_machines


class _MockHubState:
    def __init__(self, *, mode: Literal["regular", "lfs"]) -> None:
        self.mode = mode
        self.requests: list[tuple[str, str]] = []
        self.files: dict[str, bytes] = {}
        self.lfs_blobs: dict[str, bytes] = {}
        self.commit_oid = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2"
        self.last_auth: str | None = None


def _start_mock_hub(mode: Literal["regular", "lfs"]) -> tuple[ThreadingHTTPServer, _MockHubState]:
    state = _MockHubState(mode=mode)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def _send_json(self, code: int, payload: object) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:  # noqa: N802
            state.requests.append(("POST", self.path))
            state.last_auth = self.headers.get("Authorization")
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            if "/preupload/" in self.path:
                req = json.loads(raw.decode("utf-8"))
                files = [{"path": item["path"], "uploadMode": state.mode} for item in req["files"]]
                self._send_json(200, {"files": files})
                return
            if self.path.endswith("/info/lfs/objects/batch"):
                req = json.loads(raw.decode("utf-8"))
                obj = req["objects"][0]
                addr = self.server.server_address
                assert isinstance(addr, tuple)
                host, port = str(addr[0]), int(addr[1])
                href = f"http://{host}:{port}/lfs-upload/{obj['oid']}"
                self._send_json(
                    200,
                    {
                        "objects": [
                            {
                                "oid": obj["oid"],
                                "size": obj["size"],
                                "actions": {
                                    "upload": {"href": href, "header": {}},
                                    "verify": {
                                        "href": f"http://{host}:{port}/lfs-verify",
                                        "header": {},
                                    },
                                },
                            }
                        ]
                    },
                )
                return
            if self.path == "/lfs-verify":
                self._send_json(200, {"ok": True})
                return
            if "/commit/" in self.path:
                for line in raw.decode("utf-8").splitlines():
                    if not line.strip():
                        continue
                    op = json.loads(line)
                    if op["key"] == "file":
                        val = op["value"]
                        state.files[val["path"]] = base64.b64decode(val["content"])
                    elif op["key"] == "lfsFile":
                        val = op["value"]
                        state.files[val["path"]] = state.lfs_blobs[val["oid"]]
                self._send_json(200, {"commitOid": state.commit_oid})
                return
            self._send_json(404, {"error": "unknown route"})

        def do_PUT(self) -> None:  # noqa: N802
            state.requests.append(("PUT", self.path))
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            oid = self.path.rsplit("/", 1)[-1]
            state.lfs_blobs[oid] = body
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            state.requests.append(("GET", self.path))
            marker = f"/resolve/{state.commit_oid}/"
            if marker in self.path:
                rel = self.path.split(marker, 1)[1]
                if rel in state.files:
                    body = state.files[rel]
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("ETag", f'"{sha256(body).hexdigest()}"')
                    self.end_headers()
                    self.wfile.write(body)
                    return
            self.send_response(404)
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, state


@pytest.mark.parametrize("mode", ["regular", "lfs"])
def test_publish_checkpoint_to_hf_and_stage_round_trip(
    tmp_path: Path, mode: Literal["regular", "lfs"]
) -> None:
    ckpt = tmp_path / "manabot-v4.safetensors"
    payload = b"safetensors-weights-payload-" * 64
    ckpt.write_bytes(payload)

    server, state = _start_mock_hub(mode)
    try:
        addr = server.server_address
        assert isinstance(addr, tuple)
        endpoint = f"http://{addr[0]!s}:{int(addr[1])}"
        pinned = publish_checkpoint(
            ckpt,
            "hf://manabot/season1/checkpoints/v4.safetensors",
            name="weights",
            metadata={"run": "season1/ppo@0", "step": 1000000, "license": "MIT"},
            token="hf_test_secret_token",
            hf_endpoint=endpoint,
        )
        assert pinned.name == "weights"
        assert pinned.bytes == len(payload)
        assert pinned.sha256 == sha256(payload).hexdigest()
        assert pinned.uri == f"hf://manabot/season1@{state.commit_oid}/checkpoints/v4.safetensors"
        assert state.last_auth == "Bearer hf_test_secret_token"
        assert state.files["checkpoints/v4.safetensors"] == payload
        card = json.loads(state.files["checkpoints/v4.safetensors.etude.json"].decode("utf-8"))
        assert card["artifact"]["sha256"] == pinned.sha256
        assert card["metadata"]["step"] == 1000000

        # Counting assertion: regular = preupload + commit (2); lfs = preupload + batch + put + verify + commit (5).
        expected_calls = 2 if mode == "regular" else 5
        assert len(state.requests) == expected_calls

        # Round-trip: stage the commit-pinned artifact back through Etude's cache!
        cache = Cache(tmp_path / "cache")
        staged = stage_artifact(
            pinned,
            cache=cache,
            holder="test-publish",
            staging_dir=tmp_path / "staged",
            hf_endpoint=endpoint,
        )
        assert staged.read_bytes() == payload
        assert len(state.requests) == expected_calls + 1
    finally:
        server.shutdown()
        server.server_close()


def test_publish_checkpoint_requires_hf_token_without_leaking_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ckpt = tmp_path / "weights.bin"
    ckpt.write_bytes(b"abc")
    monkeypatch.delenv("HF_TOKEN", raising=False)
    monkeypatch.delenv("HUGGING_FACE_HUB_TOKEN", raising=False)

    with pytest.raises(EtudeError) as exc_info:
        publish_checkpoint(ckpt, "hf://manabot/season1/weights.bin")
    assert exc_info.value.code == "hf_token_missing"

    # Reject non-loopback plaintext HTTP endpoints so HF_TOKEN is never sent unencrypted.
    with pytest.raises(EtudeError) as http_exc:
        publish_checkpoint(
            ckpt,
            "hf://manabot/season1/weights.bin",
            token="hf_secret",
            hf_endpoint="http://hub.example.com",
        )
    assert http_exc.value.code == "insecure_hf_endpoint"

    # Reject non-loopback plaintext HTTP artifact URIs during staging.
    plain_art = PinnedArtifact(
        name="weights.bin",
        uri="http://cdn.example.com/weights.bin",
        sha256=sha256(b"abc").hexdigest(),
        bytes=3,
    )
    with pytest.raises(EtudeError) as art_exc:
        stage_artifact(
            plain_art,
            cache=Cache(tmp_path / "cache"),
            holder="plain-http",
            staging_dir=tmp_path / "staged",
        )
    assert art_exc.value.code == "insecure_artifact_uri"


def test_hf_stage_strips_authorization_on_cross_origin_redirect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = b"redirected-lfs-weights"
    cdn_auth_seen: list[str | None] = []
    hub_auth_seen: list[str | None] = []

    class CdnHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_GET(self) -> None:  # noqa: N802
            cdn_auth_seen.append(self.headers.get("Authorization"))
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    cdn = ThreadingHTTPServer(("127.0.0.1", 0), CdnHandler)
    cdn_addr = cdn.server_address
    assert isinstance(cdn_addr, tuple)
    cdn_url = f"http://{cdn_addr[0]!s}:{int(cdn_addr[1])}/blob"

    class HubHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_GET(self) -> None:  # noqa: N802
            hub_auth_seen.append(self.headers.get("Authorization"))
            self.send_response(302)
            self.send_header("Location", cdn_url)
            self.send_header("Content-Length", "0")
            self.end_headers()

    hub = ThreadingHTTPServer(("127.0.0.1", 0), HubHandler)
    hub_addr = hub.server_address
    assert isinstance(hub_addr, tuple)
    hub_endpoint = f"http://{hub_addr[0]!s}:{int(hub_addr[1])}"
    cdn_thread = threading.Thread(target=cdn.serve_forever, daemon=True)
    hub_thread = threading.Thread(target=hub.serve_forever, daemon=True)
    cdn_thread.start()
    hub_thread.start()
    try:
        monkeypatch.setenv("HF_TOKEN", "hf_never_leak_to_cdn")
        pinned = PinnedArtifact(
            name="weights.bin",
            uri=f"hf://manabot/season1@{'a' * 40}/weights.bin",
            sha256=sha256(payload).hexdigest(),
            bytes=len(payload),
        )
        staged = stage_artifact(
            pinned,
            cache=Cache(tmp_path / "cache"),
            holder="redirect-test",
            staging_dir=tmp_path / "staged",
            hf_endpoint=hub_endpoint,
        )
        assert staged.read_bytes() == payload
        assert hub_auth_seen == ["Bearer hf_never_leak_to_cdn"]
        assert cdn_auth_seen == [None]
    finally:
        hub.shutdown()
        hub.server_close()
        cdn.shutdown()
        cdn.server_close()


def test_publish_checkpoint_to_file_and_cli_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ckpt = tmp_path / "model.bin"
    ckpt.write_bytes(b"checkpoint-bytes")
    dest = tmp_path / "published" / "model.bin"

    code = main(["publish", "checkpoint", str(ckpt), "--to", dest.as_uri(), "--json"])
    assert code == 0
    out = capsys.readouterr().out.strip()
    parsed = json.loads(out)
    assert parsed["name"] == "model.bin"
    assert parsed["sha256"] == sha256(b"checkpoint-bytes").hexdigest()
    assert parsed["bytes"] == len(b"checkpoint-bytes")
    assert dest.read_bytes() == b"checkpoint-bytes"


def test_outbound_telemetry_sampling_and_private_machines_render() -> None:
    sample = sample_telemetry(timeout=2.0)
    # Never induces load; on POSIX hosts cpu_load_1m and memory_total_mb are non-negative when present.
    if sample.cpu_load_1m is not None:
        assert sample.cpu_load_1m >= 0.0
    if sample.memory_total_mb is not None:
        assert sample.memory_total_mb > 0.0

    telemetry = Telemetry(
        cpu_load_1m=3.5,
        memory_used_mb=65536.0,
        memory_total_mb=262144.0,
        gpu_util_percent=87.0,
        gpu_memory_used_mb=20480.0,
        gpu_memory_total_mb=81920.0,
    )
    hb = MachineHeartbeat(
        labels=("h100",),
        hardware=MachineHardware(
            cpus=32,
            memory_gb=256.0,
            accelerator="cuda",
            gpus=(MachineGPU(name="NVIDIA H100", count=1, memory_gb=80.0),),
        ),
        telemetry=telemetry,
    )
    decoded = MachineHeartbeat.model_validate_json(hb.model_dump_json())
    assert decoded.telemetry == telemetry

    now = datetime.now(UTC)
    row = MachineRow(
        name="gpu-box-1",
        observed_hardware=hb.hardware,
        heartbeat=_JoinedMachine(
            labels=hb.labels,
            telemetry=telemetry,
            seen_at=now,
            ended_at=None,
            off=False,
        ),
        rental=None,
        supply=None,
        runs=(),
    )
    html = render_machines([row], now)
    assert "GPU 87%" in html
    assert "VRAM 20.0/80.0 GB" in html
    assert "RAM 64.0/256.0 GB" in html
    assert "load 3.50" in html
