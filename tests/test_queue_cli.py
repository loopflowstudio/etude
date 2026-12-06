"""Verify the thin open-source `etude queue` and `etude inquiry` HTTP client commands."""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast

import pytest

from etude.cli import main
from etude.push import IssuerKey


class _StubServer(ThreadingHTTPServer):
    requests: list[tuple[str, str, dict[str, object] | None]]


class _StubHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        return

    def _record(self, method: str) -> None:
        size = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(size).decode()) if size else None
        server = cast(_StubServer, self.server)
        server.requests.append((method, self.path, body))
        now = datetime(2026, 12, 6, 19, 0, tzinfo=UTC).isoformat()
        # Include an additive field from a newer server to verify tolerant decoding.
        if self.path.startswith("/api/inquiries/"):
            reply: dict[str, object] = {
                "slug": "search",
                "title": "Neural Search",
                "status": "active",
                "owner": "wave:search",
                "compute_budget_usd": "200.00",
                "agent_budget_usd": "40.00",
                "compute_spent_usd": "0.00",
                "agent_spent_usd": "0.00",
                "updated_at": now,
                "future_server_field": True,
            }
        elif self.path == "/api/inquiries":
            reply = {
                "generated_at": now,
                "inquiries": [
                    {
                        "slug": "search",
                        "title": "Neural Search",
                        "status": "active",
                        "compute_spent_usd": "12.50",
                        "agent_spent_usd": "3.25",
                        "updated_at": now,
                    }
                ],
                "future_server_field": True,
            }
        elif self.path == "/api/agent-spend":
            reply = {
                "id": 7,
                "inquiry": "search",
                "queue_entry_id": "q_abc123",
                "owner": "task:06946b",
                "usd": "3.25",
                "tokens": 420000,
                "note": "smoke",
                "recorded_at": now,
                "future_server_field": True,
            }
        elif self.path.startswith("/api/queue") and method == "GET":
            reply = {
                "generated_at": now,
                "inquiries": [],
                "entries": [
                    {
                        "id": "q_abc123",
                        "inquiry": "search",
                        "title": "Entropy filter w384",
                        "hypothesis": "Beats top-k",
                        "ref": "abc1234:experiments/search.py",
                        "est_usd": "18.00",
                        "rank": 1,
                        "status": "queued",
                        "owner": "wave:search",
                        "created_by": "alice",
                        "created_at": now,
                        "updated_at": now,
                        "future_server_field": True,
                    }
                ],
            }
        else:
            reply = {
                "id": "q_abc123",
                "inquiry": "search",
                "title": "Entropy filter w384",
                "hypothesis": "Beats top-k",
                "ref": body.get("ref") if isinstance(body, dict) else None,
                "rank": (body.get("rank") or 1) if isinstance(body, dict) else 1,
                "status": (body.get("status") or "queued") if isinstance(body, dict) else "queued",
                "compute": body.get("compute") if isinstance(body, dict) else None,
                "owner": "wave:search",
                "created_by": "alice",
                "created_at": now,
                "updated_at": now,
                "future_server_field": True,
            }
        raw = json.dumps(reply).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:  # noqa: N802
        self._record("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._record("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._record("PUT")


def test_queue_and_inquiry_cli_commands(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _StubServer(("127.0.0.1", 0), _StubHandler)
    server.requests = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        origin = f"http://127.0.0.1:{server.server_port}"
        monkeypatch.setenv("ETUDE_SERVER_URL", origin)
        monkeypatch.setenv("ETUDE_SERVER_KEY", IssuerKey.generate().text())

        assert (
            main(
                [
                    "inquiry",
                    "set",
                    "search",
                    "--title",
                    "Neural Search",
                    "--compute-usd",
                    "200",
                    "--agent-usd",
                    "40",
                    "--owner",
                    "wave:search",
                ]
            )
            == 0
        )
        assert "search  active  Neural Search" in capsys.readouterr().out

        assert main(["inquiry", "list"]) == 0
        out = capsys.readouterr().out
        assert "gpu=$12.50  agent=$3.25" in out
        assert "read at " in out

        assert (
            main(
                [
                    "queue",
                    "add",
                    "--inquiry",
                    "search",
                    "--title",
                    "Entropy filter w384",
                    "--hypothesis",
                    "Beats top-k",
                    "--est-usd",
                    "18",
                ]
            )
            == 0
        )
        assert "q_abc123  #1  queued  unbuilt" in capsys.readouterr().out

        assert main(["queue", "ready", "q_abc123", "--ref", "abc1234:experiments/search.py"]) == 0
        assert "q_abc123  runnable  abc1234:experiments/search.py" in capsys.readouterr().out

        assert main(["queue", "board", "--runnable"]) == 0
        board_out = capsys.readouterr().out
        assert "#1  q_abc123  queued  runnable  search" in board_out
        assert "read at " in board_out

        assert main(["queue", "move", "q_abc123", "--rank", "1", "--note", "top priority"]) == 0
        assert "q_abc123  #1" in capsys.readouterr().out

        assert main(["queue", "dispatch", "q_abc123", "--pool", "home-h100"]) == 0
        assert "q_abc123  running  pool:home-h100" in capsys.readouterr().out

        assert (
            main(["inquiry", "spend", "--entry", "q_abc123", "--usd", "3.25", "--tokens", "420000"])
            == 0
        )
        assert "spend#7  $3.2500" in capsys.readouterr().out

        assert [r[:2] for r in server.requests] == [
            ("PUT", "/api/inquiries/search"),
            ("GET", "/api/inquiries"),
            ("POST", "/api/queue"),
            ("PUT", "/api/queue/q_abc123"),
            ("GET", "/api/queue?runnable=1"),
            ("PUT", "/api/queue/q_abc123"),
            ("PUT", "/api/queue/q_abc123"),
            ("POST", "/api/agent-spend"),
        ]
    finally:
        server.shutdown()
        thread.join(timeout=5)
