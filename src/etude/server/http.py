"""Receive authenticated attempt evidence and machine announcements, and serve their pages."""

from __future__ import annotations

import re
import signal
import socket
import sys
from datetime import datetime
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from types import FrameType
from typing import Literal
from urllib.parse import parse_qs, unquote, urlsplit

from psycopg import OperationalError

from etude.cache import ContentMismatch
from etude.errors import EtudeError, LauncherError, explain
from etude.push import (
    MAX_BLOCK_REQUEST_BYTES,
    MAX_FILE_BYTES,
    MAX_MACHINE_REQUEST_BYTES,
    MAX_OBSERVATION_BYTES,
    AttemptExit,
    AttemptObservation,
    MachineAnnouncement,
    MachineGrant,
    SealedBlock,
    ServerGrant,
    split_run_key,
)
from etude.server.pages import (
    EXPERIMENT_ROUTE,
    REPORT_ROUTE,
    Pages,
    report_error_page,
    report_page,
    waiting_run_page,
)
from etude.server.store import ServerStore
from etude.storage_timeout import StorageUnavailable

_DISCONNECTED = (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)
_MACHINE_ROUTE = re.compile(r"/api/machines/([^/]+)")

type _Push = Literal["file", "block", "attempt", "exit", "machine"]
_PUSH_LIMITS: dict[_Push, int] = {
    "file": MAX_FILE_BYTES,
    "block": MAX_BLOCK_REQUEST_BYTES,
    "attempt": MAX_OBSERVATION_BYTES,
    "exit": MAX_OBSERVATION_BYTES,
    "machine": MAX_MACHINE_REQUEST_BYTES,
}


class EtudeServer(ThreadingHTTPServer):
    def __init__(
        self,
        address: tuple[str, int],
        store: ServerStore,
        origin: str | None,
    ) -> None:
        self.store = store
        self.origin = origin
        super().__init__(address, _ServerHandler)
        if origin is None and not ip_address(str(self.server_address[0])).is_loopback:
            self.server_close()
            raise ValueError("set ETUDE_SERVER_URL to the server's public origin to bind publicly")
        host = address[0] if address[0] not in ("", "0.0.0.0") else "127.0.0.1"
        self.listen_origin = f"http://{host}:{self.server_port}"

    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        # A reload, closed tab or cancelled fetch drops its connection mid-reply.
        if isinstance(sys.exc_info()[1], _DISCONNECTED):
            return
        super().handle_error(request, client_address)


def serve(server: EtudeServer) -> None:
    def stop_server(signum: int, frame: FrameType | None) -> None:
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, stop_server)
    try:
        print(server.listen_origin + "/", flush=True)
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        signal.signal(signal.SIGTERM, previous)


class _ServerHandler(BaseHTTPRequestHandler):
    server: EtudeServer

    def do_GET(self) -> None:  # noqa: N802
        if urlsplit(self.path).path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        self._respond(refresh=False)

    def _reply(self, status: int, body: str | bytes = "", media: str = "text/plain") -> None:
        data = body.encode() if isinstance(body, str) else body
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Content-Type", media + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: object) -> None:
        pass

    def _respond(self, *, refresh: bool) -> None:
        url = urlsplit(self.path)
        if url.path == "/healthz":
            return self._reply(200, "ok")
        query = parse_qs(url.query)
        path = unquote(url.path)
        observe = query.get("observe") == ["1"]
        store = self.server.store
        html: str | None
        rail: str | None = None
        report = REPORT_ROUTE.fullmatch(path)
        try:
            # A new declaration in the watched folder opens at its URL without visiting /reports.
            experiment_page = EXPERIMENT_ROUTE.fullmatch(path)
            if not observe and (
                report
                or path == "/reports"
                or (experiment_page and experiment_page[1] not in store.files)
            ):
                store.refresh_files()
            if report:
                experiment = report[1]
                with store.snapshot() as snapshot:
                    ready = snapshot.report_ready(experiment, declared=experiment in store.files)
                    rail = "" if query.get("embed") == ["1"] else Pages(snapshot).rail("/reports")
                if ready is None:
                    return self._reply(404)
                if refresh and not ready:
                    return self._reply(404, "Waiting for run files.")
                # Release the read transaction before building a missing or explicitly refreshed report.
                html = report_page(
                    experiment,
                    ready,
                    rail,
                    observe,
                    lambda: store.report(experiment, refresh=refresh),
                )
                code = 200
            else:
                with store.snapshot() as snapshot:
                    pages = Pages(snapshot)

                    html = pages.browse(path, query, store.files, observe=observe)
                    code = 200 if html else 404
                    if html is None and path.startswith("/runs/"):
                        html = waiting_run_page(
                            path.removeprefix("/runs/"),
                            pages.rail("/"),
                        )
        except _DISCONNECTED:
            raise
        except (Exception, SystemExit) as error:
            reason = explain(error)
            print(reason, file=sys.stderr, flush=True)
            unavailable = isinstance(error, (OperationalError, StorageUnavailable, ContentMismatch))
            code = 503 if unavailable else 500
            if report and rail is not None and not refresh:
                return self._reply(code, report_error_page(report[1], reason, rail), "text/html")
            return self._reply(code, reason)
        self._reply(code, html or "Not found.", "text/html")

    def do_POST(self) -> None:  # noqa: N802
        if REPORT_ROUTE.fullmatch(unquote(urlsplit(self.path).path)):
            return self._respond(refresh=True)
        match self.path:
            case "/api/files":
                self._write("file")
            case "/api/blocks":
                self._write("block")
            case "/api/attempts":
                self._write("attempt")
            case "/api/attempts/exit":
                self._write("exit")
            case _:
                self._reply(404)

    def do_PUT(self) -> None:  # noqa: N802
        match = _MACHINE_ROUTE.fullmatch(urlsplit(self.path).path)
        if match is None:
            return self._reply(404)
        self._write("machine", machine=unquote(match[1]))

    def _body_size(self, kind: _Push) -> int:
        sizes = self.headers.get_all("Content-Length")
        if (
            not sizes
            or len(sizes) != 1
            or not sizes[0].isascii()
            or not sizes[0].isdecimal()
            or "Transfer-Encoding" in self.headers
        ):
            raise EtudeError("content_length_required", 411)
        digits = sizes[0].lstrip("0") or "0"
        limit = _PUSH_LIMITS[kind]
        if len(digits) > len(str(limit)) or (size := int(digits)) > limit:
            raise EtudeError("server_file_too_large", 413)
        return size

    def _json_body(self, kind: _Push) -> bytes:
        size = self._body_size(kind)
        if self.headers.get_content_type() != "application/json":
            raise EtudeError("expected_json", 415)
        data = self.rfile.read(size)
        if len(data) != size:
            raise EtudeError(f"incomplete_server_{kind}", 422)
        return data

    def _write(self, kind: _Push, *, machine: str | None = None) -> None:
        try:
            scheme, _, token = self.headers.get("Authorization", "").partition(" ")
            if scheme.lower() != "bearer":
                raise EtudeError("missing_server_grant", 401)
            if kind == "machine":
                assert machine is not None
                machine_grant = MachineGrant.verify(
                    token, self.server.store.public_key, self.server.origin, machine
                )
                self.server.store.accept_machine(
                    machine_grant, MachineAnnouncement.model_validate_json(self._json_body(kind))
                )
                return self._reply(200)
            grant = ServerGrant.verify(token, self.server.store.public_key, self.server.origin)
            if kind == "block":
                self.server.store.accept_block(
                    grant, SealedBlock.model_validate_json(self._json_body(kind))
                )
                return self._reply(200)
            if kind == "attempt":
                self.server.store.accept_observation(
                    grant, AttemptObservation.model_validate_json(self._json_body(kind))
                )
                return self._reply(200)
            if kind == "exit":
                data = self._json_body(kind)
                if grant.repair != sha256(data).hexdigest():
                    raise EtudeError("server_repair_grant_required", 403)
                self.server.store.accept_exit(grant, AttemptExit.model_validate_json(data))
                return self._reply(200)
            size = self._body_size(kind)
            if self.headers.get_content_type() != "application/octet-stream":
                raise EtudeError("expected_binary_file", 415)
            key = self.headers.get("X-Etude-Key", "")
            digest = self.headers.get("X-Etude-Sha256", "")
            modified = datetime.fromisoformat(self.headers.get("X-Etude-Modified-At", ""))
            split_run_key(key)
            if modified.utcoffset() is None:
                raise EtudeError("invalid_server_file", 422)
            body = self.rfile.read(size)
            if len(body) != size or sha256(body).hexdigest() != digest:
                raise EtudeError("server_file_digest_mismatch", 422)
            self.server.store.accept_file(grant, key, digest, modified, body)
        except EtudeError as error:
            return self._reply(error.status, error.code)
        except (ValueError, LauncherError):
            return self._reply(422, f"invalid_server_{kind}")
        except _DISCONNECTED:
            raise
        except Exception as error:
            print(explain(error), file=sys.stderr, flush=True)
            return self._reply(503, "Etude Server unavailable.")
        self._reply(200)
