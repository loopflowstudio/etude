"""Receive authenticated attempt evidence and serve the committed pages over HTTP."""

from __future__ import annotations

import re
import signal
import socket
import sys
from contextlib import suppress
from datetime import datetime
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from math import isfinite
from threading import BoundedSemaphore
from types import FrameType
from urllib.parse import parse_qs, unquote, urlsplit

from psycopg import OperationalError

from etude.deadline import limit_time, remaining
from etude.errors import EtudeError, LauncherError, explain
from etude.push import (
    MACHINE_JOIN_ROUTE,
    MAX_FILE_BYTES,
    MAX_MACHINE_REQUEST_BYTES,
    MAX_OBSERVATION_BYTES,
    AttemptExit,
    AttemptGrant,
    AttemptObservation,
    ExperimentGrant,
    MachineGrant,
    MachineHeartbeat,
    MachineJoinRequest,
    split_run_key,
)
from etude.server.pages import (
    REPORT_ROUTE,
    Pages,
    cached_report_page,
    report_error_page,
    report_page,
    waiting_run_page,
)
from etude.server.public_api import public_experiments, public_leaderboard
from etude.server.store import ServerStore
from etude.storage_timeout import StorageUnavailable

_DISCONNECTED = (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)
_MACHINE_ROUTE = re.compile(r"/api/machines/([^/]+)")
_PUBLIC_LEADERBOARD_ROUTE = re.compile(r"/api/public/experiments/([^/]+)/leaderboard")
_PUBLIC_CACHE = "public, max-age=30, stale-while-revalidate=300"
type _GrantKind = type[AttemptGrant] | type[ExperimentGrant] | type[MachineGrant]
_EVIDENCE_ROUTES: dict[str, tuple[str, int, _GrantKind]] = {
    "/api/experiments": ("experiment", MAX_FILE_BYTES, ExperimentGrant),
    "/api/files": ("file", MAX_FILE_BYTES, AttemptGrant),
    "/api/attempts": ("attempt", MAX_OBSERVATION_BYTES, AttemptGrant),
    "/api/attempts/exit": ("exit", MAX_OBSERVATION_BYTES, AttemptGrant),
}


def _security_headers(https: bool) -> tuple[tuple[str, str], ...]:
    headers = (
        ("X-Content-Type-Options", "nosniff"),
        ("Referrer-Policy", "no-referrer"),
        ("X-Frame-Options", "SAMEORIGIN"),
    )
    if https:
        return (*headers, ("Strict-Transport-Security", "max-age=31536000; includeSubDomains"))
    return headers


class EtudeServer(ThreadingHTTPServer):
    def __init__(
        self,
        address: tuple[str, int],
        store: ServerStore,
        origin: str | None,
        *,
        request_timeout: float,
        request_limit: int,
        public: bool = False,
    ) -> None:
        if not isfinite(request_timeout) or request_timeout <= 0 or request_limit < 1:
            raise ValueError("server request limits must be positive and finite")
        self.store = store
        self.origin = origin
        self.https = bool(origin and urlsplit(origin).scheme == "https")
        self.public = public
        self.request_timeout = request_timeout
        self._requests = BoundedSemaphore(request_limit)
        super().__init__(address, _ServerHandler)
        if not self.https and not ip_address(str(self.server_address[0])).is_loopback:
            self.server_close()
            raise ValueError(
                "set ETUDE_SERVER_URL to the server's public HTTPS origin to bind publicly"
            )
        host = address[0] if address[0] not in ("", "0.0.0.0") else "127.0.0.1"
        self.listen_origin = f"http://{host}:{self.server_port}"

    def process_request(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        assert isinstance(request, socket.socket)
        if not self._requests.acquire(blocking=False):
            # Never wait on a client from the accept loop or create a thread to turn it away.
            request.setblocking(False)
            with suppress(OSError):
                request.sendall(
                    b"HTTP/1.0 503 Service Unavailable\r\nConnection: close\r\n"
                    b"Content-Length: 0\r\n"
                    + b"".join(
                        f"{name}: {value}\r\n".encode("ascii")
                        for name, value in _security_headers(self.https)
                    )
                    + b"\r\n"
                )
            self.shutdown_request(request)
            return
        try:
            request.settimeout(self.request_timeout)
            super().process_request(request, client_address)
        except BaseException:
            self._requests.release()
            raise

    def process_request_thread(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._requests.release()

    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        # A reload, closed tab or cancelled fetch drops its connection mid-reply.
        if isinstance(sys.exc_info()[1], (*_DISCONNECTED, TimeoutError)):
            return
        super().handle_error(request, client_address)


def serve(server: EtudeServer) -> None:
    stopping = False

    def stop_server(signum: int, frame: FrameType | None) -> None:
        # Finish handing off the request before leaving the accept loop.
        nonlocal stopping
        stopping = True

    previous = {
        signum: signal.signal(signum, stop_server) for signum in (signal.SIGTERM, signal.SIGINT)
    }
    server.timeout = 0.5
    try:
        print(f"{server.listen_origin}/  ({server.store.database.description})", flush=True)
        while not stopping:
            server.handle_request()
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


class _ServerHandler(BaseHTTPRequestHandler):
    server: EtudeServer

    def send_response(self, code: int, message: str | None = None) -> None:
        super().send_response(code, message)
        headers = getattr(self, "headers", None)
        forwarded = headers is not None and headers.get("X-Forwarded-Proto", "").lower() == "https"
        for name, value in _security_headers(self.server.https or forwarded):
            self.send_header(name, value)

    def do_GET(self) -> None:  # noqa: N802
        if urlsplit(self.path).path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        self._respond(refresh=False)

    def _reply(
        self,
        status: int,
        body: str | bytes = "",
        media: str = "text/plain",
        *,
        cache_control: str = "no-store",
        cors: bool = False,
    ) -> None:
        data = body.encode() if isinstance(body, str) else body
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Content-Type", media + "; charset=utf-8")
        self.send_header("Cache-Control", cache_control)
        if cors:
            self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: object) -> None:
        pass

    def _same_origin(self) -> bool:
        # A proxy's public origin comes from configuration, never from forwarded headers.
        source = self.headers.get_all("Origin")
        if source is None:
            source = self.headers.get_all("Referer")
        if not source or len(source) != 1:
            return False
        try:
            sent = urlsplit(source[0])
            expected = urlsplit(self.server.origin or self.server.listen_origin)
            default_port = 443 if expected.scheme == "https" else 80
            return (
                sent.scheme == expected.scheme
                and sent.hostname == expected.hostname
                and (sent.port if sent.port is not None else default_port)
                == (expected.port or default_port)
                and sent.username is None
            )
        except ValueError:
            return False

    def _read_body(self, size: int) -> bytes:
        body = bytearray()
        try:
            with limit_time(self.server.request_timeout):
                while len(body) < size:
                    self.connection.settimeout(remaining())
                    # Each read returns after at most one socket read, even with trickling input.
                    chunk = self.rfile.read1(min(size - len(body), 64 * 1024))
                    if not chunk:
                        break
                    body.extend(chunk)
        except TimeoutError:
            raise EtudeError("server_request_timeout", 408) from None
        finally:
            self.connection.settimeout(self.server.request_timeout)
        return bytes(body)

    def _respond(self, *, refresh: bool) -> None:
        url = urlsplit(self.path)
        if url.path == "/healthz":
            return self._reply(200, "ok")
        query = parse_qs(url.query)
        path = unquote(url.path)
        observe = query.get("observe") == ["1"]
        store = self.server.store
        public = self.server.public
        cache = _PUBLIC_CACHE if (public and not observe) else "no-store"
        html: str | None
        rail: str | None = None
        report = REPORT_ROUTE.fullmatch(path)
        try:
            if path == "/api/public/experiments":
                with store.snapshot() as snapshot:
                    payload = public_experiments(snapshot).model_dump_json()
                return self._reply(200, payload, "application/json", cache_control=cache, cors=True)
            if leaderboard := _PUBLIC_LEADERBOARD_ROUTE.fullmatch(path):
                with store.snapshot() as snapshot:
                    found = public_leaderboard(snapshot, leaderboard[1])
                if found is None:
                    return self._reply(404, "Not found.", cors=True)
                return self._reply(
                    200,
                    found.model_dump_json(),
                    "application/json",
                    cache_control=cache,
                    cors=True,
                )
            if report:
                experiment = report[1]
                with store.snapshot() as snapshot:
                    ready = snapshot.report_ready(experiment)
                    cached = snapshot.cached_report(experiment) if public else None
                    rail = (
                        ""
                        if query.get("embed") == ["1"]
                        else Pages(snapshot, public=public).rail("/reports")
                    )
                if ready is None:
                    return self._reply(404)
                if public:
                    html = cached_report_page(
                        experiment, cached[1] if cached is not None else None, rail, observe
                    )
                    report_cache = cache if cached is not None else "no-store"
                    return self._reply(200, html, "text/html", cache_control=report_cache)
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
                    pages = Pages(snapshot, public=public)

                    html = pages.browse(path, query, observe=observe)
                    code = 200 if html else 404
                    if (
                        html is None
                        and path.startswith("/runs/")
                        and not (public and query.get("tab") == ["console"])
                    ):
                        html = waiting_run_page(
                            path.removeprefix("/runs/"),
                            pages.rail("/"),
                        )
        except _DISCONNECTED:
            raise
        except (Exception, SystemExit) as error:
            reason = explain(error)
            print(reason, file=sys.stderr, flush=True)
            unavailable = isinstance(error, (OperationalError, StorageUnavailable))
            code = 503 if unavailable else 500
            if report and rail is not None and not refresh:
                return self._reply(code, report_error_page(report[1], reason, rail), "text/html")
            return self._reply(code, reason)
        self._reply(
            code,
            html or "Not found.",
            "text/html",
            cache_control=cache if code == 200 else "no-store",
        )

    def do_POST(self) -> None:  # noqa: N802
        if self.path == MACHINE_JOIN_ROUTE:
            return self._join()
        if REPORT_ROUTE.fullmatch(unquote(urlsplit(self.path).path)):
            if self.server.public:
                return self._reply(403, "server_public_read_only")
            if not self._same_origin():
                return self._reply(403, "server_report_origin_refused")
            return self._respond(refresh=True)
        route = _EVIDENCE_ROUTES.get(self.path)
        if route is None:
            return self._reply(404)
        self._write(*route)

    def do_PUT(self) -> None:  # noqa: N802
        match = _MACHINE_ROUTE.fullmatch(urlsplit(self.path).path)
        if match is None:
            return self._reply(404)
        self._write("machine", MAX_MACHINE_REQUEST_BYTES, MachineGrant, machine=unquote(match[1]))

    def _bearer(self, missing: str) -> str:
        scheme, _, token = self.headers.get("Authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise EtudeError(missing, 401)
        return token

    def _content_length(self, limit: int) -> int:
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
        if len(digits) > len(str(limit)) or (size := int(digits)) > limit:
            raise EtudeError("server_file_too_large", 413)
        return size

    def _read_json_body(self, size: int, evidence: str) -> bytes:
        if self.headers.get_content_type() != "application/json":
            raise EtudeError("expected_json", 415)
        data = self._read_body(size)
        if len(data) != size:
            raise EtudeError(f"incomplete_server_{evidence}", 422)
        return data

    def _join(self) -> None:
        try:
            token = self._bearer("missing_join_token")
            data = self._read_json_body(self._content_length(MAX_MACHINE_REQUEST_BYTES), "join")
            request = MachineJoinRequest.model_validate_json(data)
            membership = self.server.store.exchange_join_token(token, request)
        except EtudeError as error:
            return self._reply(error.status, error.code)
        except ValueError:
            return self._reply(422, "invalid_server_join")
        except _DISCONNECTED:
            raise
        except Exception as error:
            print(explain(error), file=sys.stderr, flush=True)
            return self._reply(503, "Etude Server unavailable.")
        self._reply(200, membership.model_dump_json(), "application/json")

    def _write(
        self, evidence: str, limit: int, kind: _GrantKind, *, machine: str | None = None
    ) -> None:
        try:
            token = self._bearer("missing_server_grant")
            grant = kind.verify(token, self.server.store.issuer_key, self.server.origin)
            if isinstance(grant, MachineGrant) and grant.name != machine:
                raise EtudeError("server_grant_refused", 403)
            size = self._content_length(limit)
            if evidence != "file":
                data = self._read_json_body(size, evidence)
                if isinstance(grant, ExperimentGrant):
                    self.server.store.accept_experiment(grant, data)
                elif isinstance(grant, MachineGrant):
                    self.server.store.record_heartbeat(
                        grant, MachineHeartbeat.model_validate_json(data)
                    )
                elif evidence == "exit":
                    if not grant.repair or grant.attempt_number is None:
                        raise EtudeError("server_repair_grant_required", 403)
                    self.server.store.accept_exit(grant, AttemptExit.model_validate_json(data))
                else:
                    self.server.store.accept_observation(
                        grant, AttemptObservation.model_validate_json(data)
                    )
                return self._reply(200)
            if self.headers.get_content_type() != "application/octet-stream":
                raise EtudeError("expected_binary_file", 415)
            key = self.headers.get("X-Etude-Key", "")
            digest = self.headers.get("X-Etude-Sha256", "")
            modified = datetime.fromisoformat(self.headers.get("X-Etude-Modified-At", ""))
            split_run_key(key)
            if modified.utcoffset() is None:
                raise EtudeError("invalid_server_file", 422)
            body = self._read_body(size)
            if len(body) != size or sha256(body).hexdigest() != digest:
                raise EtudeError("server_file_digest_mismatch", 422)
            assert isinstance(grant, AttemptGrant)
            self.server.store.accept_file(grant, key, digest, modified, body)
        except EtudeError as error:
            return self._reply(error.status, error.code)
        except (ValueError, LauncherError):
            return self._reply(422, f"invalid_server_{evidence}")
        except _DISCONNECTED:
            raise
        except Exception as error:
            print(explain(error), file=sys.stderr, flush=True)
            return self._reply(503, "Etude Server unavailable.")
        self._reply(200)
