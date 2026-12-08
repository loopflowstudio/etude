"""Receive evidence and control-plane requests, and serve the committed pages over HTTP."""

from __future__ import annotations

import json
import re
import signal
import socket
import sys
from contextlib import suppress
from datetime import UTC, datetime
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from math import isfinite
from threading import BoundedSemaphore
from types import FrameType
from urllib.parse import parse_qs, unquote, urlsplit

from psycopg import OperationalError
from psycopg.errors import CheckViolation, DataError, QueryCanceled
from pydantic import TypeAdapter, ValidationError

from etude.cache import Content
from etude.call import validation_message
from etude.deadline import limit_time, remaining
from etude.errors import EtudeError, LauncherError, explain, sanitize
from etude.identity import SAFE_NAME
from etude.launch.records import ExperimentCeiling, OnDemand, Pool, Provider, Storage, Target
from etude.launch.schemas import (
    LaunchAdmission,
    LaunchOrder,
    MachineHeartbeat,
    ObservationRequest,
    QuoteRequest,
    RentalOrder,
    SourceUploadPlan,
    SourceUploadRequest,
    SourceUploadTarget,
)
from etude.page import read_font_asset
from etude.push import (
    CLIENT_UPGRADE_REQUIRED,
    CLIENT_VERSION_HEADER,
    MACHINE_JOIN_ROUTE,
    MAX_FILE_BYTES,
    MAX_LAUNCH_REQUEST_BYTES,
    MAX_MACHINE_REQUEST_BYTES,
    MAX_OBSERVATION_BYTES,
    MAX_QUOTE_REQUEST_BYTES,
    AttemptGrant,
    AttemptObservation,
    ControlGrant,
    ControlMethod,
    ExperimentGrant,
    MachineGrant,
    MachineJoinRequest,
    MachineName,
    run_path,
    sdk_version,
    split_run_key,
)
from etude.server.control import PostgresLauncherStore, SpendingRefused, order_archive
from etude.server.pages import (
    REPORT_ROUTE,
    Pages,
    cached_report_page,
    report_error_page,
    report_page,
    waiting_run_page,
)
from etude.server.public_api import (
    public_experiments,
    public_leaderboard,
    public_notebook,
    public_page,
    public_reports,
)
from etude.server.reports import inject_lineage
from etude.server.sources import open_source_bucket, presign_source_put, verify_source
from etude.server.store import ServerStore, Snapshot
from etude.spec import Record
from etude.storage_timeout import StorageUnavailable

# Raise only after publishing a client that can speak the new contract.
MIN_CLIENT_VERSION: str | None = None
_FIRST_VERSIONED_CLIENT = (0, 7)
_SDK_VERSION = re.compile(
    r"([0-9]{1,9}\.[0-9]{1,9}\.[0-9]{1,9})(?:(?:a|b|rc)[0-9]+)?"
    r"(?:\.post[0-9]+)?(?:\.dev[0-9]+)?(?:\+[a-z0-9]+(?:\.[a-z0-9]+)*)?"
)

_DISCONNECTED = (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)
_MACHINE_ROUTE = re.compile(r"/api/machines/([^/]+)")
_PUBLIC_LEADERBOARD_ROUTE = re.compile(r"/api/public/v1/experiments/([^/]+)/leaderboard")
_PUBLIC_PAGE_ROUTE = re.compile(r"/api/public/v1/experiments/([^/]+)/page")
_NOTEBOOK_ROUTE = re.compile(r"/(?:experiments/([^/]+)/report|reports/([^/]+))\.ipynb")
_REPORT_SLUG_ROUTE = re.compile(r"/reports/([^/]+)")
_PUBLIC_CACHE = "public, max-age=30, stale-while-revalidate=300"
_FONT_CACHE = "public, max-age=31536000, immutable"
_FONT_ROUTE = re.compile(r"/static/fonts/([^/]+)")
_MACHINE_SOURCE_ROUTE = re.compile(r"/api/machines/([^/]+)/sources/([0-9a-f]{64})")
_SOURCE_UPLOAD_REQUEST_BYTES = 64 * 1024
_CANCEL_ROUTE = re.compile(r"/runs/([^/]+)/cancel")
_TERMINATE_ROUTE = re.compile(r"/machines/([^/]+)/terminate")
_TURN_ROUTE = re.compile(r"/machines/([^/]+)/(off|on)")
_RENT_ROUTE = re.compile(r"/api/ondemands/([^/]+)/rent")
_CONFIG_ROUTE = re.compile(r"/api/(storages|providers|ondemands|limits|pools)/([^/]+)")
_MACHINE_NAME = TypeAdapter(MachineName)
# Each read answers one request from one snapshot; its query names its filters.
_READS = {
    "/api/status": ("status", frozenset()),
    "/api/runs": ("runs", frozenset({"experiment", "job", "run", "done", "finishing"})),
    "/api/logs": ("logs", frozenset({"run", "machine", "experiment", "job"})),
    "/api/outputs": ("outputs", frozenset({"run"})),
    "/api/usage": ("usage", frozenset({"run", "machine"})),
    "/api/limits": ("measured_limits", frozenset({"experiment"})),
    "/api/machines": ("machines", frozenset({"all"})),
    "/api/reports": (
        "reports",
        frozenset({"experiment", "query", "verdict", "tag", "revisit", "has_revisit", "written"}),
    ),
}
type _GrantKind = type[AttemptGrant] | type[ExperimentGrant] | type[MachineGrant]
_EVIDENCE_ROUTES: dict[str, tuple[str, int, _GrantKind]] = {
    "/api/experiments": ("experiment", MAX_FILE_BYTES, ExperimentGrant),
    "/api/files": ("file", MAX_FILE_BYTES, AttemptGrant),
    "/api/attempts": ("attempt", MAX_OBSERVATION_BYTES, AttemptGrant),
}


def _security_headers(
    https: bool, referrer_policy: str = "no-referrer"
) -> tuple[tuple[str, str], ...]:
    headers = (
        ("X-Content-Type-Options", "nosniff"),
        ("Referrer-Policy", referrer_policy),
        ("X-Frame-Options", "SAMEORIGIN"),
    )
    if https:
        return (*headers, ("Strict-Transport-Security", "max-age=31536000; includeSubDomains"))
    return headers


def _query(target: str) -> dict[str, list[str]]:
    url = urlsplit(target)
    query = parse_qs(url.query, keep_blank_values=True, strict_parsing=bool(url.query))
    unknown = set(query) - _READS.get(url.path, ("", frozenset()))[1]
    if unknown:
        raise ValueError(f"unknown query fields: {', '.join(sorted(unknown))}")
    return query


def _one(query: dict[str, list[str]], name: str) -> str | None:
    values = query.get(name)
    if values is None:
        return None
    if len(values) != 1 or not values[0]:
        raise ValueError(f"name {name} once")
    return values[0]


def _release(version: str | None) -> tuple[int, ...] | None:
    match = _SDK_VERSION.fullmatch(version) if version and len(version) <= 64 else None
    return None if match is None else tuple(map(int, match[1].split(".")))


def listen_origin(host: str, port: int) -> str:
    return f"http://{host if host not in ('', '0.0.0.0') else '127.0.0.1'}:{port}"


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
        self.listen_origin = listen_origin(address[0], self.server_port)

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

    def send_response(
        self, code: int, message: str | None = None, *, referrer_policy: str = "no-referrer"
    ) -> None:
        super().send_response(code, message)
        headers = getattr(self, "headers", None)
        forwarded = headers is not None and headers.get("X-Forwarded-Proto", "").lower() == "https"
        for name, value in _security_headers(self.server.https or forwarded, referrer_policy):
            self.send_header(name, value)

    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if read := _READS.get(path):
            return self._control_request("GET", read[0])
        if path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        if font := _FONT_ROUTE.fullmatch(path):
            data = read_font_asset(unquote(font[1]))
            if data is None:
                return self._reply(404)
            return self._reply(200, data, "font/woff2", cache_control=_FONT_CACHE)
        if match := _MACHINE_SOURCE_ROUTE.fullmatch(path):
            if self.server.public:
                return self._reply(404)
            return self._machine_source(unquote(match[1]), match[2])
        self._respond(refresh=False)

    def _machine_source(self, machine: str, digest: str) -> None:
        """Send a joined machine the source archive one of its open attempts runs."""
        try:
            token = self._bearer("missing_server_grant")
            grant = MachineGrant.verify(token, self.server.store.issuer_key, self.server.origin)
            if grant.name != machine:
                raise EtudeError("server_grant_refused", 403)
            self._check_client_version(grant)
            with limit_time(self.server.request_timeout):
                body = self.server.store.machine_source(grant, digest)
        except EtudeError as error:
            return self._reply(error.status, error.code)
        except (TimeoutError, QueryCanceled):
            return self._reply(408, "server_request_timeout")
        except _DISCONNECTED:
            raise
        except Exception as error:
            print(explain(error), file=sys.stderr, flush=True)
            if isinstance(error, StorageUnavailable):
                return self._reply(503, "source_storage_unavailable")
            return self._reply(503, "Etude Server unavailable.")
        self._reply(200, body, "application/octet-stream")

    def _reply(
        self,
        status: int,
        body: str | bytes = "",
        media: str = "text/plain",
        *,
        cache_control: str = "no-store",
        cors: bool = False,
        referrer_policy: str = "no-referrer",
    ) -> None:
        data = body.encode() if isinstance(body, str) else body
        self.send_response(status, referrer_policy=referrer_policy)
        self.send_header("Content-Length", str(len(data)))
        content_type = (
            media
            if media.startswith(("font/", "application/octet-stream"))
            else f"{media}; charset=utf-8"
        )
        self.send_header("Content-Type", content_type)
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
        report = REPORT_ROUTE.fullmatch(path) or (
            _REPORT_SLUG_ROUTE.fullmatch(path)
            if path != "/reports/status" and not path.endswith(".ipynb")
            else None
        )
        try:
            if public and path == "/api/public/v1/experiments":
                with store.snapshot() as snapshot:
                    payload = public_experiments(snapshot).model_dump_json()
                return self._reply(200, payload, "application/json", cache_control=cache, cors=True)
            if public and path == "/api/public/v1/reports":
                with store.snapshot() as snapshot:
                    payload = public_reports(
                        snapshot,
                        experiment=query.get("experiment", [""])[0] or None,
                        query=query.get("query", [""])[0] or None,
                        tier=query.get("tier", [""])[0] or None,
                        verdict=query.get("verdict", [""])[0] or None,
                        tag=query.get("tag", [""])[0] or None,
                        summarizes=query.get("summarizes", [""])[0] or None,
                        revisit=query.get("revisit", [""])[0] or None,
                        has_revisit=query.get("has_revisit") == ["1"],
                        written=query.get("written") == ["1"],
                    ).model_dump_json()
                return self._reply(200, payload, "application/json", cache_control=cache, cors=True)
            if public and (page_match := _PUBLIC_PAGE_ROUTE.fullmatch(path)):
                with store.snapshot() as snapshot:
                    page_json = public_page(snapshot, page_match[1])
                if page_json is None:
                    return self._reply(404, "Not found.", cors=True)
                return self._reply(
                    200, page_json, "application/json", cache_control=cache, cors=True
                )
            if nb_match := _NOTEBOOK_ROUTE.fullmatch(path):
                nb_exp = nb_match[1] or nb_match[2]
                origin = self.server.origin or self.server.listen_origin
                with store.snapshot() as snapshot:
                    nb_json = public_notebook(snapshot, nb_exp, server_origin=origin)
                if nb_json is None:
                    return self._reply(404, "Not found.")
                return self._reply(
                    200,
                    nb_json,
                    "application/x-ipynb+json",
                    cache_control=cache,
                    cors=public,
                )
            if public and (leaderboard := _PUBLIC_LEADERBOARD_ROUTE.fullmatch(path)):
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
                    sources, summarized_by = snapshot.report_lineage(experiment)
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
                    if cached is not None:
                        html = inject_lineage(html, sources=sources, summarized_by=summarized_by)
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
                if ready:
                    html = inject_lineage(html, sources=sources, summarized_by=summarized_by)
                code = 200
            else:
                with store.snapshot() as snapshot:
                    pages = Pages(snapshot, public=public)

                    html = pages.browse(path, query, observe=observe)
                    code = 200 if html else 404
                    if (
                        html is None
                        and path.startswith("/runs/")
                        and not (
                            public and query.get("tab", [""])[0] in ("console", "config", "files")
                        )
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
            if public:
                return self._reply(code, "Unable to serve this page.")
            if report and rail is not None and not refresh:
                return self._reply(code, report_error_page(report[1], reason, rail), "text/html")
            return self._reply(code, reason)
        # A native form navigation needs its origin. Suppress referrers to other origins.
        controls = (
            not public
            and not report
            and (path == "/machines" or path.startswith(("/runs/", "/experiments/")))
        )
        self._reply(
            code,
            html or "Not found.",
            "text/html",
            cache_control=cache if code == 200 else "no-store",
            referrer_policy="same-origin" if controls else "no-referrer",
        )

    def do_POST(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == "/api/quote":
            return self._control_request("POST", "quote", limit=MAX_QUOTE_REQUEST_BYTES)
        if path == "/api/launch":
            return self._control_request("POST", "launch", limit=MAX_LAUNCH_REQUEST_BYTES)
        if path == "/api/source-uploads":
            return self._control_request(
                "POST", "source_uploads", limit=_SOURCE_UPLOAD_REQUEST_BYTES
            )
        if path == "/api/observation":
            return self._control_request("POST", "observe", limit=MAX_QUOTE_REQUEST_BYTES)
        if match := _RENT_ROUTE.fullmatch(path):
            return self._control_request(
                "POST", "rent", unquote(match[1]), limit=MAX_QUOTE_REQUEST_BYTES
            )
        control_path = path.removeprefix("/api")
        if match := _CANCEL_ROUTE.fullmatch(control_path):
            uid = unquote(match[1])
            if path != control_path:
                return self._control_request("POST", "cancel_run", uid)
            return self._browser_control("cancel", uid, run_path(uid))
        if match := _TERMINATE_ROUTE.fullmatch(control_path):
            name = unquote(match[1])
            if path != control_path:
                return self._control_request("POST", "terminate", name)
            return self._browser_control("terminate", name, "/machines")
        if match := _TURN_ROUTE.fullmatch(control_path):
            name = unquote(match[1])
            if path != control_path:
                return self._control_request("POST", match[2], name)
            return self._browser_control(match[2], name, "/machines")
        if self.path == MACHINE_JOIN_ROUTE:
            if self.server.public:
                return self._reply(404)
            return self._join()
        if REPORT_ROUTE.fullmatch(unquote(urlsplit(self.path).path)):
            if self.server.public:
                return self._reply(403, "server_public_read_only")
            if not self._same_origin():
                return self._reply(403, "server_report_origin_refused")
            return self._respond(refresh=True)
        if self.server.public:
            return self._reply(404)
        route = _EVIDENCE_ROUTES.get(self.path)
        if route is None:
            return self._reply(404)
        self._write(*route)

    def do_DELETE(self) -> None:  # noqa: N802
        if self.server.public:
            return self._reply(404)
        match = _CONFIG_ROUTE.fullmatch(urlsplit(self.path).path)
        if match is None or match[1] != "limits":
            return self._reply(404)
        self._control_request("DELETE", "unset_limit", unquote(match[2]))

    def do_PUT(self) -> None:  # noqa: N802
        if self.server.public:
            return self._reply(404)
        path = urlsplit(self.path).path
        if path == "/api/default":
            return self._control_request("PUT", "default", limit=MAX_MACHINE_REQUEST_BYTES)
        if match := _CONFIG_ROUTE.fullmatch(path):
            return self._control_request(
                "PUT", match[1], unquote(match[2]), limit=MAX_MACHINE_REQUEST_BYTES
            )
        match = _MACHINE_ROUTE.fullmatch(path)
        if match is None:
            return self._reply(404)
        self._write("machine", MAX_MACHINE_REQUEST_BYTES, MachineGrant, machine=unquote(match[1]))

    def _bearer(self, missing: str, *, invalid: str | None = None) -> str:
        headers = self.headers.get_all("Authorization")
        if not headers:
            raise EtudeError(missing, 401)
        scheme, _, token = headers[0].partition(" ")
        if len(headers) != 1 or scheme.lower() != "bearer" or not token:
            raise EtudeError(invalid or missing, 401)
        return token

    def _client_version(self) -> str | None:
        values = self.headers.get_all(CLIENT_VERSION_HEADER)
        return values[0] if values and len(values) == 1 else None

    def _check_client_version(
        self,
        credential: ControlGrant | MachineGrant | AttemptGrant | ExperimentGrant | str,
        *,
        admin: bool = False,
    ) -> None:
        minimum = MIN_CLIENT_VERSION
        if minimum is None:
            return
        floor = _release(minimum)
        assert floor is not None, "MIN_CLIENT_VERSION must be an etude-sdk release number"
        sent = self._client_version()
        release = _release(sent)
        if release is not None and release >= floor:
            return
        # Refusing here skips the normal operation's authorization transaction.
        store = self.server.store
        if isinstance(credential, str):
            store.check_join_token(credential)
        else:
            machine = credential.name if isinstance(credential, MachineGrant) else None
            store.check_grant(credential.kid, admin=admin, machine=machine)
        shown = sent if release is not None else "no version"
        raise EtudeError(
            CLIENT_UPGRADE_REQUIRED,
            426,
            detail=f"Etude Server requires etude-sdk>={minimum}; this client sent {shown}",
        )

    def _content_length(self, limit: int, *, too_large: str = "server_file_too_large") -> int:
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
            raise EtudeError(too_large, 413)
        return size

    def _read_json_body(self, size: int, evidence: str) -> bytes:
        if self.headers.get_content_type() != "application/json":
            raise EtudeError("expected_json", 415)
        data = self._read_body(size)
        if len(data) != size:
            raise EtudeError(f"incomplete_server_{evidence}", 422)
        return data

    def _browser_control(self, action: str, name: str, location: str) -> None:
        if self.server.public:
            return self._reply(403, "server_public_read_only")
        site = self.headers.get_all("Sec-Fetch-Site")
        if site not in (["same-origin"], ["none"]) or not self._same_origin():
            return self._reply(403, "server_origin_refused")
        try:
            with limit_time(self.server.request_timeout):
                if "Content-Length" in self.headers or "Transfer-Encoding" in self.headers:
                    self._content_length(0, too_large="payload_too_large")
                with self.server.store.control(grant=None) as control:
                    self._control(control, action, name, b"")
        except EtudeError as error:
            return self._reply(error.status, error.code)
        except (ValueError, LauncherError, DataError, CheckViolation):
            return self._reply(422, "invalid_request")
        except (TimeoutError, QueryCanceled):
            return self._reply(408, "server_request_timeout")
        except _DISCONNECTED:
            raise
        except Exception as error:
            print(explain(error), file=sys.stderr, flush=True)
            return self._reply(503, "server_unavailable")
        self.send_response(303)
        self.send_header("Location", location)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _control_request(
        self, method: ControlMethod, action: str, name: str = "", *, limit: int = 0
    ) -> None:
        if self.server.public:
            return self._reply(404)
        try:
            with limit_time(self.server.request_timeout):
                store = self.server.store
                token = self._bearer("missing_server_grant", invalid="invalid_server_grant")
                audience = self.server.origin or self.server.listen_origin
                grant = ControlGrant.verify(token, store.issuer_key, audience)
                if (grant.method, grant.path) != (method, self.path):
                    raise EtudeError("server_grant_refused", 403)
                # Quotes and observations carry structured questions, so they POST a read.
                read = method == "GET" or action in ("quote", "observe")
                admin = not read and action not in ("launch", "source_uploads", "cancel_run")
                self._check_client_version(grant, admin=admin)
                size = 0
                if limit or "Content-Length" in self.headers or "Transfer-Encoding" in self.headers:
                    size = self._content_length(limit, too_large="payload_too_large")
                data = self._read_body(size) if size else b""
                if len(data) != size:
                    raise EtudeError("incomplete_server_request", 422)
                if sha256(data).hexdigest() != grant.sha256:
                    raise EtudeError("server_grant_refused", 403)
                if limit and self.headers.get_content_type() != "application/json":
                    raise EtudeError("expected_json", 415)
                result: Record | SpendingRefused | None
                match action:
                    case "source_uploads":
                        result = self._plan_source_upload(
                            grant, SourceUploadRequest.model_validate_json(data)
                        )
                    case "launch":
                        result = self._launch(grant, LaunchOrder.model_validate_json(data))
                    case _:
                        with store.control(grant=grant, read=read, admin=admin) as control:
                            result = self._control(control, action, name, data)
                if isinstance(result, SpendingRefused):
                    raise result
                if isinstance(result, LaunchAdmission):
                    # After commit: the launch may have declared the experiment's report.
                    for experiment in sorted({run.experiment for run in result.runs}):
                        store.redraw_experiment(experiment)
        except SpendingRefused as error:
            details = error.limit.model_dump(mode="json", exclude={"estimated", "set_at"})
            return self._reply(
                error.status,
                json.dumps(
                    {
                        "code": error.code,
                        "message": error.detail,
                        **details,
                        "ask_usd": str(error.ask),
                    }
                ),
                "application/json",
            )
        except EtudeError as error:
            return self._control_error(error.status, error.code, error.detail)
        except (DataError, CheckViolation):
            return self._control_error(422, "invalid_request", None)
        except (ValueError, LauncherError) as error:
            detail = validation_message(error) if isinstance(error, ValidationError) else str(error)
            return self._control_error(422, "invalid_request", detail)
        except (TimeoutError, QueryCanceled):
            return self._reply(408, '{"code":"server_request_timeout"}', "application/json")
        except _DISCONNECTED:
            raise
        except Exception as error:
            print(explain(error), file=sys.stderr, flush=True)
            code = (
                "source_storage_unavailable"
                if isinstance(error, StorageUnavailable)
                else "server_unavailable"
            )
            return self._control_error(503, code, None)
        self._reply(
            200, result.model_dump_json() if result is not None else "{}", "application/json"
        )

    def _source_receipts(
        self, grant: ControlGrant, request: SourceUploadRequest
    ) -> dict[Storage, bool]:
        """Snapshot target definitions and receipts. Never hold them across bucket requests."""
        with self.server.store.control(grant=grant, read=True) as control:
            receipts = {}
            for storage in control.source_storages(request):
                size = control.source_upload_size(request.sha256, storage)
                if size is not None and size != request.size_bytes:
                    raise EtudeError("source_archive_size_mismatch", 422, detail=storage.name)
                receipts[storage] = size is not None
            return receipts

    def _plan_source_upload(
        self, grant: ControlGrant, request: SourceUploadRequest
    ) -> SourceUploadPlan:
        content = Content(sha256=request.sha256, size_bytes=request.size_bytes)
        targets = []
        for storage, confirmed in self._source_receipts(grant, request).items():
            key = storage.source_key(content.sha256)
            if not confirmed:
                bucket = open_source_bucket(storage)
                if not verify_source(bucket, key, content):
                    targets.append(presign_source_put(bucket, storage, content))
                    continue
            targets.append(SourceUploadTarget(storage=storage.name, key=key, present=True))
        return SourceUploadPlan(
            sha256=content.sha256, size_bytes=content.size_bytes, uploads=tuple(targets)
        )

    def _launch(self, grant: ControlGrant, order: LaunchOrder) -> LaunchAdmission | SpendingRefused:
        verified = []
        if order.source_archive_sha256 is not None:
            content = order_archive(order)
            assert isinstance(content, Content)
            request = SourceUploadRequest(
                sha256=content.sha256,
                size_bytes=content.size_bytes,
                pool=order.pool,
                rent=order.rent,
            )
            for storage, confirmed in self._source_receipts(grant, request).items():
                if confirmed:
                    continue
                if not verify_source(
                    open_source_bucket(storage), storage.source_key(content.sha256), content
                ):
                    raise EtudeError("source_archive_not_staged", 422, detail=storage.name)
                verified.append(storage)
        with self.server.store.control(grant=grant) as control:
            return control.submit_request(order, verified=verified)

    def _upgrade_hint(self) -> str | None:
        current = sdk_version()
        server = _release(current)
        if server is None:
            return None
        sent = self._client_version()
        release = _release(sent)
        if release is not None and release < server:
            older = sent
        elif CLIENT_VERSION_HEADER not in self.headers and server >= _FIRST_VERSIONED_CLIENT:
            older = "before " + ".".join(map(str, _FIRST_VERSIONED_CLIENT))
        else:
            return None
        return (
            f"this client (etude-sdk {older}) is older than the server ({current}); "
            "upgrade etude-sdk"
        )

    def _control_error(self, status: int, code: str, detail: str | None) -> None:
        body = {"code": code}
        if detail is not None:
            # Bound the sanitized line to fit the client's 4 KiB error read, including escapes.
            body["message"] = " ".join(sanitize(detail).split())[:300]
        if status == 422 and code == "invalid_request" and (advice := self._upgrade_hint()):
            body["message"] = f"{body['message']}; {advice}" if "message" in body else advice
        self._reply(status, json.dumps(body), "application/json")

    def _control(
        self, control: PostgresLauncherStore, action: str, name: str, data: bytes
    ) -> Record | SpendingRefused | None:
        now = datetime.now(UTC)
        query = _query(self.path)
        match action:
            case "status":
                return control.control_status(now)
            case "runs":
                return control.standings(
                    now,
                    experiment=_one(query, "experiment"),
                    job=_one(query, "job"),
                    runs=tuple(query.get("run", ())),
                    done=_one(query, "done") == "1",
                    finishing=_one(query, "finishing") == "1",
                )
            case "logs":
                return control.run_logs(
                    now,
                    run=_one(query, "run"),
                    machine=_one(query, "machine"),
                    experiment=_one(query, "experiment"),
                    job=_one(query, "job"),
                )
            case "outputs":
                run = _one(query, "run")
                if run is None:
                    raise ValueError("name run once")
                return control.run_files(now, run)
            case "usage":
                return control.usage(run=_one(query, "run"), machine=_one(query, "machine"))
            case "measured_limits":
                return control.measured_limits(now, _one(query, "experiment"))
            case "machines":
                return control.machine_statuses(now, ended=_one(query, "all") == "1")
            case "reports":
                return Snapshot(control.db).query_reports(
                    experiment=_one(query, "experiment"),
                    query=_one(query, "query"),
                    tier=_one(query, "tier"),
                    verdict=_one(query, "verdict"),
                    tag=_one(query, "tag"),
                    summarizes=_one(query, "summarizes"),
                    revisit=_one(query, "revisit"),
                    has_revisit=_one(query, "has_revisit") == "1",
                    written=_one(query, "written") == "1",
                )
            case "observe":
                return control.observe(
                    now, ObservationRequest.model_validate_json(data, extra="forbid")
                )
            case "unset_limit":
                control.unset_limit(name)
                return None
            case "default":
                target = Target.model_validate_json(data, extra="forbid")
                control.set_default_target(target)
                return target
            case "cancel":
                if not SAFE_NAME.fullmatch(name):
                    raise ValueError("invalid run UID")
                control.request_cancel(name, now)
                return None
            case "cancel_run":
                control.request_cancel(control.run_uid(name), now)
                return control.standings(now, runs=(name,))
            case "rent":
                return control.request_rental(
                    name, RentalOrder.model_validate_json(data, extra="forbid"), now
                )
            case "terminate":
                return control.request_terminate(_MACHINE_NAME.validate_python(name), now)
            case "off" | "on":
                control.turn_machine(_MACHINE_NAME.validate_python(name), off=action == "off")
                return None
            case "quote":
                return control.quote_request(
                    QuoteRequest.model_validate_json(data, extra="forbid"), now
                )
        body = json.loads(data)
        if not SAFE_NAME.fullmatch(name) or not isinstance(body, dict):
            raise ValueError("invalid named configuration")
        match action:
            case "storages":
                storage = Storage.model_validate({**body, "name": name}, extra="forbid")
                control.set_storage(storage)
                return storage
            case "providers":
                provider = Provider.model_validate({**body, "name": name}, extra="forbid")
                control.set_provider(provider)
                return provider
            case "ondemands":
                demand = OnDemand.model_validate({**body, "name": name}, extra="forbid")
                return control.set_ondemand(demand)
            case "pools":
                return control.set_pool(Pool.model_validate({**body, "name": name}, extra="forbid"))
            case "limits":
                ceiling = ExperimentCeiling.model_validate(
                    {**body, "experiment": name, "set_at": now}, extra="forbid"
                )
                control.set_limit(ceiling)
                return ceiling
        raise AssertionError(f"unknown control action {action}")

    def _join(self) -> None:
        try:
            token = self._bearer("missing_join_token")
            self._check_client_version(token)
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
            self._check_client_version(grant)
            size = self._content_length(limit)
            if evidence != "file":
                data = self._read_json_body(size, evidence)
                if isinstance(grant, ExperimentGrant):
                    self.server.store.accept_experiment(grant, data)
                elif isinstance(grant, MachineGrant):
                    reply = self.server.store.record_heartbeat(
                        grant, MachineHeartbeat.model_validate_json(data)
                    )
                    return self._reply(200, reply.model_dump_json(), "application/json")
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
