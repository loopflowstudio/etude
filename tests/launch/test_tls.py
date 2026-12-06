"""Exercise the handshake through the launcher's real HTTP and WSS paths."""

import json
import ssl
import subprocess
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
from websockets.sync.server import ServerConnection, serve

from etude.aws import Keys
from etude.cache import Cache
from etude.deadline import limit_time
from etude.errors import EtudeError, sanitize
from etude.launch.errors import ProviderUnavailable
from etude.launch.logging import publish
from etude.launch.provisioner.providers.colab.http import execute_in_kernel
from etude.launch.provisioner.providers.http import send_to_provider
from etude.push import IssuerKey, ServerSigner, operator_request
from etude.s3 import Bucket
from etude.storage import S3Storage
from etude.storage_timeout import StorageUnavailable
from etude.tls import tls_context
from etude.transport import send_http


@pytest.fixture(params=[ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3])
def tls_server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> Iterator[ssl.SSLContext]:
    config = tmp_path / "loopback.cnf"
    config.write_text(
        "[req]\ndistinguished_name=dn\nx509_extensions=extensions\nprompt=no\n"
        "[dn]\nCN=loopback test\n[extensions]\nsubjectAltName=IP:127.0.0.1\n"
    )
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-new",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-config",
            str(config),
            "-days",
            "1",
            "-out",
            str(cert),
            "-keyout",
            str(key),
        ],
        check=True,
        capture_output=True,
        timeout=10,
    )
    monkeypatch.setenv("SSL_CERT_FILE", str(cert))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    tls_context.cache_clear()
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    context.minimum_version = context.maximum_version = request.param
    try:
        yield context
    finally:
        tls_context.cache_clear()


def test_operator_request_requires_tls_13_and_refuses_redirects(tls_server: ssl.SSLContext) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/api/status":
                self.send_response(302)
                self.send_header("Location", "/api/redirected")
                self.end_headers()
            else:
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"{}")

        def log_message(self, format: str, *args: object) -> None:
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.socket = tls_server.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            signer = ServerSigner(f"https://127.0.0.1:{server.server_port}", IssuerKey.generate())
            if tls_server.maximum_version == ssl.TLSVersion.TLSv1_2:
                with pytest.raises(ssl.SSLError):
                    operator_request(signer, "GET", "/api/status", seconds=3)
            else:
                with pytest.raises(EtudeError) as refused:
                    operator_request(signer, "GET", "/api/status", seconds=3)
                assert refused.value.status == 302
        finally:
            server.shutdown()
            thread.join()


def test_https_provider_storage_and_log_publication(
    tls_server: ssl.SSLContext, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    received: list[bytes] = []
    objects: dict[str, bytes] = {}
    log = tmp_path / "worker.log"
    log.write_text("worker failed\n")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/redirect":
                self.send_response(301)
                self.send_header("Location", f"http://{self.headers['Host']}/run/model")
                self.end_headers()
                return
            if "list-type=2" in self.path:
                self.send_response(200)
                self.end_headers()
                self.wfile.write(
                    b"<ListBucketResult><Contents><Key>run/model</Key></Contents></ListBucketResult>"
                )
                return
            body = objects.get(self.path)
            requested = self.headers.get("Range")
            if self.path == "/missing":
                self.send_response(404)
                self.end_headers()
                return
            if body is not None and requested == "bytes=4-20":
                self.send_response(206)
                self.send_header("Content-Range", f"bytes 4-{len(body) - 1}/{len(body)}")
                body = body[4:]
                self.send_header("Content-Length", str(len(body)))
            else:
                self.send_response(200)
            self.end_headers()
            self.wfile.write(body if body is not None else b"ok")

        def do_PUT(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/run/model":
                objects[self.path] = body
                self.send_response(200)
                self.end_headers()
                return
            received.append(body)
            self.send_response(204)
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.socket = tls_server.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        host = f"127.0.0.1:{server.server_port}"
        url = f"https://{host}/?signed=fixture-signature"
        wire = Bucket("bucket", "us-east-1", Keys(access_key="a", secret_key="s"), host=host)
        bucket = S3Storage(wire, cache=Cache(tmp_path / "bucket-cache"))
        try:
            with limit_time(5):
                publish(log, url)
                if tls_server.maximum_version == ssl.TLSVersion.TLSv1_3:
                    assert send_to_provider("GET", url, None, {}).body == b"ok"
                    assert (
                        send_to_provider("GET", f"https://{host}/redirect", None, {}).status == 301
                    )
                    assert send_http("GET", url, None, {}).body == b"ok"
                    bucket.put("run/model", b"weights")
                    assert bucket.get("run/model") == b"weights"
                    assert bucket.get_range("run/model", 4, 17) == b"hts"
                    assert bucket.keys("run/") == ["run/model"]
                    with pytest.raises(FileNotFoundError):
                        bucket.get_range("missing", 0, 1)
                    with pytest.raises(StorageUnavailable, match="301"):
                        bucket.get("redirect")
                    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "missing.pem"))
                    tls_context.cache_clear()
                    reason = "CERTIFICATE_VERIFY_FAILED"
                else:
                    reason = "TLSV1_ALERT_PROTOCOL_VERSION"
                with pytest.raises(ProviderUnavailable) as provider:
                    send_to_provider("GET", url, None, {})
                with pytest.raises(StorageUnavailable) as storage:
                    send_http("GET", url, None, {})
                with pytest.raises(StorageUnavailable) as bucket_error:
                    bucket.keys("run/")
                for failure in (provider.value, storage.value, bucket_error.value):
                    assert reason in sanitize(str(failure))
                    assert "fixture-signature" not in str(failure)
        finally:
            server.shutdown()
            thread.join()
    expected = [b"worker failed\n"] if tls_server.maximum_version == ssl.TLSVersion.TLSv1_3 else []
    assert received == expected
    assert log.read_bytes() == b"worker failed\n"


def test_wss_kernel_execution(tls_server: ssl.SSLContext) -> None:
    received: list[str] = []
    client_done = threading.Event()

    def kernel(channel: ServerConnection) -> None:
        message = json.loads(channel.recv(timeout=5))
        received.append(message["content"]["code"])
        channel.send(
            json.dumps(
                {
                    "msg_type": "status",
                    "parent_header": {"msg_id": message["header"]["msg_id"]},
                    "content": {"execution_state": "busy"},
                }
            )
        )
        # A real kernel keeps the channel open after acknowledging a cell.
        client_done.wait()

    with serve(kernel, "127.0.0.1", 0, ssl=tls_server) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        port = server.socket.getsockname()[1]
        url = f"https://127.0.0.1:{port}"
        try:
            with limit_time(5):
                if tls_server.maximum_version == ssl.TLSVersion.TLSv1_3:
                    execute_in_kernel(url, "fixture", "test-kernel", "print(1)")
                    assert received == ["print(1)"]
                else:
                    with pytest.raises(ProviderUnavailable, match="TLSV1_ALERT_PROTOCOL_VERSION"):
                        execute_in_kernel(url, "fixture", "test-kernel", "print(1)")
                    assert received == []
        finally:
            client_done.set()
            server.shutdown()
            thread.join()
