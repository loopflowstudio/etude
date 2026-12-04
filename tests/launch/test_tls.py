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

from etude.deadline import limit_time
from etude.errors import sanitize
from etude.launch.errors import ProviderUnavailable
from etude.launch.logging import publish
from etude.launch.provisioner.providers.colab.http import execute_in_kernel
from etude.launch.provisioner.providers.http import send_to_provider
from etude.launch.storage.transport import send
from etude.launch.tls import tls_context
from etude.storage_timeout import StorageUnavailable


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


def test_https_provider_storage_and_log_publication(
    tls_server: ssl.SSLContext, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    received: list[bytes] = []
    log = tmp_path / "worker.log"
    log.write_text("worker failed\n")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def do_PUT(self) -> None:
            received.append(self.rfile.read(int(self.headers["Content-Length"])))
            self.send_response(204)
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.socket = tls_server.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        url = f"https://127.0.0.1:{server.server_port}/?signed=fixture-signature"
        try:
            with limit_time(5):
                publish(log, url)
                if tls_server.maximum_version == ssl.TLSVersion.TLSv1_3:
                    assert send_to_provider("GET", url, None, {}).body == b"ok"
                    assert send("GET", url, None, {}).body == b"ok"
                    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "missing.pem"))
                    tls_context.cache_clear()
                    reason = "CERTIFICATE_VERIFY_FAILED"
                else:
                    reason = "TLSV1_ALERT_PROTOCOL_VERSION"
                with pytest.raises(ProviderUnavailable) as provider:
                    send_to_provider("GET", url, None, {})
                with pytest.raises(StorageUnavailable) as storage:
                    send("GET", url, None, {})
                for failure in (provider.value, storage.value):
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
            server.shutdown()
            thread.join()
