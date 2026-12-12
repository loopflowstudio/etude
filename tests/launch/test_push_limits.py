"""Client-side payload ceilings and size diagnostics in etude.push."""

from __future__ import annotations

from contextlib import nullcontext
from hashlib import sha256
from io import BytesIO
from types import SimpleNamespace

import pytest

from etude import push
from etude.errors import EtudeError
from etude.launch.schemas import MachineHeartbeat, MachineReply
from etude.push import (
    MAX_LAUNCH_REQUEST_BYTES,
    MAX_MACHINE_REPLY_BYTES,
    MAX_QUOTE_REQUEST_BYTES,
    IssuerKey,
    MachineHardware,
    ServerSigner,
    control_request,
    put_heartbeat,
)


@pytest.mark.parametrize("action", ["launch", "quote"])
def test_control_client_reports_oversized_json_before_sending(
    monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    assert MAX_LAUNCH_REQUEST_BYTES == 64 * 1024 * 1024
    assert MAX_QUOTE_REQUEST_BYTES == 16 * 1024 * 1024
    limit = 1024 * 1024
    monkeypatch.setattr(push, f"MAX_{action.upper()}_REQUEST_BYTES", limit)
    monkeypatch.setattr(push, "_response", lambda *_: pytest.fail("sent an oversized request"))
    signer = ServerSigner("https://etude.example", IssuerKey.generate())
    # The field fits exactly; JSON encoding pushes the request just over the limit.
    body = {"source": "x" * limit}

    with pytest.raises(EtudeError) as error:
        control_request(signer, "POST", f"/api/{action}", body=body)

    assert (error.value.status, error.value.code) == (413, "payload_too_large")
    assert error.value.detail == f"{action} request is 1.1 MiB (limit 1 MiB)"


@pytest.mark.parametrize("size", [1024, 1025])
def test_machine_source_uses_the_launch_limit(monkeypatch: pytest.MonkeyPatch, size: int) -> None:
    monkeypatch.setattr(push, "MAX_LAUNCH_REQUEST_BYTES", 1024)
    archive = b"x" * size
    response = SimpleNamespace(status=200, read=BytesIO(archive).read)
    monkeypatch.setattr(push, "_response", lambda *_: nullcontext(response))
    signer = ServerSigner("https://etude.example", IssuerKey.generate())

    digest = sha256(archive).hexdigest()
    if size == 1024:
        assert push.get_machine_source(signer, "mini", digest, seconds=None) == archive
    else:
        message = rf"source archive {digest}: read 1\.1 KiB \(limit 1 KiB\)"
        with pytest.raises(OSError, match=message):
            push.get_machine_source(signer, "mini", digest, seconds=None)


def test_machine_reply_limit_checks_for_one_more_byte(monkeypatch: pytest.MonkeyPatch) -> None:
    assert MAX_MACHINE_REPLY_BYTES == 32 * 1024 * 1024
    limit = 64 * 1024
    monkeypatch.setattr(push, "MAX_MACHINE_REPLY_BYTES", limit)
    signer = ServerSigner("https://etude.example", IssuerKey.generate())
    hardware = MachineHardware(platform="linux", cpus=4, memory_gb=16, accelerator="cpu")
    body = MachineHeartbeat(hardware=hardware).model_dump_json().encode()
    idle = MachineReply().model_dump_json().encode().ljust(limit)
    for payload in (idle, idle + b" "):
        response = SimpleNamespace(status=200, read=BytesIO(payload).read)
        monkeypatch.setattr(push, "_response", lambda *_: nullcontext(response))
        if len(payload) == limit:
            assert put_heartbeat(signer, "mini", body, seconds=None) == idle
        else:
            with pytest.raises(OSError, match=r"64\.1 KiB \(limit 64 KiB\)"):
                put_heartbeat(signer, "mini", body, seconds=None)
