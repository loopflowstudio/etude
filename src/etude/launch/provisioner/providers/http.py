"""One request to a provider's API. Standard library only: each rental guardian sends with it."""

from __future__ import annotations

import ssl
import urllib.error
import urllib.request

from etude.deadline import remaining
from etude.launch.errors import ProviderUnavailable
from etude.launch.storage.transport import HTTPReply
from etude.launch.tls import describe_tls_error, open_http

MAX_ERROR_BYTES = 2048
MAX_REPLY_BYTES = 8 * 1024 * 1024


def send_to_provider(
    method: str, url: str, body: bytes | None, headers: dict[str, str]
) -> HTTPReply:
    """Send within the enclosing deadline; a TLS failure raises ProviderUnavailable.

    A body longer than `MAX_REPLY_BYTES` comes back one byte over it, for the
    caller to refuse. Error bodies retain only their first 2 KiB. Other connection
    failures raise OSError.
    """
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with open_http(request, timeout=remaining()) as reply:
            return HTTPReply(status=reply.status, body=reply.read(MAX_REPLY_BYTES + 1))
    except urllib.error.HTTPError as error:
        with error:
            return HTTPReply(status=error.code, body=error.read(MAX_ERROR_BYTES))
    except ssl.SSLError as error:
        raise ProviderUnavailable(describe_tls_error(error)) from None
