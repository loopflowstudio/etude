"""TLS policy for launcher, worker and guardian connections.

This module must also work before the client environment is installed.
"""

import ssl
import urllib.error
import urllib.request
from functools import cache
from http.client import HTTPResponse
from typing import cast

__all__ = ("TLSFailure", "open_http", "tls_context")


class TLSFailure(OSError):
    """A TLS connection could not be established."""

    def __init__(self, error: ssl.SSLError) -> None:
        self.reason = error.reason
        detail = f": {self.reason}" if self.reason else ""
        super().__init__(
            f"TLS connection failed (TLS 1.3 and a trusted certificate required){detail}"
        )


@cache
def tls_context() -> ssl.SSLContext:
    context = ssl.create_default_context()
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    # http.client offers this on its own default context; ours replaces that one.
    context.set_alpn_protocols(["http/1.1"])
    return context


def open_http(request: urllib.request.Request, *, timeout: float | None) -> HTTPResponse:
    try:
        # urllib's return type varies by scheme. This opener serves HTTP and HTTPS.
        return cast(
            HTTPResponse, urllib.request.urlopen(request, timeout=timeout, context=tls_context())
        )
    except ssl.SSLError as error:
        raise TLSFailure(error) from None
    except urllib.error.URLError as error:
        if isinstance(error.reason, ssl.SSLError):
            raise TLSFailure(error.reason) from None
        raise
