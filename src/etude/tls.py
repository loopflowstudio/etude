"""Verified TLS for bucket, provider and guardian connections.

This module must also work before the client environment is installed.
"""

import ssl
import urllib.error
import urllib.request
from functools import cache
from http.client import HTTPResponse
from typing import IO, cast
from urllib.parse import urlsplit


def loopback(url: str) -> bool:
    return urlsplit(url).hostname in ("localhost", "127.0.0.1", "::1")


def describe_tls_error(error: ssl.SSLError) -> str:
    """Retain the OpenSSL reason without including a URL or request details."""
    detail = f": {error.reason}" if error.reason else ""
    return f"TLS connection failed (TLS 1.3 and a trusted certificate required){detail}"


@cache
def tls_context() -> ssl.SSLContext:
    context = ssl.create_default_context()
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    # http.client offers this on its own default context; ours replaces that one.
    context.set_alpn_protocols(["http/1.1"])
    return context


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> None:
        return None


def open_http(
    request: urllib.request.Request,
    *,
    timeout: float | None,
    redirect: bool = True,
    proxy: bool = True,
) -> HTTPResponse:
    try:
        # urllib's return type varies by scheme. This opener serves HTTP and HTTPS.
        context = tls_context()
        if redirect and proxy:
            return cast(
                HTTPResponse, urllib.request.urlopen(request, timeout=timeout, context=context)
            )
        handlers: list[urllib.request.BaseHandler] = [urllib.request.HTTPSHandler(context=context)]
        if not redirect:
            handlers.append(_NoRedirect())
        if not proxy:
            handlers.append(urllib.request.ProxyHandler({}))
        opener = urllib.request.build_opener(*handlers)
        return cast(HTTPResponse, opener.open(request, timeout=timeout))
    except urllib.error.URLError as error:
        # urllib wraps handshake failures. WSS exposes the same SSL error directly.
        if isinstance(error.reason, ssl.SSLError):
            raise error.reason from None
        raise
