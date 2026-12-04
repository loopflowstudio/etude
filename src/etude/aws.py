"""AWS Signature Version 4 credentials and request signing for regional services."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
import urllib.parse
from typing import Literal

from pydantic import Field

from etude.errors import EtudeError
from etude.spec import Record

AWS_KEYS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")


class Keys(Record):
    access_key: str
    secret_key: str = Field(repr=False)
    session_token: str | None = Field(default=None, repr=False)


def credentials_refused(reason: str) -> EtudeError:
    return EtudeError(
        "storage_credentials_refused",
        401,
        detail=reason,
        fix="refresh the bucket credentials in this environment (AWS SSO: aws sso login)",
    )


class Credentials:
    """Current keys and endpoint settings for S3 or R2."""

    def __init__(self, provider: Literal["s3", "r2"]) -> None:
        self.account: str | None = None
        self._keys: Keys | None = None
        if provider == "r2":
            self.account = _r2_environment("R2_ACCOUNT_ID")
            self._keys = Keys(
                access_key=_r2_environment("R2_ACCESS_KEY_ID"),
                secret_key=_r2_environment("R2_SECRET_ACCESS_KEY"),
            )
            return
        access, secret = (os.environ.get(name) for name in AWS_KEYS)
        token = os.environ.get("AWS_SESSION_TOKEN") or None
        if access and secret:
            self._keys = Keys(access_key=access, secret_key=secret, session_token=token)
        elif access or secret or token:
            raise credentials_refused("PartialCredentialsError")

    def keys(self) -> Keys:
        if self._keys is None:
            raise credentials_refused("NoCredentialsError")
        return self._keys

    def region(self, explicit: str | None) -> str:
        if self.account is not None:
            return "auto"
        for name in ("AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"):
            if os.environ.get(name):
                raise EtudeError("custom_s3_endpoint_unsupported", 422, detail=name)
        region = (
            explicit
            or os.environ.get("AWS_REGION")
            or os.environ.get("AWS_DEFAULT_REGION")
            or "us-east-1"
        )
        if not re.fullmatch(r"[a-z0-9-]+", region):
            raise EtudeError("invalid_aws_region", 422)
        return region


def _r2_environment(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise EtudeError(f"r2_requires_{name.lower()}", 422, detail=f"{name} is not set")
    return value


def _hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def uri_encode(text: str, safe: str = "") -> str:
    return urllib.parse.quote(text, safe="-_.~" + safe)


class SignedRequest(Record):
    url: str
    headers: dict[str, str] = Field(repr=False)


class Signer:
    def __init__(self, keys: Keys, region: str) -> None:
        self.keys, self.region = keys, region

    def signing_key(self, day: str, service: str = "s3") -> bytes:
        key = ("AWS4" + self.keys.secret_key).encode()
        for part in (day, self.region, service, "aws4_request"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        return key

    def signature(self, stamp: str, canonical_request: str, service: str = "s3") -> str:
        scope = f"{stamp[:8]}/{self.region}/{service}/aws4_request"
        to_sign = "\n".join(("AWS4-HMAC-SHA256", stamp, scope, _hash(canonical_request.encode())))
        key = self.signing_key(stamp[:8], service)
        return hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()

    def credential(self, stamp: str, service: str = "s3") -> str:
        return f"{self.keys.access_key}/{stamp[:8]}/{self.region}/{service}/aws4_request"

    def request(
        self,
        method: str,
        host: str,
        key: str,
        stamp: str,
        service: str,
        body: bytes,
        query: dict[str, str] | None,
        extra: dict[str, str] | None,
    ) -> SignedRequest:
        headers = {"host": host, "x-amz-content-sha256": _hash(body), "x-amz-date": stamp}
        if self.keys.session_token:
            headers["x-amz-security-token"] = self.keys.session_token
        headers.update({name.lower(): value for name, value in (extra or {}).items()})
        names = sorted(headers)
        text_query = "&".join(
            f"{uri_encode(name)}={uri_encode(value)}"
            for name, value in sorted((query or {}).items())
        )
        canonical = "\n".join(
            (
                method,
                "/" + uri_encode(key, safe="/"),
                text_query,
                "".join(f"{name}:{headers[name].strip()}\n" for name in names),
                ";".join(names),
                headers["x-amz-content-sha256"],
            )
        )
        headers["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.credential(stamp, service)}, "
            f"SignedHeaders={';'.join(names)}, "
            f"Signature={self.signature(stamp, canonical, service)}"
        )
        url = f"https://{host}/{uri_encode(key, safe='/')}" + (f"?{text_query}" if query else "")
        del headers["host"]
        return SignedRequest(url=url, headers=headers)
