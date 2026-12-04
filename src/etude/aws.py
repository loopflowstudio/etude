"""Resolve AWS and R2 keys and sign requests to regional AWS services.

Each Credentials instance owns one in-memory credential cache. Temporary
credentials are renewed from their source under the caller's deadline.
"""

from __future__ import annotations

import configparser
import hashlib
import hmac
import math
import os
import re
import shlex
import subprocess
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Lock
from typing import Literal

from pydantic import AliasChoices, AwareDatetime, Field

from etude.deadline import limit_time, remaining
from etude.errors import EtudeError
from etude.spec import Record
from etude.storage_timeout import StorageUnavailable
from etude.transport import HTTPReply, Send, send

type BucketProvider = Literal["s3", "r2"]

_REFRESH_BEFORE = timedelta(minutes=5)
_IMDS = "http://169.254.169.254/latest"
_CONFIG = ("AWS_CONFIG_FILE", "~/.aws/config")
_SHARED = ("AWS_SHARED_CREDENTIALS_FILE", "~/.aws/credentials")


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
    """Lazily resolve keys, serializing renewal for concurrent readers."""

    def __init__(self, provider: BucketProvider, *, region: str | None = None) -> None:
        self._region = region
        self._profile = _profile_name()
        self._lock = Lock()
        keys = (
            _checked_keys(
                require_r2_environment("R2_ACCESS_KEY_ID"),
                require_r2_environment("R2_SECRET_ACCESS_KEY"),
                None,
            )
            if provider == "r2"
            else _static_keys(
                os.environ.get("AWS_ACCESS_KEY_ID"),
                os.environ.get("AWS_SECRET_ACCESS_KEY"),
                os.environ.get("AWS_SESSION_TOKEN"),
            )
        )
        self._current = None if keys is None else _Lease(keys)

    def keys(self) -> Keys:
        current = self._current
        if current is not None and current.fresh():
            return current.keys
        seconds = remaining()
        if not self._lock.acquire(timeout=-1 if seconds is None else seconds):
            raise TimeoutError("AWS credential resolution timed out")
        try:
            remaining()
            current = self._current
            if current is None or not current.fresh():
                current = self._resolve()
                if current.expires is not None and current.expires <= datetime.now(UTC):
                    raise credentials_refused("AWS credential source returned expired keys")
                self._current = current
            return current.keys
        finally:
            self._lock.release()

    def _resolve(self) -> _Lease:
        profiles = _Profiles()
        region = aws_region(self._region, config=profiles.config, profile=self._profile)
        lease = profiles.resolve(self._profile, region)
        if lease is not None:
            return lease
        role = os.environ.get("AWS_ROLE_ARN")
        token_file = os.environ.get("AWS_WEB_IDENTITY_TOKEN_FILE")
        if role or token_file:
            return _web_identity(region, role, token_file, os.environ.get("AWS_ROLE_SESSION_NAME"))
        if os.environ.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") or os.environ.get(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI"
        ):
            raise _unsupported("ECS container credentials")
        lease = _instance_role()
        if lease is None:
            raise credentials_refused("NoCredentialsError")
        return lease


@dataclass(frozen=True)
class _Lease:
    keys: Keys
    expires: datetime | None = None

    def fresh(self) -> bool:
        return self.expires is None or self.expires > datetime.now(UTC) + _REFRESH_BEFORE


class _CredentialReply(Record):
    access_key: str = Field(
        validation_alias=AliasChoices("AccessKeyId", "accessKeyId"), min_length=1
    )
    secret_key: str = Field(
        validation_alias=AliasChoices("SecretAccessKey", "secretAccessKey"),
        min_length=1,
        repr=False,
    )
    session_token: str | None = Field(
        default=None,
        validation_alias=AliasChoices("SessionToken", "sessionToken", "Token"),
        min_length=1,
        repr=False,
    )
    expires: AwareDatetime | None = Field(
        default=None, validation_alias=AliasChoices("Expiration", "expiration")
    )

    def lease(self, source: str, *, temporary: bool = True) -> _Lease:
        if temporary and (self.session_token is None or self.expires is None):
            raise credentials_refused(f"{source}: incomplete temporary credentials")
        return _Lease(
            _checked_keys(self.access_key, self.secret_key, self.session_token),
            self.expires,
        )


def require_r2_environment(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise EtudeError(f"r2_requires_{name.lower()}", 422, detail=f"{name} is not set")
    return value


def _static_keys(access: str | None, secret: str | None, token: str | None) -> Keys | None:
    if access and secret:
        return _checked_keys(access, secret, token or None)
    if access or secret or token:
        raise credentials_refused("PartialCredentialsError")
    return None


def _checked_keys(access: str, secret: str, token: str | None) -> Keys:
    # HTTP header errors can include the rejected value. Validate before signing.
    if not all(value.isascii() and value.isprintable() for value in (access, token) if value):
        raise credentials_refused("invalid access key ID or session token")
    return Keys(access_key=access, secret_key=secret, session_token=token)


def _profile_name() -> str:
    return os.environ.get("AWS_PROFILE") or os.environ.get("AWS_DEFAULT_PROFILE") or "default"


def aws_region(
    explicit: str | None = None,
    *,
    config: configparser.ConfigParser | None = None,
    profile: str | None = None,
) -> str:
    region = explicit or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if not region:
        settings = _config_profile(
            config if config is not None else _read_config(*_CONFIG), profile or _profile_name()
        )
        region = settings.get("region") or "us-east-1"
    if not re.fullmatch(r"[a-z0-9-]+", region):
        raise EtudeError("invalid_aws_region", 422)
    return region


def _read_config(variable: str, default: str) -> configparser.ConfigParser:
    config = configparser.ConfigParser(interpolation=None)
    try:
        with Path(os.environ.get(variable) or default).expanduser().open() as stream:
            config.read_file(stream)
    except FileNotFoundError:
        pass
    except (OSError, ValueError, RuntimeError, configparser.Error):
        raise credentials_refused(f"cannot read {variable}") from None
    return config


class _Profiles:
    def __init__(self) -> None:
        self.config = _read_config(*_CONFIG)
        self.shared = _read_config(*_SHARED)

    def get(self, name: str) -> dict[str, str]:
        fields = dict(_config_profile(self.config, name))
        if name in self.shared:
            shared = self.shared[name]
            # Keep a partial shared-file key pair from borrowing a config secret.
            if any(field in shared for field in ("aws_access_key_id", "aws_secret_access_key")):
                for field in ("aws_access_key_id", "aws_secret_access_key", "aws_session_token"):
                    fields.pop(field, None)
            fields.update(shared)
        return fields

    def resolve(self, name: str, region: str, seen: frozenset[str] = frozenset()) -> _Lease | None:
        if name in seen:
            raise credentials_refused("AWS source_profile cycle")
        fields = self.get(name)
        keys = _static_keys(
            fields.get("aws_access_key_id"),
            fields.get("aws_secret_access_key"),
            fields.get("aws_session_token"),
        )
        if keys is not None:
            return _Lease(keys)
        for field in ("credential_source", "mfa_serial", "login_session"):
            if field in fields:
                raise _unsupported(field)
        role, token_file = fields.get("role_arn"), fields.get("web_identity_token_file")
        if token_file:
            return _web_identity(region, role, token_file, fields.get("role_session_name"))
        if role:
            source = fields.get("source_profile")
            if not source or (lease := self.resolve(source, region, seen | {name})) is None:
                raise credentials_refused("AssumeRole needs a source_profile with credentials")
            form = _role_form("AssumeRole", role, fields.get("role_session_name"))
            for key, field in (
                ("ExternalId", "external_id"),
                ("DurationSeconds", "duration_seconds"),
            ):
                if field in fields:
                    form[key] = fields[field]
            return _assume_role(region, form, lease.keys)
        if any(field.startswith("sso_") for field in fields):
            session = fields.get("sso_session")
            settings: Mapping[str, str] = fields
            if session:
                section = f"sso-session {session}"
                if section not in self.config:
                    raise credentials_refused("AWS profile names a missing SSO session")
                settings = self.config[section]
            return _sso(fields, settings, session)
        if process := fields.get("credential_process"):
            return _credential_process(process)
        return None


def _config_profile(config: configparser.ConfigParser, name: str) -> Mapping[str, str]:
    sections = (
        ("default",)
        if name == "default"
        else (f"profile {name}", f'profile "{name}"', f"profile '{name}'")
    )
    for section in sections:
        if section in config:
            return config[section]
    return {}


def _unsupported(source: str) -> EtudeError:
    return EtudeError(
        "storage_credentials_refused",
        401,
        detail=f"unsupported AWS credential source: {source}",
        fix="use credential_process = aws configure export-credentials --profile NAME --format process",
    )


class _ProcessReply(_CredentialReply):
    version: Literal[1] = Field(alias="Version")


def _credential_process(command: str) -> _Lease:
    source = "AWS credential_process"
    timeout = remaining()
    try:
        result = subprocess.run(
            shlex.split(command),
            check=True,
            shell=False,
            timeout=timeout,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
        )
        parsed = _ProcessReply.model_validate_json(result.stdout)
    except subprocess.TimeoutExpired:
        raise TimeoutError(f"{source} timed out") from None
    except (OSError, ValueError, IndexError, subprocess.CalledProcessError):
        raise credentials_refused(f"{source} failed or returned invalid credentials") from None
    return parsed.lease(source, temporary=parsed.expires is not None)


class _SSOToken(Record):
    access_token: str = Field(alias="accessToken", pattern=r"^[!-~]+$", repr=False)
    expires: AwareDatetime = Field(alias="expiresAt")


class _SSOReply(Record):
    role_credentials: _CredentialReply = Field(alias="roleCredentials")


def _sso(fields: Mapping[str, str], settings: Mapping[str, str], session: str | None) -> _Lease:
    start, region = settings.get("sso_start_url"), settings.get("sso_region")
    account, role = fields.get("sso_account_id"), fields.get("sso_role_name")
    if not start or not region or not account or not role:
        raise credentials_refused("incomplete AWS SSO profile")
    if not re.fullmatch(r"[a-z0-9-]+", region):
        raise credentials_refused("invalid AWS SSO region")
    # The AWS CLI hashes the session name, or the start URL for a legacy profile.
    cache_key = hashlib.sha1((session or start).encode(), usedforsecurity=False).hexdigest()
    cache = Path.home() / ".aws" / "sso" / "cache" / f"{cache_key}.json"
    try:
        token = _SSOToken.model_validate_json(cache.read_bytes())
    except (OSError, ValueError):
        raise credentials_refused("AWS SSO session missing or unreadable") from None
    if token.expires <= datetime.now(UTC):
        raise credentials_refused("AWS SSO session expired")
    query = urllib.parse.urlencode({"account_id": account, "role_name": role})
    reply = _credential_request(
        "AWS SSO",
        lambda: send(
            "GET",
            f"https://portal.sso.{region}.amazonaws.com/federation/credentials?{query}",
            None,
            {"x-amz-sso_bearer_token": token.access_token},
        ),
    )
    try:
        parsed = _SSOReply.model_validate_json(reply)
    except ValueError:
        raise credentials_refused("AWS SSO returned invalid credentials") from None
    return parsed.role_credentials.lease("AWS SSO")


def _role_form(action: str, role: str, session: str | None) -> dict[str, str]:
    return {"Action": action, "RoleArn": role, "RoleSessionName": session or "etude"}


def _web_identity(
    region: str, role: str | None, token_file: str | None, session: str | None
) -> _Lease:
    if not token_file or not role:
        raise credentials_refused("AWS web identity needs both a role ARN and a token file")
    try:
        token = Path(token_file).expanduser().read_text().strip()
    except (OSError, ValueError, RuntimeError):
        raise credentials_refused("cannot read AWS web identity token file") from None
    if not token:
        raise credentials_refused("empty AWS web identity token file")
    form = _role_form("AssumeRoleWithWebIdentity", role, session)
    return _assume_role(region, {**form, "WebIdentityToken": token}, None)


def sts_request(
    region: str, form: dict[str, str], keys: Keys | None, stamp: str, transmit: Send
) -> HTTPReply:
    host = f"sts.{region}.amazonaws.com"
    body = urllib.parse.urlencode({"Version": "2011-06-15", **form}).encode()
    headers = {"content-type": "application/x-www-form-urlencoded"}
    url = f"https://{host}/"
    if keys is not None:
        signed = Signer(keys, region).request("POST", host, "/", stamp, "sts", body, None, headers)
        url, headers = signed.url, signed.headers
    return transmit("POST", url, body, headers)


def _assume_role(region: str, form: dict[str, str], keys: Keys | None) -> _Lease:
    source = f"AWS {form['Action']}"
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    reply = _credential_request(source, lambda: sts_request(region, form, keys, stamp, send))
    try:
        root = ET.fromstring(reply)
        parsed = _CredentialReply.model_validate(
            {
                field: root.findtext(f".//{{*}}Credentials/{{*}}{field}")
                for field in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
            }
        )
    except (ET.ParseError, ValueError):
        raise credentials_refused(f"{source}: invalid credentials reply") from None
    return parsed.lease(source)


def _credential_request(source: str, request: Callable[[], HTTPReply]) -> bytes:
    try:
        reply = request()
    except TimeoutError:
        raise
    except (OSError, StorageUnavailable):
        raise credentials_refused(f"{source}: no usable reply") from None
    if reply.status != 200:
        raise credentials_refused(f"{source}: HTTP {reply.status}")
    return reply.body


def _imds_send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
    # Never send a metadata token through a configured HTTP proxy or redirect.
    return send(method, url, body, headers, proxy=False)


def _instance_role() -> _Lease | None:
    if os.environ.get("AWS_EC2_METADATA_DISABLED", "").lower() == "true":
        return None
    source = "EC2 IMDSv2"
    try:
        timeout = float(os.environ.get("AWS_METADATA_SERVICE_TIMEOUT", "1"))
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError
    except ValueError:
        raise credentials_refused(
            "AWS_METADATA_SERVICE_TIMEOUT must be positive and finite"
        ) from None
    with limit_time(timeout):
        try:
            reply = _imds_send(
                "PUT",
                f"{_IMDS}/api/token",
                b"",
                {"X-aws-ec2-metadata-token-ttl-seconds": "60"},
            )
        except (OSError, StorageUnavailable):
            return None
        if reply.status != 200:
            return None
        try:
            token = reply.body.decode("ascii").strip()
            if not token or not token.isprintable():
                raise ValueError
            headers = {"X-aws-ec2-metadata-token": token}
            url = f"{_IMDS}/meta-data/iam/security-credentials/"
            role = _imds_send("GET", url, None, headers)
            if role.status == 404:
                return None
            name = role.body.decode("ascii").strip()
            if role.status != 200 or not re.fullmatch(r"[A-Za-z0-9_+=,.@-]+", name):
                raise credentials_refused(f"{source}: unusable instance role")
            data = _credential_request(
                source, lambda: _imds_send("GET", url + uri_encode(name), None, headers)
            )
            return _CredentialReply.model_validate_json(data).lease(source)
        except TimeoutError:
            raise
        except (OSError, StorageUnavailable):
            raise credentials_refused(f"{source}: no usable reply") from None
        except ValueError:
            raise credentials_refused(f"{source}: invalid credentials reply") from None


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
        path: str,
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
                path,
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
        url = f"https://{host}{path}" + (f"?{text_query}" if query else "")
        del headers["host"]
        return SignedRequest(url=url, headers=headers)
