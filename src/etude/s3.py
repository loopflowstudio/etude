"""An S3 or R2 bucket through plain HTTPS, signed with AWS Signature Version 4.

Bucket reads, writes and lists objects for tracking and launching. It also
signs links and grants capabilities for workers. Links and
grants carry no long-lived keys, so a machine can be handed them and nothing else.

Cloudflare R2 speaks the same signed requests at its own host, in region
`auto`. Checked against a real R2 bucket on 2026-10-24: it refuses a body whose
signed `x-amz-content-sha256` differs (400), honours `If-None-Match: *` (412)
and `If-None-Match: ETAG` (304), `Range` (206), multipart uploads, presigned
links and session tokens. It has no POST forms (501) and no STS; Cloudflare's
API issues its prefix-scoped keys instead.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from threading import Lock
from typing import IO, Literal

from pydantic import model_validator

from etude.aws import (
    Credentials,
    Keys,
    Signer,
    aws_region,
    canonical_query,
    checked_keys,
    sts_request,
)
from etude.cache import Fetched
from etude.deadline import remaining
from etude.errors import EtudeError
from etude.spec import Record
from etude.storage_timeout import StorageUnavailable
from etude.tls import loopback
from etude.transport import HTTPReply, Send, attribute, diagnose, send_http

type BucketProvider = Literal["s3", "r2"]


def _version(
    reply: HTTPReply, kept: Fetched | None, what: str, *, expected: int = 200
) -> Fetched | None:
    if reply.status == 304 and kept is not None:
        return kept
    if reply.status == expected:
        return Fetched(body=reply.body, etag=reply.headers.get("etag"))
    code = _xml_text(reply.body, "Code")
    if code == "NoSuchKey" or (reply.status == 404 and code in (None, "404")):
        return None
    raise _failed(what, reply)


def _unless(kept: Fetched | None) -> dict[str, str]:
    return {"If-None-Match": kept.etag} if kept is not None and kept.etag else {}


_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"
WEEK = 7 * 24 * 3600  # the longest a link or form signed with these keys may last
GRANT_LIMIT = 36 * 3600  # the longest AWS federation keys last
PART_BYTES = 64 * 1024**2


def _stamp(now: datetime) -> str:
    return now.strftime("%Y%m%dT%H%M%SZ")


def _expiration(now: datetime, until: datetime) -> datetime:
    earliest = now + timedelta(seconds=1)
    latest = now + timedelta(seconds=WEEK)
    return min(max(until, earliest), latest).astimezone(UTC)


TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})
CREDENTIAL_ERRORS = frozenset(
    {"AccessDenied", "ExpiredToken", "InvalidAccessKeyId", "InvalidToken", "SignatureDoesNotMatch"}
)


class Denied(StorageUnavailable):
    """Storage refused the keys: they have expired or may not do this."""

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


def _failed(what: str, reply: HTTPReply) -> StorageUnavailable:
    code = _xml_text(reply.body, "Code")
    if code and not re.fullmatch(r"[A-Za-z][A-Za-z0-9]{0,63}", code):
        code = None
    message = f"{what}: status {reply.status}" + (f" {code}" if code else "")
    if reply.status == 403 or code in CREDENTIAL_ERRORS:
        return Denied(message, code=code)
    return StorageUnavailable(message)


class AlreadyThere(Exception):
    """An object that must be written only once has been written before."""


class PostForm(Record):
    """Where to POST a file, and the fields that must go with it. `key` is the writer's to choose.

    Its signed policy confines keys to its grant's prefix; S3 refuses any other.
    """

    url: str
    fields: dict[str, str]


class BucketAccess(Record):
    """A bucket as a machine reaches it, with keys scoped to one folder."""

    name: str
    region: str
    host: str
    keys: Keys


class Grant(Record):
    """What a machine may write under one folder of a bucket, for a while.

    Keys (`bucket`) write a file of any size in parts and delete; a form adds
    files of up to 5 GB, read whole. S3 issues keys only to an IAM user allowed
    `sts:GetFederationToken`, so there a form always comes too and takes over
    once the keys expire. R2 has no forms and always issues keys.
    """

    prefix: str  # every key written with this grant starts with it
    bucket: BucketAccess | None = None
    form: PostForm | None = None

    @model_validator(mode="after")
    def _writes_somehow(self) -> Grant:
        if self.bucket is None and self.form is None:
            raise ValueError("a grant needs keys or a form")
        return self


def _retry(method: str, attempt_request: Callable[[], HTTPReply], *, once: bool) -> HTTPReply:
    """Transient attempts share one allowance, including backoff."""
    attempts = 1 if once else 3
    reading = method in ("GET", "HEAD")
    for attempt in range(1, attempts + 1):
        remaining()
        try:
            reply = attempt_request()
        except OSError as error:
            # A timed-out write may already have succeeded.
            if attempt == attempts or (not reading and isinstance(error, TimeoutError)):
                raise
            reason = type(error).__name__
        else:
            if reply.status not in TRANSIENT_STATUSES or attempt == attempts:
                return reply
            reason = f"HTTP {reply.status}"
        diagnose(
            "storage.read" if reading else "storage.write",
            f"attempt {attempt}/{attempts} failed ({reason}); retrying",
        )
        pause = remaining(0.1 * 2 ** (attempt - 1))
        assert pause is not None
        time.sleep(pause)
    raise AssertionError("storage retry loop exhausted without a result")


class ObjectHead(Record):
    """Object metadata without downloading bytes. S3 reports its checksum in base64."""

    size_bytes: int
    checksum_sha256: str | None = None


class ListedObject(Record):
    key: str
    etag: str | None
    size: int | None
    modified: datetime | None


class ListPage(Record):
    objects: tuple[ListedObject, ...]
    prefixes: tuple[str, ...]
    next_token: str | None

    @classmethod
    def parse(cls, body: bytes, prefix: str, previous: str | None) -> ListPage:
        try:
            page = ET.fromstring(body)  # noqa: S314
            namespace = _NS if page.tag.startswith(_NS) else ""
            if page.tag != namespace + "ListBucketResult":
                raise ValueError("unexpected listing document")
            encoded = page.findtext(namespace + "EncodingType") == "url"

            def name(node: ET.Element, field: str) -> str:
                value = node.findtext(namespace + field)
                if value is None:
                    raise ValueError(f"listing lacks {field}")
                return urllib.parse.unquote(value) if encoded else value

            objects = tuple(
                ListedObject(
                    key=name(node, "Key"),
                    etag=node.findtext(namespace + "ETag"),
                    size=int(size) if (size := node.findtext(namespace + "Size")) else None,
                    modified=_modified(node.findtext(namespace + "LastModified")),
                )
                for node in page.iter(namespace + "Contents")
            )
            prefixes = tuple(
                name(node, "Prefix") for node in page.iter(namespace + "CommonPrefixes")
            )
            next_token = page.findtext(namespace + "NextContinuationToken")
            if page.findtext(namespace + "IsTruncated") == "true":
                if not next_token or next_token == previous:
                    raise ValueError("listing did not advance")
            else:
                next_token = None
        except (ET.ParseError, ValueError):
            raise StorageUnavailable(f"list {prefix}: unreadable or incomplete reply") from None
        return cls(objects=objects, prefixes=prefixes, next_token=next_token)


_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_IAM_LITERALS = str.maketrans({"*": "${*}", "?": "${?}", "$": "${$}"})


def open_bucket(
    name: str,
    provider: BucketProvider,
    *,
    region: str | None = None,
    send: Send = send_http,
    read: Callable[[str], str | None] = os.environ.get,
) -> Bucket:
    """Open tracking or launcher storage without contacting the provider."""
    if provider == "r2":
        account = _require_r2_environment("R2_ACCOUNT_ID", read)
        if not _DNS_LABEL.fullmatch(account):
            raise EtudeError("invalid_r2_account_id", 422)
        if len(name) < 3 or not _DNS_LABEL.fullmatch(name):
            raise EtudeError("invalid_r2_bucket_name", 422)
        keys = checked_keys(
            _require_r2_environment("R2_ACCESS_KEY_ID", read),
            _require_r2_environment("R2_SECRET_ACCESS_KEY", read),
            None,
        )
        return Bucket(
            name,
            "auto",
            keys,
            send,
            account=account,
            token=read("R2_API_TOKEN"),
            provider=provider,
        )
    for variable in ("AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"):
        if os.environ.get(variable):
            raise EtudeError("custom_s3_endpoint_unsupported", 422, detail=variable)
    return Bucket(name, aws_region(region), Credentials(read), send)


def open_granted(access: BucketAccess, send: Send = send_http) -> Bucket:
    """Open the bucket described by a serialized worker grant."""
    return Bucket(
        access.name,
        access.region,
        access.keys,
        send,
        host=access.host,
        provider="r2" if access.region == "auto" else "s3",
    )


def _require_r2_environment(name: str, read: Callable[[str], str | None]) -> str:
    value = read(name)
    if not value:
        raise EtudeError(f"r2_requires_{name.lower()}", 422, detail=f"{name} is not set")
    return value


def require_grant_credentials(provider: BucketProvider) -> None:
    """Check the extra credential needed to grant temporary access to R2."""
    if provider == "r2":
        _require_r2_token(os.environ.get("R2_API_TOKEN"))


class Bucket:
    """One bucket on S3 or R2.

    `token`, a Cloudflare API token, is needed only to `grant` on R2.
    """

    def __init__(
        self,
        name: str,
        region: str,
        keys: Keys | Credentials,
        send: Send = send_http,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        host: str | None = None,
        *,
        account: str | None = None,
        token: str | None = None,
        provider: BucketProvider = "s3",
    ) -> None:
        self.name, self._credentials = name, keys
        self._region = region
        self._host = host
        self._region_lock = Lock()
        self.send, self._clock = send, clock
        self.account, self._token = account, token
        self.provider = provider

    @property
    def _keys(self) -> Keys:
        return (
            self._credentials.keys()
            if isinstance(self._credentials, Credentials)
            else self._credentials
        )

    @property
    def region(self) -> str:
        return self._region

    def _address(self, key: str, region: str) -> tuple[str, str]:
        path = "/" + urllib.parse.quote(key)
        if self.provider == "r2":
            return self._host or f"{self.name}.{self.account}.r2.cloudflarestorage.com", path
        regional = f"s3.{region}.amazonaws.com"
        if _DNS_LABEL.fullmatch(self.name):
            return self._host or f"{self.name}.{regional}", path
        # AWS's wildcard certificate covers only one label before the endpoint.
        bucket_path = "/" + urllib.parse.quote(self.name, safe="")
        return self._host or regional, bucket_path + (path if key else "")

    def url(self, key: str) -> str:
        """The unsigned HTTPS address used by both cache locators and signed requests."""
        host, path = self._address(key, self.region)
        return f"https://{host}{path}"

    def _ask(
        self,
        method: str,
        key: str,
        *,
        query: dict[str, str] | None = None,
        body: bytes = b"",
        extra: dict[str, str] | None = None,
        once: bool = False,
    ) -> HTTPReply:
        """Sign for one region, then follow an AWS region hint once when necessary."""

        def ask(region: str) -> HTTPReply:
            host, path = self._address(key, region)
            stamp = _stamp(self._clock().astimezone(UTC))
            signed = Signer(self._keys, region).request(
                method, host, path, stamp, "s3", body, query, extra
            )
            outgoing = body if method in ("PUT", "POST") else None
            return _retry(
                method,
                lambda: self.send(method, signed.url, outgoing, signed.headers),
                once=once or method not in ("GET", "HEAD", "PUT"),
            )

        try:
            region = self.region
            reply = ask(region)
            hint = reply.headers.get("x-amz-bucket-region", "")
            if (
                self.provider == "s3"
                and self._host is None
                and reply.status in (301, 400)
                and hint != region
                and re.fullmatch(r"[a-z0-9-]+", hint)
            ):
                with self._region_lock:
                    if self._region == region:
                        self._region = hint
                return ask(self.region)
            return reply
        except TimeoutError:
            raise StorageUnavailable(
                f"{method} {key or '(list)'}: storage request timed out"
            ) from None
        except OSError:
            raise StorageUnavailable(f"{method} {key or '(list)'}: no reply") from None

    def head(self, key: str, *, checksum: bool = False) -> ObjectHead | None:
        """Read the size and any requested stored SHA256. None means storage returned 404."""
        reply = self._ask(
            "HEAD", key, extra={"x-amz-checksum-mode": "ENABLED"} if checksum else None
        )
        if reply.status == 404:
            return None
        if reply.status != 200:
            raise _failed(f"HEAD {key}", reply)
        length = reply.headers.get("content-length", "")
        if not re.fullmatch(r"[0-9]{1,20}", length):
            raise StorageUnavailable(f"HEAD {key}: missing or invalid Content-Length")
        return ObjectHead(
            size_bytes=int(length), checksum_sha256=reply.headers.get("x-amz-checksum-sha256")
        )

    def put(self, key: str, body: bytes, *, once: bool = False) -> None:
        """Write an object. With `once`, refuse if it was ever written: raises AlreadyThere.

        The request signs the body's SHA256, so storage itself refuses bytes that
        changed on the way; nothing reads an upload back to check it.
        """
        reply = self._ask(
            "PUT", key, body=body, extra={"if-none-match": "*"} if once else None, once=once
        )
        if once and reply.status == 412:
            raise AlreadyThere(key)
        if reply.status != 200:
            raise _failed(f"PUT {key}", reply)

    def delete(self, key: str) -> None:
        """Remove an object. Removing one that is not there succeeds, as S3 defines it."""
        reply = self._ask("DELETE", key)
        if reply.status not in (200, 204):
            raise _failed(f"DELETE {key}", reply)

    def put_file(self, key: str, stream: IO[bytes]) -> None:
        """Upload a seekable file from its start, one part per request above 64 MiB."""
        size = stream.seek(0, os.SEEK_END)
        stream.seek(0)
        if size <= PART_BYTES:
            self.put(key, stream.read(size))
            return
        reply = self._ask("POST", key, query={"uploads": ""})
        upload = _xml_text(reply.body, "UploadId") if reply.status == 200 else None
        if upload is None:
            raise _failed(f"start upload of {key}", reply)
        try:
            parts: list[str] = []
            chunks = iter(lambda: stream.read(PART_BYTES), b"")
            for number, chunk in enumerate(chunks, start=1):
                reply = self._ask(
                    "PUT", key, query={"partNumber": str(number), "uploadId": upload}, body=chunk
                )
                if reply.status != 200:
                    raise _failed(f"PUT {key} part {number}", reply)
                tag = reply.headers.get("etag")
                if not tag:
                    raise StorageUnavailable(f"PUT {key} part {number}: missing ETag")
                # UploadPart returns the ETag needed by CompleteMultipartUpload.
                parts.append(f"<Part><PartNumber>{number}</PartNumber><ETag>{tag}</ETag></Part>")
            # Without a content type of its own, urllib labels a POST body as a
            # web form, and S3 then refuses the signature (seen against AWS).
            reply = self._ask(
                "POST",
                key,
                query={"uploadId": upload},
                body=f"<CompleteMultipartUpload>{''.join(parts)}</CompleteMultipartUpload>".encode(),
                extra={"content-type": "application/xml"},
            )
            # S3 can answer 200 and report the failure in the body.
            if reply.status != 200 or _xml_text(reply.body, "Code") is not None:
                raise StorageUnavailable(f"finish upload of {key}: status {reply.status}")
        except (StorageUnavailable, OSError):
            try:
                self._ask("DELETE", key, query={"uploadId": upload})
            except StorageUnavailable:
                pass  # the bucket's own rule for unfinished uploads is the backstop
            raise

    def grant(self, prefix: str, until: datetime, name: str) -> Grant:
        """What a machine may write under `prefix` until `until`, subject to provider limits.

        On S3, a form, and keys too where AWS issues them. On R2, keys from
        Cloudflare's API; raises StorageUnavailable when they cannot be had,
        since R2 has nothing to fall back on. The keys can do no more than the
        caller's own.
        """
        now = self._clock().astimezone(UTC)
        expires = _expiration(now, until)
        seconds = int((expires - now).total_seconds())
        if self.provider == "r2":
            return Grant(prefix=prefix, bucket=self._bucket_access(self._r2_keys(prefix, seconds)))
        keys = self._federation_keys(prefix, expires, seconds, name)
        return Grant(
            prefix=prefix,
            bucket=None if keys is None else self._bucket_access(keys),
            form=self._post_form(prefix, expires, _stamp(now)),
        )

    def _bucket_access(self, keys: Keys) -> BucketAccess:
        region = self.region
        host, _ = self._address("", region)
        return BucketAccess(name=self.name, region=region, host=host, keys=keys)

    def _r2_keys(self, prefix: str, seconds: int) -> Keys:
        """Temporary R2 keys that read and write objects under `prefix` only.

        Cloudflare's `temp-access-credentials` call; the keys inherit no more
        than the parent access key the bucket was opened with.
        """
        token = _require_r2_token(self._token)
        body = {
            "bucket": self.name,
            "parentAccessKeyId": self._keys.access_key,
            "permission": "object-read-write",
            "ttlSeconds": seconds,
            "prefixes": [prefix],
        }
        url = f"https://api.cloudflare.com/client/v4/accounts/{self.account}/r2/temp-access-credentials"
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        try:
            # The usage journal names the call, not the account in its path.
            with attribute(purpose="control", key="/r2/temp-access-credentials"):
                reply = self.send("POST", url, json.dumps(body).encode(), headers)
        except TimeoutError:
            raise StorageUnavailable("R2 grant: storage request timed out") from None
        except OSError:
            raise StorageUnavailable("R2 grant: no reply") from None
        if reply.status != 200:
            raise _failed("R2 grant", reply)
        try:
            result = json.loads(reply.body)["result"]
            return Keys(
                access_key=result["accessKeyId"],
                secret_key=result["secretAccessKey"],
                session_token=result["sessionToken"],
            )
        except (ValueError, KeyError, TypeError):
            raise StorageUnavailable("R2 grant: unreadable reply") from None

    def _federation_keys(
        self, prefix: str, expires: datetime, seconds: int, name: str
    ) -> Keys | None:
        """Temporary S3 keys that can write, send in parts and delete under `prefix` only.

        None when AWS will not issue them: the caller is not an IAM user (keys
        that are themselves temporary cannot ask), or lacks
        `sts:GetFederationToken`.
        """
        keys = self._keys
        if keys.session_token:
            return None
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "s3:PutObject",
                        "s3:DeleteObject",
                        "s3:AbortMultipartUpload",
                    ],
                    # Only the final wildcard may expand beyond the literal prefix.
                    "Resource": f"arn:aws:s3:::{self.name}/{prefix.translate(_IAM_LITERALS)}*",
                },
                # STS credentials last at least 15 minutes. This deny also
                # applies if a bucket grants access directly to the session.
                {
                    "Effect": "Deny",
                    "Action": "s3:*",
                    "Resource": "*",
                    "Condition": {
                        "DateGreaterThanEquals": {
                            "aws:CurrentTime": expires.strftime("%Y-%m-%dT%H:%M:%SZ")
                        }
                    },
                },
            ],
        }
        form = {
            "Action": "GetFederationToken",
            "Name": ("etude-" + "".join(c for c in name if c.isalnum() or c in "=,.@-"))[:32],
            "DurationSeconds": str(max(900, min(seconds, GRANT_LIMIT))),
            "Policy": json.dumps(policy, separators=(",", ":")),
        }
        try:
            remaining()
            reply = sts_request(
                self.region, form, keys, _stamp(self._clock().astimezone(UTC)), self.send
            )
        except (OSError, StorageUnavailable):
            return None  # the form does not depend on STS answering
        if reply.status != 200:
            return None
        access, secret, token = (
            _xml_text(reply.body, field)
            for field in ("AccessKeyId", "SecretAccessKey", "SessionToken")
        )
        if not (access and secret and token):
            return None
        return Keys(access_key=access, secret_key=secret, session_token=token)

    def get(self, key: str) -> bytes | None:
        """An object's bytes, or None when storage says it does not exist."""
        found = self.get_object(key)
        return None if found is None else found.body

    def get_object(
        self,
        key: str,
        *,
        start: int = 0,
        end: int | None = None,
        if_match: str | None = None,
        kept: Fetched | None = None,
    ) -> Fetched | None:
        """Read an object or range. Return None if absent or `kept` if unchanged."""
        extra = _unless(kept)
        ranged = start != 0 or end is not None
        if ranged:
            extra["Range"] = f"bytes={start}-{'' if end is None else end}"
        if if_match is not None:
            extra["If-Match"] = if_match
        return _version(
            self._ask("GET", key, extra=extra), kept, f"GET {key}", expected=206 if ranged else 200
        )

    def list_pages(
        self, prefix: str, *, after: str | None = None, delimiter: str | None = None
    ) -> Iterator[ListPage]:
        query = {"list-type": "2", "prefix": prefix, "encoding-type": "url"}
        if after is not None:
            query["start-after"] = after
        if delimiter is not None:
            query["delimiter"] = delimiter
        while True:
            reply = self._ask("GET", "", query=query)
            if reply.status != 200:
                raise _failed(f"list {prefix}", reply)
            page = ListPage.parse(reply.body, prefix, query.get("continuation-token"))
            yield page
            if page.next_token is None:
                return
            query["continuation-token"] = page.next_token

    def list(self, prefix: str) -> list[str]:
        """Every key under a prefix, in order, from one paginated listing."""
        return [item.key for page in self.list_pages(prefix) for item in page.objects]

    def put_url(
        self, key: str, until: datetime, *, headers: Mapping[str, str] | None = None
    ) -> str:
        """Write-only capability for exactly one object, without a prefix grant."""
        return self._url(key, until, "PUT", headers=headers)

    def get_url(self, key: str, until: datetime) -> str:
        return self._url(key, until, "GET")

    def _url(
        self,
        key: str,
        until: datetime,
        method: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> str:
        """A capability for one method and object, valid until the deadline."""
        now = self._clock().astimezone(UTC)
        expires = _expiration(now, until)
        # SigV4 measures expiry from the whole second written into the stamp.
        signed_at = now.replace(microsecond=0)
        stamp = _stamp(signed_at)
        seconds = int((expires - signed_at).total_seconds())
        region = self.region
        host, path = self._address(key, region)
        signed = {"host": host, **_link_headers(headers)}
        names = sorted(signed)
        signed_names = ";".join(names)
        canonical_headers = "".join(f"{name}:{' '.join(signed[name].split())}\n" for name in names)
        signer = Signer(self._keys, region)
        query = {
            "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
            "X-Amz-Credential": signer.credential(stamp),
            "X-Amz-Date": stamp,
            "X-Amz-Expires": str(seconds),
            "X-Amz-SignedHeaders": signed_names,
        }
        if signer.keys.session_token:
            query["X-Amz-Security-Token"] = signer.keys.session_token
        text_query = canonical_query(query)
        canonical = "\n".join(
            (method, path, text_query, canonical_headers, signed_names, "UNSIGNED-PAYLOAD")
        )
        signature = signer.signature(stamp, canonical)
        return f"https://{host}{path}?{text_query}&X-Amz-Signature={signature}"

    def _post_form(self, prefix: str, expires: datetime, stamp: str) -> PostForm:
        region = self.region
        host, path = self._address("", region)
        signer = Signer(self._keys, region)
        fields = {
            "x-amz-algorithm": "AWS4-HMAC-SHA256",
            "x-amz-credential": signer.credential(stamp),
            "x-amz-date": stamp,
        }
        if signer.keys.session_token:
            fields["x-amz-security-token"] = signer.keys.session_token
        policy = {
            "expiration": expires.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "conditions": [
                {"bucket": self.name},
                ["starts-with", "$key", prefix],
                ["content-length-range", 0, 5 * 1024**3],
                *({name: value} for name, value in fields.items()),
            ],
        }
        encoded = base64.b64encode(json.dumps(policy).encode()).decode()
        signature = hmac.new(
            signer.signing_key(stamp[:8]), encoded.encode(), hashlib.sha256
        ).hexdigest()
        return PostForm(
            url=f"https://{host}{path}",
            fields={**fields, "policy": encoded, "x-amz-signature": signature},
        )


def _require_r2_token(token: str | None) -> str:
    if not token:
        raise StorageUnavailable("R2_API_TOKEN is not set; R2 grants need a Cloudflare token")
    return token


def _modified(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        stamp = parsedate_to_datetime(value)
    return stamp.astimezone(UTC) if stamp.tzinfo is not None else stamp.replace(tzinfo=UTC)


def _xml_text(body: bytes, name: str) -> str | None:
    """The first named element's text, regardless of the reply's XML namespace."""
    try:
        root = ET.fromstring(body)  # noqa: S314
    except ET.ParseError:
        return None
    for node in root.iter():
        if node.tag.rpartition("}")[2] == name:
            return (node.text or "").strip() or None
    return None


def post(form: PostForm, key: str, body: bytes, send: Send = send_http) -> None:
    """Write one object with a form. Storage refuses a key outside the form's prefix."""
    boundary = "etude" + hashlib.sha256(key.encode()).hexdigest()[:24]
    parts: list[bytes] = []
    for name, value in {"key": key, **form.fields}.items():
        parts.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode()
        )
    parts.append(
        f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="file"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n".encode()
    )
    payload = b"".join(parts) + body + f"\r\n--{boundary}--\r\n".encode()
    headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}
    try:
        with attribute(key="/" + key):
            status = send("POST", form.url, payload, headers).status
    except TimeoutError:
        raise StorageUnavailable(
            f"POST {key}: storage request timed out; reply unconfirmed"
        ) from None
    except OSError:
        raise StorageUnavailable(f"POST {key}: no reply") from None
    if status not in (200, 201, 204):
        raise StorageUnavailable(f"POST {key}: status {status}")


def _link_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    fields: dict[str, str] = {}
    for name, value in (headers or {}).items():
        lower = name.lower()
        if (
            lower in fields
            or lower in {"host", "authorization", "transfer-encoding"}
            or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", name)
            or not re.fullmatch(r"[\t\x20-\x7e]*", value)
        ):
            raise ValueError("invalid, reserved or repeated signed upload header")
        fields[lower] = value
    return fields


def put(
    url: str,
    body: bytes,
    *,
    headers: Mapping[str, str] | None = None,
    send: Send = send_http,
) -> None:
    """Upload raw bytes by link. An immutable write refused with 412 is already there."""
    try:
        target = urllib.parse.urlsplit(url)
        valid = (
            all("!" <= char <= "~" for char in url)
            and target.hostname is not None
            and target.port != 0
            and target.username is None
            and not target.fragment
            and (target.scheme == "https" or target.scheme == "http" and loopback(url))
        )
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("invalid signed upload URL")
    fields = _link_headers(headers)
    length = str(len(body))
    if fields.get("content-length", length) != length:
        raise ValueError("signed upload Content-Length differs from the body size")
    fields.setdefault("content-type", "application/octet-stream")
    try:
        reply = _retry("PUT", lambda: send("PUT", url, body, fields), once=False)
    except TimeoutError:
        raise StorageUnavailable(
            "PUT by link: storage request timed out; reply unconfirmed"
        ) from None
    except OSError:
        raise StorageUnavailable("PUT by link: no reply") from None
    except ValueError:
        raise StorageUnavailable("PUT by link: invalid request or reply") from None
    if fields.get("if-none-match") == "*" and reply.status == 412:
        raise AlreadyThere("PUT by link")
    if reply.status not in (200, 201, 204):
        raise _failed("PUT by link", reply)


def read(url: str, send: Send = send_http) -> bytes | None:
    """Follow a reading link. None when storage says the object does not exist."""
    try:
        reply = _retry("GET", lambda: send("GET", url, None, {}), once=False)
    except TimeoutError:
        raise StorageUnavailable("GET by link: storage request timed out") from None
    except OSError:
        raise StorageUnavailable("GET by link: no reply") from None
    found = _version(reply, None, "GET by link")
    return None if found is None else found.body
