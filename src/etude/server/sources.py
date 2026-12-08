"""Bucket operations for immutable launch archives. None of them owns a DB connection."""

import os
from base64 import b64encode
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

from etude.aws import aws_region, checked_keys
from etude.cache import Content
from etude.deadline import remaining
from etude.errors import EtudeError
from etude.launch.records import Storage
from etude.launch.schemas import SourceUploadPlan, SourceUploadTarget
from etude.s3 import Bucket, open_bucket
from etude.storage_timeout import StorageUnavailable


def _require(name: str) -> str:
    if value := os.environ.get(name):
        return value
    raise EtudeError("source_storage_unavailable", 503, detail=f"{name} is not set")


def open_source_bucket(storage: Storage) -> Bucket:
    """Web uses explicit object keys, without AWS discovery or Cloudflare API tokens."""
    try:
        if storage.provider == "r2":
            environment = {
                name: _require(name)
                for name in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY")
            }
            return open_bucket(storage.bucket, "r2", read=environment.get)
        if not storage.region:
            raise EtudeError("invalid_aws_region", 422)
        keys = checked_keys(
            _require("AWS_ACCESS_KEY_ID"),
            _require("AWS_SECRET_ACCESS_KEY"),
            os.environ.get("AWS_SESSION_TOKEN") or None,
        )
        return Bucket(storage.bucket, aws_region(storage.region), keys)
    except EtudeError as error:
        if error.code == "source_storage_unavailable":
            raise
        raise EtudeError("source_storage_unavailable", 503, detail=error.code) from None


@contextmanager
def _storage_request() -> Iterator[None]:
    try:
        yield
        remaining()
    except TimeoutError:
        raise
    except (StorageUnavailable, OSError):
        remaining()  # Bucket can translate a deadline expiry into StorageUnavailable.
        raise


def _checksum(digest: str) -> str:
    return b64encode(bytes.fromhex(digest)).decode("ascii")


def verify_source(bucket: Bucket, key: str, content: Content) -> bool:
    """Return False only for a missing object. Reject conflicting size or stored checksum."""
    with _storage_request():
        head = bucket.head(key, checksum=True)
    if head is None:
        return False
    if head.size_bytes != content.size_bytes:
        raise EtudeError("source_archive_size_mismatch", 422)
    if head.checksum_sha256 is not None and head.checksum_sha256 != _checksum(content.sha256):
        raise EtudeError("source_archive_digest_mismatch", 422)
    return True


def plan_source_upload(content: Content, receipts: dict[Storage, bool]) -> SourceUploadPlan:
    targets = []
    for storage, confirmed in receipts.items():
        key = storage.source_key(content.sha256)
        if not confirmed:
            bucket = open_source_bucket(storage)
            if not verify_source(bucket, key, content):
                targets.append(_presign_source_put(bucket, storage, content))
                continue
        targets.append(SourceUploadTarget(storage=storage.name, key=key, present=True))
    return SourceUploadPlan(
        sha256=content.sha256, size_bytes=content.size_bytes, uploads=tuple(targets)
    )


def _presign_source_put(bucket: Bucket, storage: Storage, content: Content) -> SourceUploadTarget:
    """Bind a short-lived PUT to this one object and its size and checksum."""
    key = storage.source_key(content.sha256)
    expires_at = datetime.now(UTC).replace(microsecond=0) + timedelta(minutes=15)
    headers = {
        "Content-Length": str(content.size_bytes),
        "If-None-Match": "*",
        "x-amz-checksum-sha256": _checksum(content.sha256),
    }
    with _storage_request():
        url = bucket.put_url(key, expires_at, headers=headers)
    return SourceUploadTarget(
        storage=storage.name,
        key=key,
        present=False,
        upload_url=url,
        headers=headers,
        expires_at=expires_at,
    )


def read_source(bucket: Bucket, storage: Storage, digest: str) -> bytes | None:
    with _storage_request():
        body = bucket.get(storage.source_key(digest))
    if body is not None and Content.of(body).sha256 != digest:
        raise EtudeError("source_archive_digest_mismatch", 422)
    return body
