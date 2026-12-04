"""Count bytes actually returned by a directory or a bucket fixture, without simulated latency."""

from __future__ import annotations

import hashlib
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from urllib.parse import parse_qs, quote, unquote, urlsplit

from etude.aws import Keys
from etude.s3 import Bucket
from etude.storage import Storage
from etude.transport import HTTPReply


class MeasuredStorage:
    def __init__(self, storage: Storage) -> None:
        self.storage = storage
        self.name = storage.name
        self._lock = Lock()
        self.bytes = 0
        self.requests = 0
        self.ranges = 0
        self.uploads = 0
        self.written = 0  # bytes uploaded, replaced objects included
        self.listings = 0
        self.listed: list[str] = []  # prefixes listed, in order
        self.uploaded: list[str] = []
        self.got: list[str] = []  # keys asked for, a missing one included

    def put(self, key: str, data: bytes) -> None:
        self.storage.put(key, data)
        with self._lock:
            self.uploaded.append(key)
            self.uploads += 1
            self.written += len(data)

    def put_file(self, key: str, path: Path) -> None:
        size = path.stat().st_size
        self.storage.put_file(key, path)
        with self._lock:
            self.uploaded.append(key)
            self.uploads += 1
            self.written += size

    def delete(self, key: str) -> bool:
        return self.storage.delete(key)

    def get(self, key: str) -> bytes:
        with self._lock:
            self.got.append(key)
        body = self.storage.get(key)
        with self._lock:
            self.bytes += len(body)
            self.requests += 1
        return body

    def get_range(self, key: str, start: int, length: int) -> bytes:
        body = self.storage.get_range(key, start, length)
        with self._lock:
            self.bytes += len(body)
            self.requests += 1
            self.ranges += 1
        return body

    def keys(self, prefix: str) -> list[str]:
        with self._lock:
            self.listings += 1
            self.listed.append(prefix)
        return self.storage.keys(prefix)

    def versions(self, prefix: str) -> dict[str, str]:
        with self._lock:
            self.listings += 1
            self.listed.append(prefix)
        return self.storage.versions(prefix)

    def uri(self, key: str) -> str:
        return self.storage.uri(key)


@dataclass(frozen=True)
class _Object:
    body: bytes
    modified: datetime

    @property
    def etag(self) -> str:
        return '"' + hashlib.sha256(self.body).hexdigest() + '"'


class MemoryBucket:
    """A counted S3 wire fixture with conditional reads and paged listings."""

    def __init__(self, *, page_size: int = 1000) -> None:
        self.name: str | None = None
        self._objects: dict[str, _Object] = {}
        self._uploads: dict[str, dict[int, bytes]] = {}
        self._lock = Lock()
        self._page_size = page_size
        self.list_pages = 0
        self.bytes = 0
        self.requests = 0
        self.read: dict[str, int] = {}

    def bucket(self, name: str, region: str = "us-east-1", *, account: str | None = None) -> Bucket:
        self.name = name
        return Bucket(
            name, region, Keys(access_key="fixture", secret_key="fixture"), self, account=account
        )

    def stored(self) -> int:
        with self._lock:
            return sum(len(item.body) for item in self._objects.values())

    def versions(self, prefix: str) -> dict[str, str]:
        with self._lock:
            return {
                key: f"{item.etag}:{len(item.body)}:{item.modified}"
                for key, item in self._objects.items()
                if key.startswith(prefix)
            }

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        address = urlsplit(url)
        key = unquote(address.path.removeprefix("/"))
        if re.fullmatch(r"s3\.[a-z0-9-]+\.amazonaws\.com", address.netloc):
            bucket, _, key = key.partition("/")
            assert bucket == self.name
        query = {
            name: values[0]
            for name, values in parse_qs(address.query, keep_blank_values=True).items()
        }
        fields = {name.lower(): value for name, value in headers.items()}
        with self._lock:
            if method == "GET":
                if "list-type" in query:
                    self.list_pages += 1
                    return self._list(query)
                self.requests += 1
                reply = self._get(key, fields)
                if reply.status in (200, 206):
                    self.bytes += len(reply.body)
                    self.read[key] = self.read.get(key, 0) + len(reply.body)
                return reply
            if "uploads" in query and method == "POST":
                upload = str(len(self._uploads))
                self._uploads[upload] = {}
                return HTTPReply(status=200, body=f"<UploadId>{upload}</UploadId>".encode())
            if "uploadId" in query:
                return self._multipart(method, query, key, body)
            if method == "PUT":
                assert body is not None
                if fields.get("if-none-match") == "*" and key in self._objects:
                    return HTTPReply(status=412, body=b"")
                self._objects[key] = _Object(body, datetime.now(UTC))
                return HTTPReply(status=200, body=b"")
            if method == "DELETE":
                self._objects.pop(key, None)
                return HTTPReply(status=204, body=b"")
        raise AssertionError(f"unsupported fixture method {method}")

    def _get(self, key: str, headers: dict[str, str]) -> HTTPReply:
        item = self._objects.get(key)
        if item is None:
            return HTTPReply(status=404, body=b"<Error><Code>NoSuchKey</Code></Error>")
        fields = {"etag": item.etag}
        if headers.get("if-match", item.etag) != item.etag:
            return HTTPReply(status=412, body=b"", headers=fields)
        if headers.get("if-none-match") == item.etag:
            return HTTPReply(status=304, body=b"", headers=fields)
        body = item.body
        requested = headers.get("range")
        if requested is None:
            return HTTPReply(
                status=200, body=body, headers={**fields, "content-length": str(len(body))}
            )
        start_text, _, end_text = requested.removeprefix("bytes=").partition("-")
        start = int(start_text)
        end = min(int(end_text), len(body) - 1) if end_text else len(body) - 1
        if start > end:
            return HTTPReply(status=416, body=b"")
        fields["content-range"] = f"bytes {start}-{end}/{len(body)}"
        part = body[start : end + 1]
        return HTTPReply(
            status=206, body=part, headers={**fields, "content-length": str(len(part))}
        )

    def _list(self, query: dict[str, str]) -> HTTPReply:
        prefix = query.get("prefix", "")
        after = query.get("continuation-token") or query.get("start-after", "")
        delimiter = query.get("delimiter", "")
        entries: dict[str, _Object | None] = {}
        for key, stored in self._objects.items():
            if not key.startswith(prefix):
                continue
            tail = key.removeprefix(prefix)
            if delimiter and delimiter in tail:
                entries[prefix + tail.partition(delimiter)[0] + delimiter] = None
            else:
                entries[key] = stored
        keys = sorted(key for key in entries if key > after)
        size = min(self._page_size, int(query.get("max-keys", "1000")))
        page = ET.Element("ListBucketResult", xmlns="http://s3.amazonaws.com/doc/2006-03-01/")
        encoded = query.get("encoding-type") == "url"
        if encoded:
            ET.SubElement(page, "EncodingType").text = "url"
        ET.SubElement(page, "IsTruncated").text = "true" if len(keys) > size else "false"
        if len(keys) > size:
            ET.SubElement(page, "NextContinuationToken").text = keys[size - 1]
        for key in keys[:size]:
            name = quote(key, safe="/") if encoded else key
            item = entries[key]
            if item is None:
                node = ET.SubElement(page, "CommonPrefixes")
                ET.SubElement(node, "Prefix").text = name
            else:
                node = ET.SubElement(page, "Contents")
                ET.SubElement(node, "Key").text = name
                ET.SubElement(node, "ETag").text = item.etag
                ET.SubElement(node, "Size").text = str(len(item.body))
                ET.SubElement(node, "LastModified").text = item.modified.isoformat()
        return HTTPReply(status=200, body=ET.tostring(page))

    def _multipart(
        self, method: str, query: dict[str, str], key: str, body: bytes | None
    ) -> HTTPReply:
        upload = query["uploadId"]
        if method == "DELETE":
            del self._uploads[upload]
            return HTTPReply(status=204, body=b"")
        assert body is not None
        if method == "PUT":
            self._uploads[upload][int(query["partNumber"])] = body
            return HTTPReply(
                status=200, body=b"", headers={"etag": _Object(body, datetime.now(UTC)).etag}
            )
        assert method == "POST"
        parts = self._uploads.pop(upload)
        self._objects[key] = _Object(
            b"".join(parts[number] for number in sorted(parts)), datetime.now(UTC)
        )
        return HTTPReply(status=200, body=b"<CompleteMultipartUploadResult/>")
