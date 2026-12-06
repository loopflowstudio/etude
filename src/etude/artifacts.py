"""Content-addressed external artifacts staged read-only through Etude's shared cache.

Supports commit-pinned `hf://` (Hugging Face Hub), `r2://`/`s3://` (via
`etude.storage`), `https://` (TLS 1.3 via `etude.tls`, plus loopback `http://`
for local tests), and `file://`. Every artifact is verified against its pinned
SHA-256 and byte length in `etude.cache.Cache` before being exposed read-only.
"""

from __future__ import annotations

import os
import shutil
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Literal
from urllib.parse import quote, unquote, urljoin, urlsplit

from pydantic import Field, field_validator

from etude.cache import Artifact, Cache, Fetched, Source
from etude.deadline import remaining
from etude.errors import EtudeError
from etude.records import Digest, Record
from etude.storage import storage_from_uri
from etude.tls import loopback, open_http

__all__ = (
    "PinnedArtifact",
    "HfRef",
    "parse_hf_uri",
    "resolve_hf_url",
    "stage_artifact",
    "stage_artifacts",
)

type HfRepoType = Literal["model", "dataset", "space"]
_HF_PREFIXES: dict[str, HfRepoType] = {"datasets": "dataset", "spaces": "space"}
_DEFAULT_HF_ENDPOINT = "https://huggingface.co"
_ARTIFACT_SCHEMES = frozenset({"hf", "r2", "s3", "https", "http", "file"})
_MAX_REDIRECTS = 5
_REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})


class PinnedArtifact(Record):
    """Immutable external file verified by SHA-256 and byte length before read-only staging."""

    name: str = Field(min_length=1, max_length=200)
    uri: str = Field(min_length=1)
    sha256: Digest
    bytes: int = Field(ge=0)

    @field_validator("name")
    @classmethod
    def _relative_name(cls, value: str) -> str:
        if "\\" in value or value.startswith("/"):
            raise ValueError("artifact_name_must_be_relative_posix_path")
        parts = PurePosixPath(value).parts
        if not parts or any(part in ("", ".", "..") for part in parts):
            raise ValueError("artifact_name_must_not_traverse")
        return "/".join(parts)

    @field_validator("uri")
    @classmethod
    def _supported_scheme(cls, value: str) -> str:
        scheme = urlsplit(value).scheme.lower()
        if scheme not in _ARTIFACT_SCHEMES:
            raise ValueError(f"unsupported_artifact_scheme:{scheme or 'none'}")
        return value


@dataclass(frozen=True)
class HfRef:
    """A commit-pinned file on Hugging Face Hub (`hf://[datasets|spaces/]owner/repo@rev/path`)."""

    repo_type: HfRepoType
    owner: str
    repo: str
    revision: str
    path: str

    @property
    def canonical_uri(self) -> str:
        prefix = "" if self.repo_type == "model" else f"{self.repo_type}s/"
        return f"hf://{prefix}{self.owner}/{self.repo}@{self.revision}/{self.path}"


def require_https_or_loopback(url: str, *, code: str, label: str) -> None:
    """Enforce HTTPS (TLS 1.3) for all non-loopback URLs."""
    scheme = urlsplit(url).scheme.lower()
    if scheme == "https" or (scheme == "http" and loopback(url)):
        return
    raise EtudeError(
        code,
        422,
        detail=f"{label} must use https:// (or loopback http:// for local tests)",
    )


def parse_hf_uri(uri: str) -> HfRef:
    """Parse an immutable Hugging Face URI requiring an explicit `@revision`."""
    parsed = urlsplit(uri)
    if parsed.scheme.lower() != "hf" or parsed.query or parsed.fragment:
        raise EtudeError("invalid_hf_uri", 422, detail=f"expected hf://owner/repo@rev/path: {uri}")
    raw_parts = [parsed.netloc, *(part for part in parsed.path.split("/") if part)]
    if not raw_parts or any(not part for part in raw_parts):
        raise EtudeError("invalid_hf_uri", 422, detail=f"incomplete hf URI: {uri}")

    repo_type: HfRepoType = "model"
    index = 0
    if raw_parts[0] in _HF_PREFIXES:
        repo_type = _HF_PREFIXES[raw_parts[0]]
        index = 1

    if len(raw_parts) < index + 3:
        raise EtudeError(
            "invalid_hf_uri",
            422,
            detail=f"hf URI requires owner/repo@revision/path: {uri}",
        )
    owner = raw_parts[index]
    repo_and_rev = raw_parts[index + 1]
    if "@" not in repo_and_rev:
        raise EtudeError(
            "hf_uri_missing_revision",
            422,
            detail=f"hf URI must pin @revision for immutability: {uri}",
        )
    repo, revision = repo_and_rev.split("@", 1)
    if not owner or not repo or not revision:
        raise EtudeError("invalid_hf_uri", 422, detail=f"empty owner, repo or revision: {uri}")

    file_parts = raw_parts[index + 2 :]
    if any(part in (".", "..") or "\\" in part for part in file_parts):
        raise EtudeError("invalid_hf_uri", 422, detail=f"invalid file path in hf URI: {uri}")
    file_path = "/".join(PurePosixPath(*file_parts).parts)
    return HfRef(repo_type=repo_type, owner=owner, repo=repo, revision=revision, path=file_path)


def resolve_hf_url(ref: HfRef, *, endpoint: str | None = None) -> str:
    """Build the Hugging Face Hub resolve HTTPS URL for a parsed `HfRef`."""
    base = (endpoint or os.environ.get("HF_ENDPOINT") or _DEFAULT_HF_ENDPOINT).rstrip("/")
    require_https_or_loopback(base, code="insecure_hf_endpoint", label="Hugging Face endpoint")
    prefix = "" if ref.repo_type == "model" else f"{ref.repo_type}s/"
    quoted_rev = quote(ref.revision, safe="")
    quoted_path = quote(ref.path, safe="/")
    return f"{base}/{prefix}{ref.owner}/{ref.repo}/resolve/{quoted_rev}/{quoted_path}"


def _origin(url: str) -> tuple[str, str]:
    parsed = urlsplit(url)
    return parsed.scheme.lower(), parsed.netloc.lower()


class _HttpSource:
    """Download pinned bytes over HTTPS (TLS 1.3) without leaking auth on cross-origin redirects."""

    def __init__(self, url: str, *, headers: dict[str, str] | None = None) -> None:
        self._url = url
        self._headers = headers or {}
        self.reused_bytes = 0

    def _get(self, headers: dict[str, str]) -> tuple[int, bytes, str | None]:
        current_url = self._url
        initial_origin = _origin(current_url)
        current_headers = dict(headers)
        for _ in range(_MAX_REDIRECTS + 1):
            request = urllib.request.Request(current_url, headers=current_headers, method="GET")
            try:
                with open_http(request, timeout=remaining(), redirect=False) as response:
                    return response.status, response.read(), response.headers.get("ETag")
            except urllib.error.HTTPError as error:
                if error.code in _REDIRECT_CODES and (location := error.headers.get("Location")):
                    next_url = urljoin(current_url, location)
                    next_origin = _origin(next_url)
                    if next_origin[0] not in ("https", "http"):
                        raise EtudeError(
                            "artifact_redirect_refused",
                            422,
                            detail=f"unsupported redirect scheme for {self._url}",
                        ) from None
                    if next_origin[0] == "http" and not loopback(next_url):
                        raise EtudeError(
                            "artifact_redirect_downgrade",
                            422,
                            detail=f"refused non-loopback http redirect fetching {self._url}",
                        ) from None
                    if initial_origin[0] == "https" and next_origin[0] != "https":
                        raise EtudeError(
                            "artifact_redirect_downgrade",
                            422,
                            detail=f"refused https->http redirect fetching {self._url}",
                        ) from None
                    if next_origin != initial_origin:
                        current_headers = {
                            k: v for k, v in current_headers.items() if k.lower() != "authorization"
                        }
                    current_url = next_url
                    continue
                raise
        raise EtudeError(
            "artifact_too_many_redirects",
            502,
            detail=f"too many redirects fetching {self._url}",
        )

    def read(self, start: int, end: int | None, etag: str | None) -> Fetched:
        headers = dict(self._headers)
        if start > 0 or end is not None:
            end_text = "" if end is None else str(end)
            headers["Range"] = f"bytes={start}-{end_text}"
        if etag is not None:
            headers["If-Match"] = etag
        try:
            status, body, response_etag = self._get(headers)
            if (start > 0 or end is not None) and status == 200:
                # Servers ignoring Range return the full body; slice to the requested span.
                stop = None if end is None else end + 1
                body = body[start:stop]
            return Fetched(body=body, etag=response_etag)
        except urllib.error.HTTPError as error:
            raise EtudeError(
                "artifact_fetch_failed",
                error.code,
                detail=f"HTTP {error.code} fetching {self._url}",
            ) from error

    def changed(self, etag: str) -> Fetched | None:
        headers = {**self._headers, "If-None-Match": etag}
        try:
            _, body, response_etag = self._get(headers)
            return Fetched(body=body, etag=response_etag)
        except urllib.error.HTTPError as error:
            if error.code == 304:
                return None
            raise EtudeError(
                "artifact_fetch_failed",
                error.code,
                detail=f"HTTP {error.code} checking {self._url}",
            ) from error

    def reused(self, size_bytes: int, start: int | None, end: int | None) -> None:
        del start, end
        self.reused_bytes += size_bytes


class _FileSource:
    """Read pinned bytes from a local `file://` URI into `Cache` for verification."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self.reused_bytes = 0

    def read(self, start: int, end: int | None, etag: str | None) -> Fetched:
        del etag
        if not self._path.is_file():
            raise EtudeError("artifact_not_found", 404, detail=str(self._path))
        with self._path.open("rb") as stream:
            stream.seek(start)
            data = stream.read() if end is None else stream.read(end - start + 1)
        return Fetched(body=data, etag=None)

    def changed(self, etag: str) -> Fetched | None:
        del etag
        return self.read(0, None, None)

    def reused(self, size_bytes: int, start: int | None, end: int | None) -> None:
        del start, end
        self.reused_bytes += size_bytes


class _BucketSource:
    """Read a pinned object from an `s3://` or `r2://` URI through `etude.storage`."""

    def __init__(self, uri: str) -> None:
        scheme, _, rest = uri.partition("://")
        bucket, _, key = rest.partition("/")
        if not bucket or not key:
            raise EtudeError("invalid_artifact_uri", 422, detail=f"missing object key: {uri}")
        self._storage = storage_from_uri(f"{scheme}://{bucket}")
        self._key = key
        self.reused_bytes = 0

    def read(self, start: int, end: int | None, etag: str | None) -> Fetched:
        del etag
        if start == 0 and end is None:
            return Fetched(body=self._storage.get(self._key), etag=None)
        if end is None:
            data = self._storage.get(self._key)[start:]
        else:
            data = self._storage.get_range(self._key, start, end - start + 1)
        return Fetched(body=data, etag=None)

    def changed(self, etag: str) -> Fetched | None:
        del etag
        return self.read(0, None, None)

    def reused(self, size_bytes: int, start: int | None, end: int | None) -> None:
        del start, end
        self.reused_bytes += size_bytes


def _source_for(
    pinned: PinnedArtifact, *, hf_endpoint: str | None = None
) -> tuple[Artifact, Source]:
    scheme = urlsplit(pinned.uri).scheme.lower()
    if scheme == "hf":
        ref = parse_hf_uri(pinned.uri)
        url = resolve_hf_url(ref, endpoint=hf_endpoint)
        headers: dict[str, str] = {}
        if token := os.environ.get("HF_TOKEN"):
            headers["Authorization"] = f"Bearer {token}"
        artifact = Artifact(
            location=ref.canonical_uri,
            sha256=pinned.sha256,
            size_bytes=pinned.bytes,
            immutable=True,
        )
        return artifact, _HttpSource(url, headers=headers)
    if scheme in ("https", "http"):
        require_https_or_loopback(pinned.uri, code="insecure_artifact_uri", label="Artifact URI")
        artifact = Artifact(
            location=pinned.uri,
            sha256=pinned.sha256,
            size_bytes=pinned.bytes,
            immutable=True,
        )
        return artifact, _HttpSource(pinned.uri)
    if scheme == "file":
        parsed = urlsplit(pinned.uri)
        local_path = Path(unquote(parsed.path))
        artifact = Artifact(
            location=local_path.resolve().as_uri(),
            sha256=pinned.sha256,
            size_bytes=pinned.bytes,
            immutable=True,
        )
        return artifact, _FileSource(local_path)
    if scheme in ("s3", "r2"):
        artifact = Artifact(
            location=pinned.uri,
            sha256=pinned.sha256,
            size_bytes=pinned.bytes,
            immutable=True,
        )
        return artifact, _BucketSource(pinned.uri)
    raise EtudeError("unsupported_artifact_scheme", 422, detail=pinned.uri)


def stage_artifact(
    pinned: PinnedArtifact,
    *,
    holder: str,
    staging_dir: Path,
    cache: Cache | None = None,
    hf_endpoint: str | None = None,
) -> Path:
    """Verify and pin one external artifact in Etude's shared read-only cache."""
    active_cache = cache or Cache()
    artifact, source = _source_for(pinned, hf_endpoint=hf_endpoint)
    return active_cache.hold(
        artifact,
        source,
        holder=holder,
        staging=staging_dir / pinned.name,
    )


def stage_artifacts(
    artifacts: Sequence[PinnedArtifact],
    directory: Path,
    *,
    holder: str,
    cache: Cache | None = None,
    hf_endpoint: str | None = None,
) -> dict[str, Path]:
    """Expose every pinned artifact read-only at `directory / artifact.name`."""
    directory.mkdir(parents=True, exist_ok=True)
    staged: dict[str, Path] = {}
    for pinned in artifacts:
        held = stage_artifact(
            pinned,
            holder=holder,
            staging_dir=directory,
            cache=cache,
            hf_endpoint=hf_endpoint,
        )
        destination = directory / pinned.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists() or destination.is_symlink():
            destination.unlink()
        try:
            os.link(held, destination)
        except OSError:
            shutil.copyfile(held, destination)
            destination.chmod(0o444)
        staged[pinned.name] = destination
    return staged
