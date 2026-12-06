"""Publish immutable checkpoints to Hugging Face Hub or object storage.

Computes the file's SHA-256 digest and byte length once, uploads the bytes
without mutating local state, and returns a commit-pinned `PinnedArtifact`
ready to embed in an `Entrant` or `Tournament`.
"""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import urllib.error
import urllib.request
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from urllib.parse import quote, unquote, urlsplit

from pydantic import JsonValue

from etude.artifacts import HfRef, HfRepoType, require_https_or_loopback
from etude.deadline import remaining
from etude.errors import EtudeError
from etude.records import PinnedArtifact
from etude.storage import storage_from_uri
from etude.tls import open_http, tls_context

__all__ = ("publish_checkpoint",)

_DEFAULT_HF_ENDPOINT = "https://huggingface.co"
_HF_PREFIXES: dict[str, HfRepoType] = {"datasets": "dataset", "spaces": "space"}
_CHUNK_BYTES = 64 * 1024


def _hash_file(path: Path) -> tuple[str, int, bytes]:
    hasher = hashlib.sha256()
    size = 0
    sample = bytearray()
    with path.open("rb") as handle:
        while chunk := handle.read(_CHUNK_BYTES):
            if len(sample) < 512:
                sample.extend(chunk[: 512 - len(sample)])
            hasher.update(chunk)
            size += len(chunk)
    return hasher.hexdigest(), size, bytes(sample)


def _parse_hf_destination(destination: str, default_revision: str) -> HfRef:
    parsed = urlsplit(destination)
    if parsed.scheme.lower() != "hf" or parsed.query or parsed.fragment:
        raise EtudeError(
            "invalid_publish_destination",
            422,
            detail=f"expected hf://owner/repo/path: {destination}",
        )
    raw_parts = [parsed.netloc, *(part for part in parsed.path.split("/") if part)]
    if not raw_parts or any(not part for part in raw_parts):
        raise EtudeError(
            "invalid_publish_destination",
            422,
            detail=f"incomplete hf destination: {destination}",
        )
    repo_type: HfRepoType = "model"
    index = 0
    if raw_parts[0] in _HF_PREFIXES:
        repo_type = _HF_PREFIXES[raw_parts[0]]
        index = 1
    if len(raw_parts) < index + 3:
        raise EtudeError(
            "invalid_publish_destination",
            422,
            detail=f"hf destination requires owner/repo/path: {destination}",
        )
    owner = raw_parts[index]
    repo_part = raw_parts[index + 1]
    if "@" in repo_part:
        repo, revision = repo_part.split("@", 1)
    else:
        repo, revision = repo_part, default_revision
    if not owner or not repo or not revision:
        raise EtudeError(
            "invalid_publish_destination",
            422,
            detail=f"empty owner, repo or revision in {destination}",
        )
    file_parts = raw_parts[index + 2 :]
    if any(part in (".", "..") or "\\" in part for part in file_parts):
        raise EtudeError(
            "invalid_publish_destination",
            422,
            detail=f"invalid path in {destination}",
        )
    file_path = "/".join(PurePosixPath(*file_parts).parts)
    return HfRef(repo_type=repo_type, owner=owner, repo=repo, revision=revision, path=file_path)


def _http_json(
    url: str,
    *,
    method: str,
    headers: dict[str, str],
    body: bytes,
) -> dict[str, object]:
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with open_http(request, timeout=remaining(), redirect=False) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        status = int(error.code)
        raise EtudeError(
            "hf_publish_failed",
            status,
            detail=f"Hugging Face Hub returned HTTP {status} for {url}",
        ) from None
    except urllib.error.URLError as error:
        raise EtudeError(
            "hf_publish_unreachable",
            503,
            detail=f"could not reach Hugging Face Hub: {error.reason}",
        ) from None
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except ValueError:
        raise EtudeError(
            "hf_publish_invalid_response",
            502,
            detail=f"invalid JSON response from {url}",
        ) from None
    if not isinstance(parsed, dict):
        raise EtudeError(
            "hf_publish_invalid_response",
            502,
            detail=f"expected JSON object from {url}",
        )
    return parsed


def _stream_put_file(url: str, path: Path, size: int, headers: dict[str, str]) -> None:
    """Stream a file over HTTP/HTTPS PUT in 64 KiB chunks without loading it into memory."""
    require_https_or_loopback(url, code="insecure_hf_lfs_url", label="LFS upload URL")
    parsed = urlsplit(url)
    host = parsed.hostname
    if not host:
        raise EtudeError("insecure_hf_lfs_url", 422, detail="LFS upload URL missing host")
    target = parsed.path or "/"
    if parsed.query:
        target = f"{target}?{parsed.query}"
    conn: http.client.HTTPConnection
    if parsed.scheme.lower() == "https":
        conn = http.client.HTTPSConnection(
            host, parsed.port or 443, timeout=remaining(), context=tls_context()
        )
    else:
        conn = http.client.HTTPConnection(host, parsed.port or 80, timeout=remaining())
    try:
        conn.putrequest("PUT", target)
        has_length = False
        for key, value in headers.items():
            if key.lower() == "content-length":
                has_length = True
            conn.putheader(key, value)
        if not has_length:
            conn.putheader("Content-Length", str(size))
        conn.endheaders()
        with path.open("rb") as handle:
            while chunk := handle.read(_CHUNK_BYTES):
                conn.send(chunk)
        response = conn.getresponse()
        response.read()
        if not (200 <= response.status < 300):
            raise EtudeError(
                "hf_lfs_upload_failed",
                int(response.status),
                detail=f"LFS upload returned HTTP {response.status}",
            )
    except OSError as error:
        raise EtudeError(
            "hf_lfs_upload_failed",
            503,
            detail=f"LFS upload failed: {error}",
        ) from None
    finally:
        conn.close()


def _upload_lfs(
    endpoint: str,
    ref: HfRef,
    path: Path,
    *,
    digest: str,
    size: int,
    auth_header: dict[str, str],
) -> None:
    prefix = "" if ref.repo_type == "model" else f"{ref.repo_type}s/"
    batch_url = f"{endpoint}/{prefix}{ref.owner}/{ref.repo}.git/info/lfs/objects/batch"
    payload = json.dumps(
        {
            "operation": "upload",
            "transfers": ["basic"],
            "objects": [{"oid": digest, "size": size}],
            "hash_algo": "sha256",
        }
    ).encode("utf-8")
    response = _http_json(
        batch_url,
        method="POST",
        headers={
            **auth_header,
            "Accept": "application/vnd.git-lfs+json",
            "Content-Type": "application/vnd.git-lfs+json",
        },
        body=payload,
    )
    objects = response.get("objects")
    if not isinstance(objects, list) or not objects or not isinstance(objects[0], dict):
        raise EtudeError("hf_lfs_invalid_batch", 502, detail="invalid LFS batch response")
    actions = objects[0].get("actions")
    if not isinstance(actions, dict):
        # Object already exists in LFS storage; no upload needed.
        return
    upload = actions.get("upload")
    if isinstance(upload, dict) and isinstance(upload.get("href"), str):
        upload_headers: dict[str, str] = {"Content-Length": str(size)}
        raw_headers = upload.get("header")
        if isinstance(raw_headers, dict):
            for key, value in raw_headers.items():
                if isinstance(key, str) and isinstance(value, str):
                    upload_headers[key] = value
        _stream_put_file(upload["href"], path, size, upload_headers)
    verify = actions.get("verify")
    if isinstance(verify, dict) and isinstance(verify.get("href"), str):
        require_https_or_loopback(
            verify["href"], code="insecure_hf_lfs_url", label="LFS verify URL"
        )
        verify_headers: dict[str, str] = {"Content-Type": "application/json"}
        raw_verify = verify.get("header")
        if isinstance(raw_verify, dict):
            for key, value in raw_verify.items():
                if isinstance(key, str) and isinstance(value, str):
                    verify_headers[key] = value
        verify_req = urllib.request.Request(
            verify["href"],
            data=json.dumps({"oid": digest, "size": size}).encode("utf-8"),
            headers=verify_headers,
            method="POST",
        )
        try:
            with open_http(verify_req, timeout=remaining(), redirect=False):
                pass
        except urllib.error.HTTPError as error:
            raise EtudeError(
                "hf_lfs_verify_failed",
                int(error.code),
                detail=f"LFS verify returned HTTP {error.code}",
            ) from None


def _publish_hf(
    path: Path,
    destination: str,
    *,
    artifact_name: str,
    digest: str,
    size: int,
    sample: bytes,
    metadata: Mapping[str, JsonValue] | None,
    token: str | None,
    hf_endpoint: str | None,
    revision: str,
    commit_message: str | None,
) -> PinnedArtifact:
    ref = _parse_hf_destination(destination, revision)
    resolved_token = token or os.environ.get("HF_TOKEN") or os.environ.get("HUGGING_FACE_HUB_TOKEN")
    if not resolved_token:
        raise EtudeError(
            "hf_token_missing",
            401,
            detail="set HF_TOKEN or pass token= to publish checkpoints to Hugging Face Hub",
        )
    endpoint = (hf_endpoint or os.environ.get("HF_ENDPOINT") or _DEFAULT_HF_ENDPOINT).rstrip("/")
    require_https_or_loopback(endpoint, code="insecure_hf_endpoint", label="Hugging Face endpoint")
    auth = {"Authorization": f"Bearer {resolved_token}"}
    api_prefix = f"{endpoint}/api/{ref.repo_type}s/{ref.owner}/{ref.repo}"
    quoted_rev = quote(ref.revision, safe="")

    preupload_body = json.dumps(
        {
            "files": [
                {
                    "path": ref.path,
                    "size": size,
                    "sample": base64.b64encode(sample).decode("ascii"),
                }
            ]
        }
    ).encode("utf-8")
    preupload = _http_json(
        f"{api_prefix}/preupload/{quoted_rev}",
        method="POST",
        headers={**auth, "Content-Type": "application/json"},
        body=preupload_body,
    )
    upload_mode = "regular"
    preupload_files = preupload.get("files")
    if isinstance(preupload_files, list) and preupload_files:
        first = preupload_files[0]
        if isinstance(first, dict) and first.get("uploadMode") == "lfs":
            upload_mode = "lfs"

    if upload_mode == "lfs":
        _upload_lfs(endpoint, ref, path, digest=digest, size=size, auth_header=auth)
        file_op: dict[str, object] = {
            "key": "lfsFile",
            "value": {
                "path": ref.path,
                "algo": "sha256",
                "oid": digest,
                "size": size,
            },
        }
    else:
        file_op = {
            "key": "file",
            "value": {
                "path": ref.path,
                "content": base64.b64encode(path.read_bytes()).decode("ascii"),
                "encoding": "base64",
            },
        }

    summary = commit_message or f"Publish {artifact_name} ({digest[:12]})"
    lines: list[str] = [
        json.dumps({"key": "header", "value": {"summary": summary, "description": ""}}),
        json.dumps(file_op),
    ]
    if metadata is not None:
        card = json.dumps(
            {
                "artifact": {
                    "name": artifact_name,
                    "path": ref.path,
                    "sha256": digest,
                    "bytes": size,
                },
                "metadata": dict(metadata),
            },
            indent=2,
            sort_keys=True,
        ).encode("utf-8")
        lines.append(
            json.dumps(
                {
                    "key": "file",
                    "value": {
                        "path": f"{ref.path}.etude.json",
                        "content": base64.b64encode(card).decode("ascii"),
                        "encoding": "base64",
                    },
                }
            )
        )
    ndjson = ("\n".join(lines) + "\n").encode("utf-8")
    commit = _http_json(
        f"{api_prefix}/commit/{quoted_rev}",
        method="POST",
        headers={**auth, "Content-Type": "application/x-ndjson"},
        body=ndjson,
    )
    commit_oid = commit.get("commitOid")
    if not isinstance(commit_oid, str) or not commit_oid:
        raise EtudeError(
            "hf_publish_missing_commit",
            502,
            detail="Hugging Face Hub commit response did not return commitOid",
        )
    pinned_ref = HfRef(
        repo_type=ref.repo_type,
        owner=ref.owner,
        repo=ref.repo,
        revision=commit_oid,
        path=ref.path,
    )
    return PinnedArtifact(
        name=artifact_name,
        uri=pinned_ref.canonical_uri,
        sha256=digest,
        bytes=size,
    )


def _publish_storage(
    path: Path,
    destination: str,
    *,
    artifact_name: str,
    digest: str,
    size: int,
    metadata: Mapping[str, JsonValue] | None,
) -> PinnedArtifact:
    scheme, sep, remainder = destination.partition("://")
    lower = scheme.lower()
    if not sep or lower not in ("s3", "r2", "file"):
        raise EtudeError(
            "unsupported_publish_scheme",
            422,
            detail=f"expected hf://, r2://, s3://, or file:// destination: {destination}",
        )
    if lower in ("s3", "r2"):
        bucket, slash, key = remainder.partition("/")
        if not bucket or not slash or not key:
            raise EtudeError(
                "invalid_publish_destination",
                422,
                detail=f"{lower}:// destination requires bucket and key: {destination}",
            )
        store = storage_from_uri(f"{lower}://{bucket}")
        store.put_file(key, path)
        if metadata is not None:
            card = json.dumps(
                {
                    "artifact": {"name": artifact_name, "sha256": digest, "bytes": size},
                    "metadata": dict(metadata),
                },
                indent=2,
                sort_keys=True,
            ).encode("utf-8")
            store.put(f"{key}.etude.json", card)
        return PinnedArtifact(name=artifact_name, uri=store.uri(key), sha256=digest, bytes=size)

    parsed = urlsplit(destination)
    target = Path(unquote(parsed.path))
    if not target.name:
        raise EtudeError(
            "invalid_publish_destination",
            422,
            detail=f"file:// destination requires a file path: {destination}",
        )
    store = storage_from_uri(target.parent.as_uri())
    store.put_file(target.name, path)
    if metadata is not None:
        card = json.dumps(
            {
                "artifact": {"name": artifact_name, "sha256": digest, "bytes": size},
                "metadata": dict(metadata),
            },
            indent=2,
            sort_keys=True,
        ).encode("utf-8")
        store.put(f"{target.name}.etude.json", card)
    return PinnedArtifact(name=artifact_name, uri=target.as_uri(), sha256=digest, bytes=size)


def publish_checkpoint(
    source: Path | str,
    destination: str,
    *,
    name: str | None = None,
    metadata: Mapping[str, JsonValue] | None = None,
    token: str | None = None,
    hf_endpoint: str | None = None,
    revision: str = "main",
    commit_message: str | None = None,
) -> PinnedArtifact:
    """Upload a local checkpoint to `hf://`, `r2://`, `s3://`, or `file://` and return its pinned artifact."""
    path = Path(source)
    if not path.is_file():
        raise EtudeError("checkpoint_not_found", 404, detail=f"checkpoint file not found: {path}")
    artifact_name = name or path.name
    digest, size, sample = _hash_file(path)
    if destination.lower().startswith("hf://"):
        return _publish_hf(
            path,
            destination,
            artifact_name=artifact_name,
            digest=digest,
            size=size,
            sample=sample,
            metadata=metadata,
            token=token,
            hf_endpoint=hf_endpoint,
            revision=revision,
            commit_message=commit_message,
        )
    return _publish_storage(
        path,
        destination,
        artifact_name=artifact_name,
        digest=digest,
        size=size,
        metadata=metadata,
    )
