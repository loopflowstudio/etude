"""Request signing against the examples Amazon publishes; nothing here reaches the network."""

from __future__ import annotations

import base64
import io
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from etude.aws import Keys
from etude.cache import Cache
from etude.errors import EtudeError
from etude.launch.records import Storage as Place
from etude.launch.schemas import Work
from etude.launch.storage.bucket import BucketStorage
from etude.launch.worker.courier import _Folder
from etude.s3 import AlreadyThere, Bucket, BucketProvider, Denied, Grant, open_bucket, post, put
from etude.spec import Input
from etude.storage import S3Storage, store_identity
from etude.storage_timeout import StorageUnavailable
from etude.transport import HTTPReply
from tests.run.storage import MemoryBucket

# From "Signature Calculations for the Authorization Header" in the S3 API reference.
KEYS = Keys(
    access_key="AKIAIOSFODNN7EXAMPLE", secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
)
WHEN = datetime(2013, 5, 24, tzinfo=UTC)


class Storage:
    def __init__(self, replies: list[HTTPReply | OSError]) -> None:
        self.replies = replies
        self.asked: list[tuple[str, str, bytes | None, dict[str, str]]] = []

    def __call__(
        self, method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> HTTPReply:
        self.asked.append((method, url, body, headers))
        reply = self.replies.pop(0)
        if isinstance(reply, OSError):
            raise reply
        return reply


def bucket(storage: Storage) -> Bucket:
    return Bucket(
        "examplebucket",
        "us-east-1",
        KEYS,
        storage,
        clock=lambda: WHEN,
        host="examplebucket.s3.amazonaws.com",
    )


def test_a_get_is_signed_as_amazon_documents() -> None:
    storage = Storage(replies=[HTTPReply(status=200, body=b"hello")])
    assert bucket(storage)._ask("GET", "test.txt", extra={"Range": "bytes=0-9"}) == HTTPReply(
        status=200, body=b"hello"
    )
    ((method, url, _, headers),) = storage.asked
    assert (method, url) == ("GET", "https://examplebucket.s3.amazonaws.com/test.txt")
    assert headers["authorization"] == (
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, "
        "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, "
        "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    )


def test_a_listing_is_signed_as_amazon_documents_and_follows_pages() -> None:
    page = (
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        "<IsTruncated>{more}</IsTruncated>{token}<Contents><Key>{key}</Key><Size>1</Size></Contents>"
        "</ListBucketResult>"
    )
    first = page.format(
        more="true", token="<NextContinuationToken>t1</NextContinuationToken>", key="a/1"
    )
    storage = Storage(
        replies=[
            HTTPReply(status=200, body=first.encode()),
            HTTPReply(status=200, body=page.format(more="false", token="", key="a/2").encode()),
        ]
    )
    assert bucket(storage).list("a/") == ["a/1", "a/2"]
    assert "continuation-token=t1" in storage.asked[1][1]
    # Amazon's listing example signs max-keys=2&prefix=J; the same request through `_ask`:
    again = Storage(replies=[HTTPReply(status=200, body=b"")])
    bucket(again)._ask("GET", "", query={"max-keys": "2", "prefix": "J"})
    assert again.asked[0][3]["authorization"].endswith(
        "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
    )


def test_a_reading_link_is_signed_as_amazon_documents() -> None:
    assert bucket(Storage(replies=[])).get_url("test.txt", WHEN + timedelta(days=1)) == (
        "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
        "&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host"
        "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
    )


def test_a_put_link_signs_the_size_condition_and_checksum() -> None:
    held = bucket(Storage([]))
    until = WHEN + timedelta(minutes=15)
    headers = {"X-Amz-Checksum-Sha256": "abc=", "If-None-Match": "*", "Content-Length": "14"}
    url = held.put_url("sources/a.tar", until, headers=headers)
    query = parse_qs(urlsplit(url).query)
    assert query["X-Amz-SignedHeaders"] == [
        "content-length;host;if-none-match;x-amz-checksum-sha256"
    ]
    assert (
        held.put_url("sources/a.tar", until, headers=dict(reversed(list(headers.items())))) == url
    )
    for name, value in headers.items():
        changed = held.put_url("sources/a.tar", until, headers={**headers, name: value + "0"})
        assert parse_qs(urlsplit(changed).query)["X-Amz-Signature"] != query["X-Amz-Signature"]


def test_head_retries_reads_without_downloading_the_object() -> None:
    storage = Storage(
        [
            TimeoutError(),
            HTTPReply(200, b"", {"content-length": "14", "x-amz-checksum-sha256": "abc="}),
            HTTPReply(404, b""),
            HTTPReply(200, b""),
        ]
    )
    held = bucket(storage)
    found = held.head("sources/a.tar", checksum=True)
    assert found is not None and (found.size_bytes, found.checksum_sha256) == (14, "abc=")
    assert held.head("sources/missing.tar") is None
    with pytest.raises(StorageUnavailable, match="Content-Length"):
        held.head("sources/unreported.tar")
    assert [
        (method, body, headers.get("x-amz-checksum-mode"))
        for method, _, body, headers in storage.asked
    ] == [
        ("HEAD", None, "ENABLED"),
        ("HEAD", None, "ENABLED"),
        ("HEAD", None, None),
        ("HEAD", None, None),
    ]


def test_immutable_link_put_retries_a_transient_failure_and_accepts_a_race() -> None:
    url = "https://example.test/one?signature=secret"
    storage = Storage([HTTPReply(503, b""), HTTPReply(412, b"")])
    with pytest.raises(AlreadyThere, match="^PUT by link$"):
        put(url, b"gzip", headers={"If-None-Match": "*", "Content-Length": "4"}, send=storage)
    assert len(storage.asked) == 2
    assert {body for _, _, body, _ in storage.asked} == {b"gzip"}
    assert {headers["content-type"] for _, _, _, headers in storage.asked} == {
        "application/octet-stream"
    }
    refused = Storage([HTTPReply(412, b"")])
    with pytest.raises(StorageUnavailable, match="^PUT by link: status 412$"):
        put(url, b"gzip", send=refused)


@pytest.mark.parametrize(
    "headers",
    [
        {"Content-Length": "9"},
        {"Host": "another.test"},
        {"Authorization": "secret"},
        {"Transfer-Encoding": "chunked"},
        {"One": "a\r\nTwo: b"},
        {"One": "a", "one": "b"},
    ],
)
def test_link_put_rejects_unsafe_headers_before_sending(headers: dict[str, str]) -> None:
    storage = Storage([])
    with pytest.raises(ValueError, match="signed upload"):
        put("https://example.test/one", b"gzip", headers=headers, send=storage)
    assert storage.asked == []


def test_link_put_timeout_does_not_retry_or_show_the_signed_link() -> None:
    url = "https://example.test/one?signature=secret"
    storage = Storage([TimeoutError(url)])
    with pytest.raises(
        StorageUnavailable, match="^PUT by link: storage request timed out"
    ) as error:
        put(url, b"gzip", send=storage)
    assert len(storage.asked) == 1
    assert url not in str(error.value)


def test_link_put_refuses_a_cleartext_remote_url_without_showing_it() -> None:
    url = "http://example.test/one?signature=secret"
    storage = Storage([])
    with pytest.raises(ValueError, match="^invalid signed upload URL$"):
        put(url, b"gzip", send=storage)
    assert storage.asked == []


@pytest.mark.parametrize(
    ("name", "endpoint"),
    [
        ("examplebucket", "https://examplebucket.s3.{region}.amazonaws.com"),
        ("trial.data", "https://s3.{region}.amazonaws.com/trial.data"),
    ],
)
def test_bucket_resigns_for_aws_region_hint(name: str, endpoint: str) -> None:
    storage = Storage(
        [
            HTTPReply(status=301, body=b"", headers={"x-amz-bucket-region": "us-west-2"}),
            HTTPReply(status=200, body=b"weights"),
            HTTPReply(status=200, body=b"weights"),
        ]
    )
    held = Bucket(name, "us-east-1", KEYS, storage, clock=lambda: WHEN)
    assert held.get("model%?#") == held.get("model%?#") == b"weights"
    assert [url for _, url, _, _ in storage.asked] == [
        endpoint.format(region=region) + "/model%25%3F%23"
        for region in ("us-east-1", "us-west-2", "us-west-2")
    ]
    assert "/us-west-2/s3/aws4_request" in storage.asked[1][3]["authorization"]


def test_dotted_bucket_address_survives_links_forms_and_courier_grants(tmp_path: Path) -> None:
    memory = MemoryBucket("trial.data", "us-west-2")
    urls: list[str] = []

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        urls.append(url)
        if url == "https://sts.us-west-2.amazonaws.com/":
            return HTTPReply(200, GRANTED)
        return memory(method, url, body, headers)

    held = Bucket("trial.data", "us-west-2", KEYS, send, clock=lambda: WHEN)
    endpoint = "https://s3.us-west-2.amazonaws.com/trial.data"
    until = WHEN + timedelta(hours=1)
    grant = Grant.model_validate_json(held.grant("runs/", until, "trial").model_dump_json())
    assert grant.form is not None and grant.form.url == endpoint
    assert grant.bucket is not None and grant.bucket.host == "s3.us-west-2.amazonaws.com"
    key = "model%?#.pt"
    target = endpoint + "/runs/model%25%3F%23.pt"
    _Folder(grant, send).write(key, io.BytesIO(b"weights"))
    assert held.url("runs/" + key) == target
    assert held.get_url("runs/" + key, until).partition("?")[0] == target
    assert held.put_url("runs/" + key, until).partition("?")[0] == target
    storage = S3Storage(held, "runs", cache=Cache(tmp_path / "cache"))
    assert store_identity(storage) == endpoint + "/runs/"
    assert storage.get(key) == b"weights"
    assert storage.keys("") == [key]
    assert urls[:-1] == ["https://sts.us-west-2.amazonaws.com/", target, target]
    assert urls[-1].partition("?")[0] == endpoint


def test_bucket_name_outside_one_dns_label_is_encoded_as_a_path_segment() -> None:
    held = Bucket("name/with space", "us-west-2", KEYS)
    assert held.url("model") == "https://s3.us-west-2.amazonaws.com/name%2Fwith%20space/model"


def test_put_once_get_and_absence_mean_what_they_say() -> None:
    storage = Storage(
        replies=[HTTPReply(status=s, body=b"") for s in (200, 412, 404, 503, 503, 503)]
    )
    held = bucket(storage)
    held.put("r/packet.json", b"{}", once=True)
    assert storage.asked[0][3]["if-none-match"] == "*" and storage.asked[0][2] == b"{}"
    with pytest.raises(AlreadyThere):
        held.put("r/packet.json", b"{}", once=True)
    assert held.get("r/missing") is None
    with pytest.raises(StorageUnavailable):  # an error is never read as "absent"
        held.get("r/packet.json")


def test_a_writing_form_is_limited_to_its_folder_and_its_time() -> None:
    held = bucket(Storage([HTTPReply(status=403, body=b"<ErrorResponse/>")]))
    form = held.grant("etude/r1/out/", WHEN + timedelta(hours=1), "r1").form
    assert form is not None
    policy = json.loads(base64.b64decode(form.fields["policy"]))
    assert policy["expiration"] == "2013-05-24T01:00:00Z"
    assert ["starts-with", "$key", "etude/r1/out/"] in policy["conditions"]
    assert ["content-length-range", 0, 5 * 1024**3] in policy["conditions"]
    storage = Storage(replies=[HTTPReply(status=204, body=b"")])
    post(form, "etude/r1/out/log", b"line\n", storage)
    sent = storage.asked[0][2] or b""
    assert b'name="key"\r\n\r\netude/r1/out/log\r\n' in sent and sent.count(b"line\n") == 1
    assert sent.index(b'name="file"') > sent.index(b'name="policy"')  # the file goes last


GRANTED = (
    b'<GetFederationTokenResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
    b"<GetFederationTokenResult><Credentials><SessionToken> token </SessionToken>"
    b"<SecretAccessKey>secret</SecretAccessKey><AccessKeyId>ASIA</AccessKeyId>"
    b"</Credentials></GetFederationTokenResult></GetFederationTokenResponse>"
)


@pytest.mark.parametrize(
    ("prefix", "resource"),
    [
        ("etude/r1/out/", "arn:aws:s3:::examplebucket/etude/r1/out/*"),
        (
            "etude/literal%?#*/${name}/",
            "arn:aws:s3:::examplebucket/etude/literal%${?}#${*}/${$}{name}/*",
        ),
    ],
)
def test_an_s3_grant_bounds_sts_access_even_for_a_short_window(prefix: str, resource: str) -> None:
    storage = Storage([HTTPReply(status=200, body=GRANTED)])
    until = WHEN + timedelta(minutes=10)
    grant = bucket(storage).grant(prefix, until, "r1/with spaces")
    assert grant.bucket is not None and grant.form is not None
    assert grant.bucket.keys == Keys(access_key="ASIA", secret_key="secret", session_token="token")
    assert (grant.prefix, grant.bucket.host) == (prefix, "examplebucket.s3.amazonaws.com")
    ((method, url, body, headers),) = storage.asked
    assert (method, url) == ("POST", "https://sts.us-east-1.amazonaws.com/")
    assert "/us-east-1/sts/aws4_request" in headers["authorization"]
    form = {name: values[0] for name, values in parse_qs((body or b"").decode()).items()}
    assert form["Action"] == "GetFederationToken" and form["DurationSeconds"] == "900"
    assert form["Name"] == "etude-r1withspaces"
    statement, cutoff = json.loads(form["Policy"])["Statement"]
    assert statement["Resource"] == resource
    assert "s3:DeleteObject" in statement["Action"] and "s3:GetObject" not in statement["Action"]
    assert cutoff == {
        "Effect": "Deny",
        "Action": "s3:*",
        "Resource": "*",
        "Condition": {
            "DateGreaterThanEquals": {"aws:CurrentTime": until.isoformat().replace("+00:00", "Z")}
        },
    }
    policy = json.loads(base64.b64decode(grant.form.fields["policy"]))
    assert datetime.fromisoformat(policy["expiration"]) == until
    assert ["starts-with", "$key", prefix] in policy["conditions"]


def test_signed_link_expiry_is_relative_to_the_encoded_stamp() -> None:
    storage = Storage([])
    held = Bucket("b", "us-east-1", KEYS, storage, clock=lambda: WHEN + timedelta(seconds=0.9))
    until = WHEN + timedelta(seconds=60, milliseconds=100)
    query = parse_qs(urlsplit(held.get_url("file", until)).query)
    assert query["X-Amz-Date"] == ["20130524T000000Z"]
    assert query["X-Amz-Expires"] == ["60"]


def test_a_past_deadline_yields_one_second_links_and_grants() -> None:
    storage = Storage([HTTPReply(status=200, body=GRANTED)])
    held = bucket(storage)
    until = WHEN - timedelta(seconds=1)
    for sign in (held.get_url, held.put_url):
        query = parse_qs(urlsplit(sign("p/file", until)).query)
        assert query["X-Amz-Expires"] == ["1"]
    grant = held.grant("p/", until, "r")
    assert grant.form is not None and grant.bucket is not None
    policy = json.loads(base64.b64decode(grant.form.fields["policy"]))
    assert policy["expiration"] == "2013-05-24T00:00:01Z"
    ((_, _, body, _),) = storage.asked
    sts = json.loads(parse_qs((body or b"").decode())["Policy"][0])
    cutoff = sts["Statement"][1]["Condition"]["DateGreaterThanEquals"]["aws:CurrentTime"]
    assert cutoff == policy["expiration"]


def test_an_s3_grant_is_a_form_alone_when_sts_refuses_or_the_caller_holds_temporary_keys() -> None:
    refused = bucket(Storage([HTTPReply(status=403, body=b"<ErrorResponse/>")])).grant(
        "p/", WHEN + timedelta(hours=1), "r"
    )
    assert refused.bucket is None and refused.form is not None
    unasked = Storage([])
    borrowed = Bucket(
        "b",
        "us-east-1",
        Keys(access_key="ASIA", secret_key="s", session_token="session"),
        unasked,
        clock=lambda: WHEN,
    )
    alone = borrowed.grant("p/", WHEN + timedelta(hours=1), "r")
    assert alone.bucket is None and alone.form is not None and unasked.asked == []


def r2(storage: Storage, token: str | None = "cloudflare-token") -> Bucket:
    return Bucket(
        "manabot",
        "auto",
        KEYS,
        storage,
        clock=lambda: WHEN,
        account="0123abcd",
        token=token,
        provider="r2",
    )


@pytest.mark.parametrize(("seconds", "ttl"), [(13 * 3600, 13 * 3600), (-1, 1)])
def test_an_r2_grant_is_cloudflare_keys_for_one_folder_and_no_form(seconds: int, ttl: int) -> None:
    issued = {"accessKeyId": "temp", "secretAccessKey": "s", "sessionToken": "t"}
    storage = Storage([HTTPReply(status=200, body=json.dumps({"result": issued}).encode())])
    grant = r2(storage).grant("launch/run1/", WHEN + timedelta(seconds=seconds), "run1")
    assert grant.form is None and grant.bucket is not None
    assert grant.bucket.keys == Keys(access_key="temp", secret_key="s", session_token="t")
    assert (grant.bucket.host, grant.bucket.region) == (
        "manabot.0123abcd.r2.cloudflarestorage.com",
        "auto",
    )
    ((method, url, body, headers),) = storage.asked
    assert (method, url) == (
        "POST",
        "https://api.cloudflare.com/client/v4/accounts/0123abcd/r2/temp-access-credentials",
    )
    assert headers["Authorization"] == "Bearer cloudflare-token"
    assert json.loads(body or b"") == {
        "bucket": "manabot",
        "parentAccessKeyId": KEYS.access_key,
        "permission": "object-read-write",
        "ttlSeconds": ttl,
        "prefixes": ["launch/run1/"],
    }
    # The machine's bucket signs for R2's region at R2's host.
    held = Storage([HTTPReply(status=200, body=b"")])
    received = Grant.model_validate_json(grant.model_dump_json())
    _Folder(received, held).write("x", io.BytesIO(b"x"))
    assert held.asked[0][1] == "https://manabot.0123abcd.r2.cloudflarestorage.com/launch/run1/x"
    assert "/auto/s3/aws4_request" in held.asked[0][3]["authorization"]


def test_an_r2_grant_that_cannot_be_issued_fails_rather_than_degrading() -> None:
    with pytest.raises(StorageUnavailable, match="R2_API_TOKEN"):
        r2(Storage([]), token=None).grant("p/", WHEN + timedelta(hours=1), "r")
    with pytest.raises(Denied):
        r2(Storage([HTTPReply(status=403, body=b"{}")])).grant("p/", WHEN + timedelta(hours=1), "r")
    with pytest.raises(StorageUnavailable, match="unreadable"):
        r2(Storage([HTTPReply(status=200, body=b'{"result": {}}')])).grant(
            "p/", WHEN + timedelta(hours=1), "r"
        )


def test_one_chunk_is_one_put_and_several_are_a_multipart_upload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("etude.s3.PART_BYTES", 5)
    single = Storage([HTTPReply(status=200, body=b"")])
    bucket(single).put_file("a", io.BytesIO(b"small"))
    assert [(method, body) for method, _, body, _ in single.asked] == [("PUT", b"small")]

    started = (
        b"<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>"
    )
    storage = Storage(
        [
            HTTPReply(status=200, body=started),
            HTTPReply(status=200, body=b"", headers={"etag": '"t1"'}),
            HTTPReply(status=200, body=b"", headers={"etag": '"t2"'}),
            HTTPReply(status=200, body=b"<Done/>"),
        ]
    )
    bucket(storage).put_file("big", io.BytesIO(b"firstlast"))
    assert len(storage.asked) == 4  # Start, two acknowledged parts, complete; no listing.
    asked = [(method, url.partition("/big")[2]) for method, url, _, _ in storage.asked]
    assert asked == [
        ("POST", "?uploads="),
        ("PUT", "?partNumber=1&uploadId=u1"),
        ("PUT", "?partNumber=2&uploadId=u1"),
        ("POST", "?uploadId=u1"),
    ]
    # AWS refuses the finishing request's signature if it goes as a web form.
    assert storage.asked[-1][3]["content-type"] == "application/xml"
    finish = (storage.asked[-1][2] or b"").decode()
    assert finish.index('<ETag>"t1"</ETag>') < finish.index('<ETag>"t2"</ETag>')


def test_a_failed_part_abandons_the_upload_and_refused_keys_are_told_apart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("etude.s3.PART_BYTES", 5)
    started = b"<R><UploadId>u1</UploadId></R>"
    storage = Storage(
        [
            HTTPReply(status=200, body=started),
            HTTPReply(status=200, body=b"", headers={"etag": '"t1"'}),
            HTTPReply(status=400, body=b""),
            HTTPReply(status=204, body=b""),
        ]
    )
    with pytest.raises(StorageUnavailable):
        bucket(storage).put_file("big", io.BytesIO(b"firstlast"))
    assert (storage.asked[-1][0], storage.asked[-1][1].partition("/big")[2]) == (
        "DELETE",
        "?uploadId=u1",
    )
    held = bucket(Storage([HTTPReply(status=204, body=b""), HTTPReply(status=403, body=b"")]))
    held.delete("gone")  # deleting what is not there is not an error
    with pytest.raises(Denied):
        held.delete("kept")


def test_multipart_failure_does_not_read_the_remaining_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("etude.s3.PART_BYTES", 5)
    stream = io.BytesIO(b"chunk" * 100)
    storage = Storage(
        [
            HTTPReply(status=200, body=b"<R><UploadId>u1</UploadId></R>"),
            HTTPReply(status=400, body=b""),
            HTTPReply(status=204, body=b""),
        ]
    )
    with pytest.raises(StorageUnavailable):
        bucket(storage).put_file("checkpoint", stream)
    assert stream.tell() == 5  # Only the failed first part was read.
    assert len(storage.asked) == 3  # Start, failed first part, abandon.


def test_missing_part_etag_abandons_upload(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("etude.s3.PART_BYTES", 5)
    storage = Storage(
        [
            HTTPReply(status=200, body=b"<R><UploadId>u1</UploadId></R>"),
            HTTPReply(status=200, body=b""),
            HTTPReply(status=204, body=b""),
        ]
    )
    with pytest.raises(StorageUnavailable, match="missing ETag"):
        bucket(storage).put_file("big", io.BytesIO(b"firstlast"))
    assert storage.asked[-1][0] == "DELETE"


def test_startup_write_capability_is_method_and_object_specific() -> None:
    storage = Storage(replies=[])
    held = bucket(storage)
    until = WHEN + timedelta(minutes=5)
    write_url = held.put_url("sessions/s/out/bootstrap.log", until)
    read_url = held.get_url("sessions/s/out/bootstrap.log", until)
    other_url = held.put_url("sessions/s/out/worker.log", until)
    write_query = parse_qs(write_url.split("?", 1)[1])
    assert write_query["X-Amz-Expires"] == ["300"]
    assert write_query["X-Amz-SignedHeaders"] == ["host"]
    signature = write_query["X-Amz-Signature"]
    assert signature != parse_qs(read_url.split("?", 1)[1])["X-Amz-Signature"]
    assert signature != parse_qs(other_url.split("?", 1)[1])["X-Amz-Signature"]
    assert storage.asked == []


def test_a_storage_opens_its_providers_bucket_with_keys_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_API_TOKEN"):
        monkeypatch.setenv(name, "fixture")
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "fixture")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    r2 = open_bucket("manabot", "r2")
    s3 = open_bucket("runs", "s3", region="us-west-2")
    assert (r2.region, s3.region) == ("auto", "us-west-2")
    assert r2.url("key") == "https://manabot.fixture.r2.cloudflarestorage.com/key"
    assert s3.url("key") == "https://runs.s3.us-west-2.amazonaws.com/key"
    with pytest.raises(EtudeError, match="invalid_r2_bucket_name"):
        open_bucket("trial.data", "r2")
    monkeypatch.delenv("R2_ACCOUNT_ID")
    with pytest.raises(EtudeError, match="R2_ACCOUNT_ID"):
        open_bucket("manabot", "r2")
    with pytest.raises(ValueError, match="region"):
        Place(name="r", bucket="manabot", prefix="launch", provider="r2", region="us-west-2")


def test_a_run_grant_cannot_write_to_another_experiments_same_named_run() -> None:
    transport = Storage([HTTPReply(status=200, body=GRANTED)])
    journal = BucketStorage(
        Place(
            name="fixture",
            bucket="examplebucket",
            prefix="runs",
            provider="s3",
            region="us-east-1",
        ),
        bucket(transport),
    )
    grant = journal._run_grant("one/baseline-seed-7", WHEN + timedelta(hours=1))
    assert grant.prefix == "runs/one/baseline-seed-7/"
    form = parse_qs((transport.asked[0][2] or b"").decode())
    (statement,) = [
        rule for rule in json.loads(form["Policy"][0])["Statement"] if rule["Effect"] == "Allow"
    ]
    assert statement["Resource"] == "arn:aws:s3:::examplebucket/runs/one/baseline-seed-7/*"


@pytest.mark.parametrize("scheme", ["s3", "r2"])
def test_input_links_keep_literal_keys_in_unsigned_source_locators(scheme: BucketProvider) -> None:
    transport = Storage([])
    region = "us-east-1" if scheme == "s3" else None
    journal = BucketStorage(
        Place(
            name="fixture",
            bucket="examplebucket",
            prefix="etude",
            provider=scheme,
            region=region,
        ),
        Bucket(
            "examplebucket",
            region or "auto",
            KEYS,
            transport,
            clock=lambda: WHEN,
            account="fixture",
            provider=scheme,
        ),
    )
    key = "out/model%20weights?#.bin"
    given = Input(
        name="start",
        run="logical/r",
        key=key,
        sha256="a" * 64,
        size_bytes=7,
        uri=f"{scheme}://examplebucket/etude/physical/r/{key}",
    )
    fetched = journal._fetch(
        [
            Work(
                attempt="a1",
                command="true",
                limit_seconds=1,
                limit_kind="out_of_time",
                seed=None,
                until=None,
                config=None,
                repo=None,
                commit=None,
                run="child",
                inputs=(given,),
            )
        ],
        WHEN + timedelta(hours=1),
    )
    (download,) = fetched.inputs
    assert urlsplit(download.url).path == "/etude/physical/r/out/model%2520weights%3F%23.bin"
    assert (download.sha256, download.size_bytes) == ("a" * 64, 7)
    assert len(transport.asked) == 0


def test_storage_errors_name_what_the_bucket_said() -> None:
    def refusal(code: str, status: int) -> HTTPReply:
        return HTTPReply(status=status, body=f"<Error><Code>{code}</Code></Error>".encode())

    rejected = S3Storage(bucket(Storage([refusal("InvalidToken", 400)])), "runs")
    with pytest.raises(EtudeError, match="storage_credentials_refused: InvalidToken"):
        rejected.keys("")
    absent = S3Storage(bucket(Storage([refusal("NoSuchBucket", 404)])), "runs")
    with pytest.raises(StorageUnavailable, match="status 404 NoSuchBucket"):
        absent.keys("")
