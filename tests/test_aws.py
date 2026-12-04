"""Credential sources, refresh, and bounded requests with local fixtures."""

import hashlib
import json
import os
import shlex
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, tzinfo
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

import etude.aws as aws
from etude.aws import Credentials
from etude.deadline import limit_time, remaining
from etude.errors import EtudeError
from etude.launch.provisioner.providers.ec2.api import EC2API
from etude.s3 import open_bucket
from etude.storage import S3Storage
from etude.transport import HTTPReply

_ROLE = "arn:aws:iam::123456789012:role/etude-test"
_NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _isolated_aws(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name in tuple(os.environ):
        if name.startswith(("AWS_", "R2_")):
            monkeypatch.delenv(name)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setattr(Path, "home", staticmethod(lambda: tmp_path))

    def unexpected(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        raise AssertionError(f"unexpected credential request to {urlsplit(url).hostname}")

    monkeypatch.setattr(aws, "send", unexpected)
    yield


def test_environment_keys_win_and_partial_keys_fail_before_io(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "credentials").write_text(
        "[default]\naws_access_key_id = file\naws_secret_access_key = file-secret\n"
    )
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "environment")
    with pytest.raises(EtudeError, match="PartialCredentialsError"):
        S3Storage("trial.data", region="us-west-2")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "environment-secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "environment-token")
    keys = Credentials("s3").keys()
    assert (keys.access_key, keys.session_token) == ("environment", "environment-token")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "fixture-private\ntoken")
    with pytest.raises(EtudeError, match="invalid access key ID or session token") as error:
        Credentials("s3")
    assert "fixture-private" not in str(error.value)


def test_profile_names_files_and_region_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config").write_text(
        '[profile "test profile"]\nregion = eu-west-1\n'
        "aws_access_key_id = config\naws_secret_access_key = config-secret\n"
        "[default]\nregion = us-west-1\n"
    )
    (tmp_path / "credentials").write_text(
        "[test profile]\naws_access_key_id = shared\naws_secret_access_key = shared%secret\n"
        "aws_session_token = shared-token\n"
    )
    monkeypatch.setenv("AWS_DEFAULT_PROFILE", "test profile")
    assert Credentials("s3").keys().session_token == "shared-token"
    assert open_bucket("trial.data", "s3").region == "eu-west-1"
    monkeypatch.setenv("AWS_PROFILE", "default")
    assert open_bucket("trial.data", "s3").region == "us-west-1"
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    assert open_bucket("trial.data", "s3").region == "us-west-2"
    monkeypatch.setenv("AWS_REGION", "invalid.example")
    with pytest.raises(EtudeError, match="invalid_aws_region"):
        open_bucket("trial.data", "s3")
    assert open_bucket("trial.data", "s3", region="eu-central-1").region == "eu-central-1"


@pytest.mark.parametrize("variable", ["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"])
def test_s3_custom_endpoints_are_refused(variable: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(variable, "http://custom.invalid")
    with pytest.raises(EtudeError, match=variable):
        S3Storage("trial.data")


def _sts_keys(action: str) -> HTTPReply:
    until = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    return HTTPReply(
        200,
        f'<{action}Response xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
        f"<{action}Result><Credentials><AccessKeyId>assumed</AccessKeyId>"
        f"<SecretAccessKey>fixture-secret</SecretAccessKey><SessionToken>assumed-token</SessionToken>"
        f"<Expiration>{until}</Expiration></Credentials></{action}Result></{action}Response>".encode(),
    )


def test_assume_role_signs_with_its_source_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config").write_text(
        f"[default]\nrole_arn = {_ROLE}\nsource_profile = base\nregion = eu-west-1\n"
        "external_id = etude-test\n"
    )
    (tmp_path / "credentials").write_text(
        "[base]\naws_access_key_id = base\naws_secret_access_key = base-secret\n"
    )
    calls = 0

    def sts(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        nonlocal calls
        calls += 1
        assert (method, url) == ("POST", "https://sts.eu-west-1.amazonaws.com/")
        assert "Credential=base/" in headers["authorization"]
        assert parse_qs((body or b"").decode()) == {
            "Action": ["AssumeRole"],
            "Version": ["2011-06-15"],
            "RoleArn": [_ROLE],
            "RoleSessionName": ["etude"],
            "ExternalId": ["etude-test"],
        }
        return _sts_keys("AssumeRole")

    monkeypatch.setattr(aws, "send", sts)
    credentials = Credentials("s3")
    assert credentials.keys().access_key == "assumed"
    assert credentials.keys().session_token == "assumed-token"
    assert calls == 1


@pytest.mark.parametrize("from_profile", [True, False])
def test_web_identity_exchanges_a_token_file_without_a_signing_key(
    from_profile: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = tmp_path / "oidc"
    token.write_text("fixture-oidc-token\n")
    if from_profile:
        (tmp_path / "config").write_text(
            f"[default]\nrole_arn = {_ROLE}\nweb_identity_token_file = {token}\n"
            "role_session_name = test-session\n"
        )
    else:
        monkeypatch.setenv("AWS_ROLE_ARN", _ROLE)
        monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(token))
        monkeypatch.setenv("AWS_ROLE_SESSION_NAME", "test-session")
    calls = 0

    def sts(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        nonlocal calls
        calls += 1
        assert (method, url) == ("POST", "https://sts.us-east-1.amazonaws.com/")
        assert "authorization" not in headers
        assert parse_qs((body or b"").decode()) == {
            "Action": ["AssumeRoleWithWebIdentity"],
            "Version": ["2011-06-15"],
            "RoleArn": [_ROLE],
            "RoleSessionName": ["test-session"],
            "WebIdentityToken": ["fixture-oidc-token"],
        }
        return _sts_keys("AssumeRoleWithWebIdentity")

    monkeypatch.setattr(aws, "send", sts)
    assert Credentials("s3").keys().session_token == "assumed-token"
    assert calls == 1


def test_source_profile_cycles_and_unsupported_sources_are_reported(tmp_path: Path) -> None:
    config = tmp_path / "config"
    config.write_text(
        f"[default]\nrole_arn = {_ROLE}\nsource_profile = next\n"
        f"[profile next]\nrole_arn = {_ROLE}\nsource_profile = default\n"
    )
    with pytest.raises(EtudeError, match="source_profile cycle"):
        Credentials("s3").keys()
    config.write_text(f"[default]\nrole_arn = {_ROLE}\ncredential_source = Ec2InstanceMetadata\n")
    with pytest.raises(EtudeError, match="credential_source") as error:
        Credentials("s3").keys()
    assert "export-credentials" in (error.value.fix or "")


@pytest.mark.parametrize("named_session", [True, False])
def test_sso_login_cache_supplies_keys_and_names_expired_sessions(
    named_session: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    start = "https://example.awsapps.com/start"
    profile = "[default]\nsso_account_id = 123456789012\nsso_role_name = Run Operator\n"
    if named_session:
        profile += "sso_session = work\n[sso-session work]\n"
    (tmp_path / "config").write_text(profile + f"sso_region = us-east-2\nsso_start_url = {start}\n")
    key = hashlib.sha1(
        ("work" if named_session else start).encode(), usedforsecurity=False
    ).hexdigest()
    cache = tmp_path / ".aws" / "sso" / "cache" / f"{key}.json"
    cache.parent.mkdir(parents=True)
    expires = datetime.now(UTC) + timedelta(hours=1)
    cache.write_text(
        json.dumps({"accessToken": "fixture-sso-token", "expiresAt": expires.isoformat()})
    )
    calls = 0

    def portal(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        nonlocal calls
        calls += 1
        address = urlsplit(url)
        assert (method, address.hostname, address.path) == (
            "GET",
            "portal.sso.us-east-2.amazonaws.com",
            "/federation/credentials",
        )
        assert parse_qs(address.query) == {
            "account_id": ["123456789012"],
            "role_name": ["Run Operator"],
        }
        assert headers["x-amz-sso_bearer_token"] == "fixture-sso-token"
        return HTTPReply(
            200,
            json.dumps(
                {
                    "roleCredentials": {
                        "accessKeyId": "sso",
                        "secretAccessKey": "fixture-secret",
                        "sessionToken": "sso-token",
                        "expiration": int(expires.timestamp() * 1000),
                    }
                }
            ).encode(),
        )

    monkeypatch.setattr(aws, "send", portal)
    assert Credentials("s3").keys().session_token == "sso-token"
    cache.write_text(
        json.dumps({"accessToken": "fixture-sso-token", "expiresAt": _NOW.isoformat()})
    )
    with pytest.raises(EtudeError, match="SSO session expired") as error:
        Credentials("s3").keys()
    assert "aws sso login" in (error.value.fix or "")
    assert calls == 1


def test_credential_process_refresh_reaches_an_existing_ec2_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = _NOW

    class Clock:
        @staticmethod
        def now(zone: tzinfo) -> datetime:
            return now.astimezone(zone)

    monkeypatch.setattr(aws, "datetime", Clock)
    program = tmp_path / "credential program"
    program.write_text('#!/bin/sh\n[ "$1" = "two words" ] && cat "$2"\n')
    program.chmod(0o700)
    result = tmp_path / "process output"
    (tmp_path / "config").write_text(
        "[default]\ncredential_process = "
        + shlex.join([str(program), "two words", str(result)])
        + "\n"
    )

    def publish(token: str) -> None:
        result.write_text(
            json.dumps(
                {
                    "Version": 1,
                    "AccessKeyId": "process",
                    "SecretAccessKey": "fixture-secret",
                    "SessionToken": token,
                    "Expiration": (now + timedelta(hours=1)).isoformat(),
                }
            )
        )

    sent_tokens: list[str] = []

    def ec2(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        sent_tokens.append(headers["x-amz-security-token"])
        return HTTPReply(
            200, b"<DescribeInstancesResponse><reservationSet/></DescribeInstancesResponse>"
        )

    publish("first")
    api = EC2API(Credentials("s3"), "us-east-1", ec2)
    assert api.instances("run") == []
    now += timedelta(minutes=50)
    publish("second")
    assert api.instances("run") == []
    now += timedelta(minutes=6)
    assert api.instances("run") == []
    assert sent_tokens == ["first", "first", "second"]


def test_invalid_credential_process_output_never_appears_in_errors(tmp_path: Path) -> None:
    program = tmp_path / "bad-process"
    program.write_text(
        "#!/bin/sh\nprintf 'fixture-private-stderr' >&2\nprintf 'fixture-private-output'\n"
    )
    program.chmod(0o700)
    (tmp_path / "config").write_text(
        f"[default]\ncredential_process = {shlex.quote(str(program))}\n"
    )
    with pytest.raises(EtudeError, match="credential_process failed") as error:
        Credentials("s3").keys()
    assert "fixture-private" not in str(error.value)
    assert error.value.__suppress_context__


def test_instance_role_uses_only_direct_imdsv2_with_one_shared_allowance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str]] = []

    def metadata(
        method: str, url: str, body: bytes | None, headers: dict[str, str], *, proxy: bool = True
    ) -> HTTPReply:
        left = remaining()
        assert left is not None and 0 < left <= 10
        assert not proxy
        address = urlsplit(url)
        assert (address.scheme, address.hostname) == ("http", "169.254.169.254")
        calls.append((method, address.path))
        if method == "PUT":
            assert headers["X-aws-ec2-metadata-token-ttl-seconds"] == "60"
            return HTTPReply(200, b"fixture-metadata-token")
        assert headers["X-aws-ec2-metadata-token"] == "fixture-metadata-token"
        if address.path.endswith("/"):
            return HTTPReply(200, b"role\n")
        return HTTPReply(
            200,
            json.dumps(
                {
                    "Code": "Success",
                    "AccessKeyId": "instance",
                    "SecretAccessKey": "fixture-secret",
                    "Token": "instance-session",
                    "Expiration": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                }
            ).encode(),
        )

    monkeypatch.setattr(aws, "send", metadata)
    with pytest.raises(EtudeError, match="NoCredentialsError"):
        Credentials("s3").keys()
    assert calls == []
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "false")
    monkeypatch.setenv("AWS_METADATA_SERVICE_TIMEOUT", "20")
    with limit_time(10):
        assert Credentials("s3").keys().session_token == "instance-session"
    assert calls == [
        ("PUT", "/latest/api/token"),
        ("GET", "/latest/meta-data/iam/security-credentials/"),
        ("GET", "/latest/meta-data/iam/security-credentials/role"),
    ]
