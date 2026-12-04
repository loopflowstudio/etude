"""Credential sources, refresh, and bounded requests with local fixtures."""

import json
import os
import shlex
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
def _isolated_aws(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in tuple(os.environ):
        if name.startswith(("AWS_", "R2_")):
            monkeypatch.delenv(name)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


def test_environment_keys_win_and_partial_keys_fail_before_io(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "credentials").write_text(
        "[default]\naws_access_key_id = file\naws_secret_access_key = file-secret\n"
    )
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "environment")
    with pytest.raises(EtudeError, match="PartialCredentialsError") as incomplete:
        S3Storage("trial.data", region="us-west-2")
    assert incomplete.value.code == "storage_credentials_refused"
    assert incomplete.value.fix
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "environment-secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "environment-token")
    keys = Credentials().keys()
    assert (keys.access_key, keys.session_token) == ("environment", "environment-token")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "fixture-private\ntoken")
    with pytest.raises(EtudeError, match="invalid access key ID or session token") as error:
        Credentials()
    assert "fixture-private" not in str(error.value)


def test_absent_credentials_are_reported_on_first_bucket_read() -> None:
    storage = S3Storage("etude-keys")
    with pytest.raises(EtudeError, match="NoCredentialsError") as missing:
        storage.versions("experiment/")
    assert missing.value.code == "storage_credentials_refused"
    assert missing.value.fix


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
    assert Credentials().keys().session_token == "shared-token"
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


@pytest.mark.parametrize(
    ("profile_settings", "environment_source"),
    [
        ("sso_session = work\n", False),
        (f"role_arn = {_ROLE}\nsource_profile = base\n", False),
        (f"role_arn = {_ROLE}\nweb_identity_token_file = fixture-token\n", False),
        ("login_session = fixture\n", False),
        ("region = us-west-2\n", True),
    ],
)
def test_complex_credential_sources_use_the_aws_cli(
    profile_settings: str,
    environment_source: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("AWS_PROFILE", "fixture profile")
    if environment_source:
        monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(tmp_path / "fixture-token"))
        monkeypatch.setenv("AWS_ROLE_ARN", _ROLE)
    (tmp_path / "config").write_text('[profile "fixture profile"]\n' + profile_settings)
    program = tmp_path / "aws"
    expected = "configure export-credentials --format process"
    if not environment_source:
        expected += " --profile fixture profile"
    reply = {
        "Version": 1,
        "AccessKeyId": "cli-keys",
        "SecretAccessKey": "fixture-secret",
        "SessionToken": "cli-token",
        "Expiration": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
    }
    program.write_text(
        f'#!/bin/sh\n[ "$*" = {shlex.quote(expected)} ] && printf "%s" {shlex.quote(json.dumps(reply))}\n'
    )
    program.chmod(0o700)
    assert Credentials().keys().session_token == "cli-token"


def test_missing_aws_cli_names_the_profile_and_gives_a_fix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("AWS_PROFILE", "work")
    (tmp_path / "config").write_text("[profile work]\nsso_session = work\n")
    with pytest.raises(EtudeError, match="AWS profile 'work' via AWS CLI v2 failed") as error:
        Credentials().keys()
    assert "aws sso login" in (error.value.fix or "")


def test_native_keys_do_not_run_a_credential_subprocess(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = tmp_path / "ran"
    program = tmp_path / "aws"
    program.write_text(f"#!/bin/sh\nprintf ran > {shlex.quote(str(marker))}\n")
    program.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    (tmp_path / "config").write_text("[default]\nsso_session = work\ncredential_process = aws\n")
    (tmp_path / "credentials").write_text(
        "[default]\naws_access_key_id = shared\naws_secret_access_key = fixture-secret\n"
    )
    assert Credentials().keys().access_key == "shared"
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "environment")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fixture-secret")
    assert Credentials().keys().access_key == "environment"
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    (tmp_path / "credentials").unlink()
    monkeypatch.setenv("R2_ACCOUNT_ID", "fixture")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "r2")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "fixture-secret")
    bucket = open_bucket("trial", "r2")
    url = bucket.get_url("key", datetime.now(UTC) + timedelta(minutes=1))
    assert parse_qs(urlsplit(url).query)["X-Amz-Credential"][0].startswith("r2/")
    assert not marker.exists()


@pytest.mark.parametrize("missing", ["R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"])
def test_r2_open_reports_the_first_missing_variable(
    missing: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
        if name == missing:
            break
        monkeypatch.setenv(name, "fixture")
    with pytest.raises(EtudeError, match=f"r2_requires_{missing.lower()}"):
        open_bucket("trial", "r2")


def test_r2_open_rejects_a_malformed_access_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("R2_ACCOUNT_ID", "fixture")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "fixture-private\nkey")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "fixture-secret")
    with pytest.raises(EtudeError, match="invalid access key ID or session token") as error:
        open_bucket("trial", "r2")
    assert "fixture-private" not in str(error.value)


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
    api = EC2API(Credentials(), "us-east-1", ec2)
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
        Credentials().keys()
    assert "fixture-private" not in str(error.value)
    assert error.value.__suppress_context__


def test_region_only_profile_uses_direct_imdsv2_with_one_shared_allowance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config").write_text("[default]\nregion = us-west-2\n")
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

    monkeypatch.setattr(aws, "send_http", metadata)
    with pytest.raises(EtudeError, match="NoCredentialsError"):
        Credentials().keys()
    assert calls == []
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "false")
    monkeypatch.setenv("AWS_METADATA_SERVICE_TIMEOUT", "20")
    with limit_time(10):
        assert Credentials().keys().session_token == "instance-session"
    assert calls == [
        ("PUT", "/latest/api/token"),
        ("GET", "/latest/meta-data/iam/security-credentials/"),
        ("GET", "/latest/meta-data/iam/security-credentials/role"),
    ]
