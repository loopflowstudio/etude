"""Prepare the package, environment and entrypoint for starting a rental.

Startup publishes the client archive once. Each rental gets a Boot with a
fresh package link and the entrypoint for its selected guardian.
"""

from __future__ import annotations

import base64
import hashlib

from pydantic import Field

from etude.launch.provisioner.machines import MachineRequest
from etude.launch.provisioner.providers.package import (
    GuardianModule,
    guardian_archive,
    program_archive,
)
from etude.launch.records import Image
from etude.launch.storage.s3 import Bucket
from etude.spec import Record
from etude.storage_timeout import storage_environment


class Boot(Record):
    """Python entrypoint and the environment it consumes on the rented machine."""

    env: dict[str, str] = Field(repr=False)
    code: str


class Startup:
    def __init__(
        self, bucket: Bucket, prefix: str, *, guardian: GuardianModule = "watchdog"
    ) -> None:
        self._bucket, self._prefix = bucket, prefix
        self._guardian = guardian
        self._digest: str | None = None

    def prepare(self, request: MachineRequest, image: Image | None = None) -> Boot:
        """Prepare this rental's environment and guardian entrypoint."""
        assert request.deadline is not None and request.bootstrap is not None
        timeouts = storage_environment()
        if self._digest is None:
            code = program_archive()
            digest = hashlib.sha256(code).hexdigest()
            key = f"{self._prefix}/programs/{digest}.zip"
            if self._bucket.get(key) is None:
                self._bucket.put(key, code, once=True)
            self._digest = digest
        env = {
            **timeouts,
            "ETUDE_LOG_SECONDS": "" if request.log_seconds is None else str(request.log_seconds),
            "ETUDE_SESSION": request.session,
            "ETUDE_STARTUP_DEADLINE": request.startup_deadline.isoformat()
            if request.startup_deadline
            else "",
            "ETUDE_DEADLINE": request.deadline.isoformat(),
            "ETUDE_MAX_USD": str(request.cap_usd),
            "ETUDE_BOOTSTRAP_URL": request.bootstrap.url,
            "ETUDE_BOOTSTRAP_LOG_URL": request.bootstrap.log_url,
            "ETUDE_WORKER_LOG_URL": request.bootstrap.worker_log_url,
            "ETUDE_PACKAGE_URL": self._bucket.get_url(
                f"{self._prefix}/programs/{self._digest}.zip", request.deadline
            ),
            "ETUDE_PACKAGE_SHA256": self._digest,
            "ETUDE_GUARDIAN": base64.b64encode(guardian_archive(self._guardian)).decode(),
        }
        if image is not None:
            env["ETUDE_IMAGE"] = image.model_dump_json()
        return Boot(env=env, code=_boot_source(self._guardian))


def _boot_source(guardian: GuardianModule) -> str:
    return f"""import base64,io,os,pathlib,sys,zipfile
root=pathlib.Path('/opt/etude/src')
root.mkdir(parents=True,exist_ok=True)
with zipfile.ZipFile(io.BytesIO(base64.b64decode(os.environ.pop('ETUDE_GUARDIAN')))) as z:
    z.extractall(root)
sys.path.insert(0,str(root))
from etude.launch.provisioner.providers.{guardian} import main
raise SystemExit(main(['rental','boot']))
"""
