"""An experiment's display declaration, captured by an issuer and read by the server."""

from pydantic import AwareDatetime, Field

from etude.eval.records import Tournament
from etude.identity import SAFE_NAME
from etude.push import MAX_FILE_BYTES, ExperimentCapture
from etude.report import Report
from etude.spec import Record


class ExperimentDeclaration(Record):
    """The issuer's report and wanted tournaments at the time of capture."""

    experiment: str = Field(pattern=SAFE_NAME.pattern)
    declared_at: AwareDatetime
    report: Report | None = None
    origin: str | None = Field(default=None, max_length=512)
    tournaments: tuple[Tournament, ...] = ()

    def capture(self) -> ExperimentCapture:
        body = self.model_dump_json()
        if len(body.encode()) > MAX_FILE_BYTES:
            raise ValueError("experiment declaration exceeds the server's file limit")
        return ExperimentCapture(
            experiment=self.experiment, declared_at=self.declared_at, body=body
        )
