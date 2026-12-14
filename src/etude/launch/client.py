"""The launcher's calls as plain functions: launch, status, wait and the rest.

    from decimal import Decimal

    from etude.launch.client import launch, wait
    from etude.spec import Job

    job = Job(command="python train.py", experiment="demo", max_hours=6, max_usd=Decimal(5))
    runs = launch(job.runs(1, 2, 3))
    print(wait(*runs))

Each function is a signed request to the Etude Server at ETUDE_SERVER_URL,
authenticated by ETUDE_SERVER_KEY. It can name a pool (`pool=`), an on-demand
(`rent=`), or both; the server's provisioner places and rents.
"""

from __future__ import annotations

import sys
import time
from base64 import b64encode
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Literal
from urllib.parse import quote as quote_path
from urllib.parse import urlencode

from pydantic import ValidationError

from etude.cache import Content
from etude.deadline import limit_time, remaining
from etude.errors import EtudeError, LauncherError
from etude.launch.pacing import Pacer, pace_state
from etude.launch.records import (
    Availability,
    ExperimentLimit,
    Image,
    LogSnapshot,
    OnDemand,
    Pool,
    Provider,
    Quote,
    RunFiles,
    RunObservation,
    RunStandings,
    Standing,
    Status,
    Storage,
    Target,
    refusal,
)
from etude.launch.schemas import (
    AgentSpendReceipt,
    ControlQuote,
    ControlStatus,
    FindingEvidence,
    FindingList,
    FindingResult,
    FindingStanding,
    FindingView,
    InquiryList,
    InquiryStatus,
    InquiryView,
    LaunchAdmission,
    LaunchOrder,
    Limits,
    MachineStatuses,
    ObservationRequest,
    PaperIdentityKind,
    PaperList,
    PaperView,
    QueueBoard,
    QueueEntry,
    QueueStatus,
    QuoteRequest,
    RentalOrder,
    RentalRequest,
    ReportCatalog,
    SourceUploadPlan,
    SourceUploadRequest,
    TerminationRequest,
)
from etude.launch.source import freeze, source_archive
from etude.launch.storage.bucket import BucketStorage
from etude.launch.usage import Usage
from etude.push import (
    MAX_LAUNCH_REQUEST_BYTES,
    ControlMethod,
    ExperimentCapture,
    ServerSigner,
    check_payload_size,
    control_request,
)
from etude.s3 import AlreadyThere, open_bucket, put
from etude.spec import Job, Record, RunRequest, expand_runs

__all__ = (
    "launch",
    "quote",
    "status",
    "wait",
    "cancel",
    "logs",
    "fetch",
    "usage",
    "standing",
    "limit",
    "limits",
    "reports",
)


@dataclass(frozen=True)
class ServerClient:
    """Signed calls to Etude Server. Each read is one request answered from one snapshot."""

    signer: ServerSigner

    @classmethod
    def configured(cls) -> ServerClient | None:
        signer = ServerSigner.configured()
        return None if signer is None else cls(signer)

    def _request[Reply: Record](
        self, reply: type[Reply], method: ControlMethod, path: str, *, body: Record | None = None
    ) -> Reply:
        return reply.model_validate(
            control_request(self.signer, method, path, body=body), extra="ignore"
        )

    def _read[Reply: Record](
        self, reply: type[Reply], route: str, **query: str | Sequence[str] | None
    ) -> Reply:
        fields = urlencode(
            {name: value for name, value in query.items() if value is not None}, doseq=True
        )
        path = f"/api/{route}" + (f"?{fields}" if fields else "")
        return self._request(reply, "GET", path)

    def runs(
        self,
        experiment: str | None = None,
        *,
        job: str | None = None,
        runs: Sequence[str] = (),
        done: bool = True,
    ) -> RunStandings:
        """Named runs, or the selected ones; finished ones only when named or with `done`."""
        # Named runs answer finished or not; the server takes names or a selection.
        if runs:
            return self._read(RunStandings, "runs", run=runs)
        return self._read(
            RunStandings, "runs", experiment=experiment, job=job, done="1" if done else None
        )

    def reports(
        self,
        *,
        experiment: str | None = None,
        query: str | None = None,
        inquiry: str | None = None,
        tier: str | None = None,
        authorship: str | None = None,
        published: bool = False,
        verdict: str | None = None,
        tag: str | None = None,
        summarizes: str | None = None,
        revisit: str | None = None,
        has_revisit: bool = False,
        written: bool = False,
    ) -> ReportCatalog:
        """Query structured experiment reports, tiers, inquiries, and revisit triggers."""
        return self._read(
            ReportCatalog,
            "reports",
            experiment=experiment,
            query=query,
            inquiry=inquiry,
            tier=tier,
            authorship=authorship,
            published="1" if published else None,
            verdict=verdict,
            tag=tag,
            summarizes=summarizes,
            revisit=revisit,
            has_revisit="1" if has_revisit else None,
            written="1" if written else None,
        )

    def standing(
        self,
        experiment: str | None = None,
        *,
        job: str | None = None,
        runs: Sequence[str] = (),
        done: bool = True,
    ) -> tuple[Standing, ...]:
        return self.runs(experiment, job=job, runs=runs, done=done).runs

    def status(self, run: str) -> Status:
        (standing,) = self.runs(runs=(run,)).runs
        return standing.status

    def overview(self) -> ControlStatus:
        """Configuration, held machines, unfinished runs and spending in one snapshot."""
        return self._read(ControlStatus, "status")

    def machines(self, *, ended: bool = False) -> MachineStatuses:
        return self._read(MachineStatuses, "machines", all="1" if ended else None)

    def observe_runs(
        self, experiment: str, positions: dict[str, dict[str, int]] | None = None
    ) -> RunObservation:
        request = ObservationRequest(experiment=experiment, positions=positions)
        return self._request(RunObservation, "POST", "/api/observation", body=request)

    def logs(
        self,
        *,
        run: str | None = None,
        machine: str | None = None,
        experiment: str | None = None,
        job: str | None = None,
    ) -> LogSnapshot:
        return self._read(
            LogSnapshot, "logs", run=run, machine=machine, experiment=experiment, job=job
        )

    def usage(self, *, run: str | None = None, machine: str | None = None) -> Usage:
        return self._read(Usage, "usage", run=run, machine=machine)

    def fetch(self, run: str, name: str, destination: Path) -> Path:
        """Ask where the run's files are, then copy one with this computer's bucket keys.

        Output bytes go straight from storage to this computer.
        """
        files = self._read(RunFiles, "outputs", run=run)
        if files.storage is None:
            raise LauncherError(
                f"run {run} ran on {files.machine} without bucket storage; "
                "its files stay on that machine",
                fix="give the pool a storage with etude pool add NAME --storage STORAGE",
            )
        storage = files.storage
        bucket = open_bucket(storage.bucket, storage.provider, region=storage.region)
        journal = BucketStorage(storage, bucket)
        return journal.fetch(files.session, files.run, files.attempt, name, destination)

    def quote(
        self, runs: Sequence[RunRequest], pool: str | None = None, *, rent: str | None = None
    ) -> ControlQuote:
        """Price the runs from the provisioner's cached offer; nothing is frozen or rented."""
        order = QuoteRequest(experiment=_experiment(runs), pool=pool, rent=rent, runs=tuple(runs))
        return self._request(ControlQuote, "POST", "/api/quote", body=order)

    def launch(
        self,
        runs: RunRequest | Job | Sequence[RunRequest | Job],
        pool: str | None = None,
        *,
        rent: str | None = None,
        declaration: ExperimentCapture | None = None,
        require_ceiling: bool = False,
    ) -> tuple[str, ...]:
        """Freeze the runs' source, stage it directly in their buckets, and queue the runs.

        For storage-less targets or servers without the upload-plan route, stage inline.
        """
        frozen = tuple(freeze(run) for run in expand_runs(runs))
        experiment = _experiment(frozen)
        sources = {(run.job.repo, run.job.revision) for run in frozen if run.job.repo is not None}
        if len(sources) > 1:
            raise LauncherError("one launch runs one repository revision")
        archive = None
        staged = None
        if sources:
            ((repo, revision),) = sources
            assert revision is not None  # freeze resolves it
            body = source_archive(repo, revision)
            staged = self._upload_source(body, pool=pool, rent=rent)
            if staged is None:
                archive = b64encode(body).decode()
        order = LaunchOrder(
            experiment=experiment,
            pool=pool,
            rent=rent,
            runs=frozen,
            source_archive=archive,
            source_archive_sha256=staged.sha256 if staged is not None else None,
            source_archive_size_bytes=staged.size_bytes if staged is not None else None,
            declaration=declaration,
            require_ceiling=require_ceiling,
        )
        reply = self._request(LaunchAdmission, "POST", "/api/launch", body=order)
        return tuple(run.address for run in reply.runs)

    def _upload_source(self, body: bytes, *, pool: str | None, rent: str | None) -> Content | None:
        """Return the staged identity, or None when the launch must carry the bytes."""
        check_payload_size("source archive", len(body), MAX_LAUNCH_REQUEST_BYTES)
        content = Content.of(body)
        request = SourceUploadRequest(
            sha256=content.sha256, size_bytes=content.size_bytes, pool=pool, rent=rent
        )
        try:
            plan = self._request(SourceUploadPlan, "POST", "/api/source-uploads", body=request)
        except EtudeError as error:
            # Before v0.8 the route did not exist. Typed server refusals are not fallbacks.
            if error.status == 405 or (
                error.status == 404 and error.code == "server_request_refused"
            ):
                return None
            raise
        except ValidationError:
            # A malformed reply may contain a usable signed link.
            raise LauncherError("Etude Server returned an invalid source upload plan") from None
        if (plan.sha256, plan.size_bytes) != (content.sha256, content.size_bytes):
            raise LauncherError("Etude Server planned uploads for another source archive")
        for upload in plan.uploads:
            if upload.upload_url is not None:
                try:
                    put(upload.upload_url, body, headers=upload.headers)
                except AlreadyThere:
                    pass  # A concurrent launch staged this immutable object.
        return content if plan.uploads else None

    def cancel(self, run: str) -> Status:
        path = f"/api/runs/{quote_path(run, safe='')}/cancel"
        (standing,) = self._request(RunStandings, "POST", path).runs
        return standing.status

    def wait(
        self, *runs: str, every: float | None = None, timeout: float | None = None
    ) -> list[Status]:
        """Poll until the selected runs and their requested machine shutdowns settle.

        An unreachable server is reported once on stderr and polled again: the work
        it tracks goes on without it.
        """
        pacer = Pacer(every)
        active: list[Status] = []
        ending: tuple[str, ...] = ()
        unreachable: str | None = None
        # A zero-time check reads once and never waits between snapshots.
        with limit_time(None if timeout == 0 else timeout):
            while True:
                try:
                    found = self._read(RunStandings, "runs", run=runs or None, finishing="1")
                except TimeoutError:
                    raise
                except OSError as error:
                    if timeout == 0:
                        raise
                    if unreachable != str(error):
                        unreachable = str(error)
                        print(f"etude: {unreachable}; still waiting", file=sys.stderr, flush=True)
                    time.sleep(remaining(pacer.delay(pace_state(active, ending))) or 0.0)
                    continue
                unreachable = None
                statuses = [standing.status for standing in found.runs]
                active = [status for status in statuses if not status.done]
                ending = found.finishing_machines
                if not active and not ending:
                    return statuses
                if timeout == 0:
                    if ending:
                        raise TimeoutError("machines still finishing: " + ", ".join(ending))
                    raise TimeoutError("runs still running: " + ", ".join(s.run for s in active))
                delay = pacer.delay(pace_state(active, ending))
                time.sleep(remaining(delay) or 0.0)

    def limits(self, experiment: str | None = None) -> Limits:
        return self._read(Limits, "limits", experiment=experiment)

    def set_default(self, target: Target) -> None:
        control_request(self.signer, "PUT", "/api/default", body=target)

    def unset_limit(self, experiment: str) -> None:
        control_request(self.signer, "DELETE", f"/api/limits/{quote_path(experiment, safe='')}")

    def turn_machine(self, name: str, *, off: bool) -> None:
        path = f"/api/machines/{quote_path(name, safe='')}/{'off' if off else 'on'}"
        control_request(self.signer, "POST", path)

    def rent(self, ondemand: str, hours: float, max_usd: Decimal | None = None) -> RentalRequest:
        """Ask the provisioner to hold a machine from the on-demand; returns before it does."""
        path = f"/api/ondemands/{quote_path(ondemand, safe='')}/rent"
        order = RentalOrder(hours=hours, max_usd=max_usd)
        return self._request(RentalRequest, "POST", path, body=order)

    def terminate(self, machine: str) -> TerminationRequest:
        path = f"/api/machines/{quote_path(machine, safe='')}/terminate"
        return self._request(TerminationRequest, "POST", path)

    def _put(self, kind: str, name: str, body: Record) -> None:
        # The route names the record; its body carries the rest.
        fields = body.model_dump(mode="json", exclude={"name", "experiment"})
        control_request(self.signer, "PUT", f"/api/{kind}/{quote_path(name, safe='')}", body=fields)

    def set_provider(self, provider: Provider) -> None:
        self._put("providers", provider.name, provider)

    def add_storage(self, storage: Storage) -> None:
        """Record a storage; Etude Server refuses to change one that a session used."""
        self._put("storages", storage.name, storage)

    def add_pool(self, pool: Pool) -> None:
        self._put("pools", pool.name, pool)

    def add_ondemand(self, ondemand: OnDemand) -> None:
        self._put("ondemands", ondemand.name, ondemand)

    def set_limit(self, experiment: str, max_usd: Decimal) -> ExperimentLimit:
        control_request(
            self.signer,
            "PUT",
            f"/api/limits/{quote_path(experiment, safe='')}",
            body={"max_usd": str(max_usd)},
        )
        (limit,) = self.limits(experiment).limits
        return limit

    def _pool(self, name: str) -> Pool:
        for pool in self.overview().pools:
            if pool.name == name:
                return pool
        raise LauncherError(f"no pool named {name!r}")

    def _ondemand(self, name: str) -> OnDemand:
        for demand in self.overview().ondemands:
            if demand.name == name:
                return OnDemand.model_validate(
                    demand.model_dump(include=set(OnDemand.model_fields))
                )
        raise LauncherError(f"no on-demand named {name!r}")

    # Partial changes read the record and put it back whole: Etude Server's routes upsert.
    def turn_pool(self, name: str, *, off: bool) -> None:
        self.add_pool(self._pool(name).model_copy(update={"off": off}))

    def set_startup(self, name: str, seconds: float | None) -> None:
        overview = self.overview()
        for pool in overview.pools:
            if pool.name == name:
                changed = {**pool.model_dump(), "startup_seconds": seconds}
                return self.add_pool(Pool.model_validate(changed))
        for demand in overview.ondemands:
            if demand.name == name:
                changed = {
                    **demand.model_dump(include=set(OnDemand.model_fields)),
                    "startup_seconds": seconds,
                }
                return self.add_ondemand(OnDemand.model_validate(changed))
        raise LauncherError(f"no pool or on-demand named {name!r}")

    def availability(self, name: str) -> Availability:
        """The provisioner's cached offer for an on-demand; nothing asks the provider."""
        overview = self.overview()
        for demand in overview.ondemands:
            if demand.name != name:
                continue
            if demand.offer is None or demand.offer_observed_at is None:
                raise LauncherError(
                    f"Etude Server has no offer for on-demand {name!r} yet",
                    fix="run etude server provisioner; it asks the provider on each pass",
                )
            in_use = sum(rental.ondemand == name for rental in overview.rentals)
            problem = refusal(demand, in_use, demand.offer)
            return Availability(
                ondemand=name,
                offer=demand.offer,
                spot=demand.template.spot,
                max_usd_per_hour=demand.max_usd_per_hour,
                in_use=in_use,
                max_machines=demand.max_machines,
                observed_at=demand.offer_observed_at,
                refusal=None if problem is None else problem.message,
            )
        raise LauncherError(f"no on-demand named {name!r}")

    def set_ondemand_max(self, name: str, maximum: int) -> None:
        if maximum < 0:
            raise LauncherError("an on-demand's machine limit must be zero or greater")
        self.add_ondemand(self._ondemand(name).model_copy(update={"max_machines": maximum}))

    def set_ondemand_image(self, name: str, image: Image) -> None:
        demand = self._ondemand(name)
        template = demand.template.model_copy(update={"image": image})
        self.add_ondemand(demand.model_copy(update={"template": template}))

    def inquiries(self) -> InquiryList:
        return InquiryList.model_validate(control_request(self.signer, "GET", "/api/inquiries"))

    def set_inquiry(
        self,
        slug: str,
        *,
        title: str,
        statement: str = "",
        scope: str = "",
        useful_evidence: str = "",
        body: str | None = None,
        body_authorship: Literal["agent", "human"] | None = None,
        parent: str | None = None,
        refines: Sequence[str] | None = None,
        status: InquiryStatus = "active",
        owner: str | None = None,
        compute_budget_usd: Decimal | None = None,
        agent_budget_usd: Decimal | None = None,
    ) -> InquiryView:
        body_payload: dict[str, object] = {
            "title": title,
            "statement": statement,
            "scope": scope,
            "useful_evidence": useful_evidence,
            "parent": parent,
            "status": status,
            "owner": owner,
            "compute_budget_usd": (
                str(compute_budget_usd) if compute_budget_usd is not None else None
            ),
            "agent_budget_usd": str(agent_budget_usd) if agent_budget_usd is not None else None,
        }
        if refines is not None:
            body_payload["refines"] = list(refines)
        if body is not None:
            body_payload["body"] = body
        if body_authorship is not None:
            body_payload["body_authorship"] = body_authorship
        return InquiryView.model_validate(
            control_request(
                self.signer,
                "PUT",
                f"/api/inquiries/{quote_path(slug, safe='')}",
                body=body_payload,
            )
        )

    def write_inquiry_document(
        self,
        slug: str,
        body: str,
        *,
        authorship: Literal["agent", "human"] | None = None,
    ) -> InquiryView:
        """Update an inquiry's living Markdown research document."""
        payload: dict[str, object] = {"body": body}
        if authorship is not None:
            payload["authorship"] = authorship
        return InquiryView.model_validate(
            control_request(
                self.signer,
                "PUT",
                f"/api/inquiries/{quote_path(slug, safe='')}/document",
                body=payload,
            )
        )

    def link_inquiry_experiment(self, slug: str, experiment: str) -> InquiryView:
        return InquiryView.model_validate(
            control_request(
                self.signer,
                "PUT",
                f"/api/inquiries/{quote_path(slug, safe='')}/experiments/{quote_path(experiment, safe='')}",
            )
        )

    def unlink_inquiry_experiment(self, slug: str, experiment: str) -> InquiryView:
        return InquiryView.model_validate(
            control_request(
                self.signer,
                "DELETE",
                f"/api/inquiries/{quote_path(slug, safe='')}/experiments/{quote_path(experiment, safe='')}",
            )
        )

    def findings(
        self,
        *,
        inquiry: str | None = None,
        experiment: str | None = None,
        standing: str | None = None,
    ) -> FindingList:
        return self._read(
            FindingList, "findings", inquiry=inquiry, experiment=experiment, standing=standing
        )

    def set_finding(
        self,
        finding_id: str,
        *,
        statement: str,
        standing: FindingStanding = "reported",
        result: FindingResult = "inconclusive",
        scope: str = "",
        limitations: str = "",
        uncertainty: str = "",
        revisit_when: Sequence[str] = (),
        authorship: Literal["agent", "human"] | None = None,
        inquiries: Sequence[str] = (),
        evidence: Sequence[FindingEvidence] = (),
    ) -> FindingView:
        payload: dict[str, object] = {
            "statement": statement,
            "standing": standing,
            "result": result,
            "scope": scope,
            "limitations": limitations,
            "uncertainty": uncertainty,
            "revisit_when": list(revisit_when),
            "inquiries": list(inquiries),
            "evidence": [ev.model_dump(mode="json") for ev in evidence],
        }
        if authorship is not None:
            payload["authorship"] = authorship
        return FindingView.model_validate(
            control_request(
                self.signer,
                "PUT",
                f"/api/findings/{quote_path(finding_id, safe='')}",
                body=payload,
            )
        )

    def review_finding(self, finding_id: str) -> FindingView:
        return FindingView.model_validate(
            control_request(
                self.signer,
                "POST",
                f"/api/findings/{quote_path(finding_id, safe='')}/review",
            )
        )

    def papers(self, *, inquiry: str | None = None) -> PaperList:
        return self._read(PaperList, "papers", inquiry=inquiry)

    def set_paper(
        self,
        paper_id: str,
        *,
        identity_kind: PaperIdentityKind,
        identity_value: str,
        title: str,
        authors: Sequence[str] = (),
        year: int | None = None,
        venue: str = "",
        url: str = "",
    ) -> PaperView:
        payload: dict[str, object] = {
            "identity_kind": identity_kind,
            "identity_value": identity_value,
            "title": title,
            "authors": list(authors),
            "year": year,
            "venue": venue,
            "url": url,
        }
        return PaperView.model_validate(
            control_request(
                self.signer,
                "PUT",
                f"/api/papers/{quote_path(paper_id, safe='')}",
                body=payload,
            )
        )

    def place_paper(
        self,
        paper_id: str,
        inquiry: str,
        *,
        reports: str = "",
        transfer_limit: str = "",
    ) -> PaperView:
        return PaperView.model_validate(
            control_request(
                self.signer,
                "PUT",
                f"/api/papers/{quote_path(paper_id, safe='')}/inquiries/{quote_path(inquiry, safe='')}",
                body={"reports": reports, "transfer_limit": transfer_limit},
            )
        )

    def unplace_paper(self, paper_id: str, inquiry: str) -> PaperView:
        return PaperView.model_validate(
            control_request(
                self.signer,
                "DELETE",
                f"/api/papers/{quote_path(paper_id, safe='')}/inquiries/{quote_path(inquiry, safe='')}",
            )
        )

    def queue_board(
        self,
        *,
        inquiry: str | None = None,
        status: QueueStatus | None = None,
        runnable: bool = False,
    ) -> QueueBoard:
        params: list[tuple[str, str]] = []
        if inquiry is not None:
            params.append(("inquiry", inquiry))
        if status is not None:
            params.append(("status", status))
        if runnable:
            params.append(("runnable", "1"))
        path = f"/api/queue?{urlencode(params)}" if params else "/api/queue"
        return QueueBoard.model_validate(control_request(self.signer, "GET", path))

    def queue_add(
        self,
        *,
        title: str,
        inquiry: str | None = None,
        hypothesis: str = "",
        ref: str | None = None,
        est_usd: Decimal | None = None,
        rank: int | None = None,
        owner: str | None = None,
        compute: str | None = None,
        experiment: str | None = None,
        note: str = "",
    ) -> QueueEntry:
        body: dict[str, object] = {
            "title": title,
            "inquiry": inquiry,
            "hypothesis": hypothesis,
            "ref": ref,
            "est_usd": str(est_usd) if est_usd is not None else None,
            "rank": rank,
            "owner": owner,
            "compute": compute,
            "experiment": experiment,
            "note": note,
        }
        return QueueEntry.model_validate(
            control_request(self.signer, "POST", "/api/queue", body=body)
        )

    def queue_update(
        self,
        entry_id: str,
        *,
        inquiry: str | None = None,
        title: str | None = None,
        hypothesis: str | None = None,
        ref: str | None = None,
        clear_ref: bool = False,
        est_usd: Decimal | None = None,
        rank: int | None = None,
        status: QueueStatus | None = None,
        owner: str | None = None,
        compute: str | None = None,
        experiment: str | None = None,
        note: str | None = None,
    ) -> QueueEntry:
        body: dict[str, object] = {}
        if inquiry is not None:
            body["inquiry"] = inquiry
        if title is not None:
            body["title"] = title
        if hypothesis is not None:
            body["hypothesis"] = hypothesis
        if ref is not None:
            body["ref"] = ref
        if clear_ref:
            body["clear_ref"] = True
        if est_usd is not None:
            body["est_usd"] = str(est_usd)
        if rank is not None:
            body["rank"] = rank
        if status is not None:
            body["status"] = status
        if owner is not None:
            body["owner"] = owner
        if compute is not None:
            body["compute"] = compute
        if experiment is not None:
            body["experiment"] = experiment
        if note is not None:
            body["note"] = note
        return QueueEntry.model_validate(
            control_request(
                self.signer, "PUT", f"/api/queue/{quote_path(entry_id, safe='')}", body=body
            )
        )

    def record_agent_spend(
        self,
        *,
        usd: Decimal,
        inquiry: str | None = None,
        queue_entry_id: str | None = None,
        owner: str | None = None,
        tokens: int | None = None,
        note: str = "",
    ) -> AgentSpendReceipt:
        body: dict[str, object] = {
            "usd": str(usd),
            "inquiry": inquiry,
            "queue_entry_id": queue_entry_id,
            "owner": owner,
            "tokens": tokens,
            "note": note,
        }
        return AgentSpendReceipt.model_validate(
            control_request(self.signer, "POST", "/api/agent-spend", body=body)
        )


def _experiment(runs: Sequence[RunRequest]) -> str:
    experiments = {run.job.experiment for run in runs}
    if len(experiments) != 1 or None in experiments:
        raise LauncherError("an Etude Server launch names one experiment")
    (experiment,) = experiments
    assert experiment is not None
    return experiment


def launch(
    runs: RunRequest | Job | Sequence[RunRequest | Job],
    pool: str | None = None,
    *,
    rent: str | None = None,
    declaration: ExperimentCapture | None = None,
) -> tuple[str, ...]:
    """Queue runs on Etude Server and return their addresses without waiting for placement."""
    return server().launch(runs, pool, rent=rent, declaration=declaration)


def quote(
    runs: list[RunRequest],
    pool: str | None = None,
    *,
    rent: str | None = None,
    refresh: bool = True,
) -> Quote:
    """Quote first-wave placements and rental costs from the provisioner's cached offer.

    `refresh` is accepted for callers that ask for it; Etude Server never probes here.
    """
    return server().quote(runs, pool, rent=rent)


def status(run: str) -> Status:
    return server().status(run)


def wait(*runs: str, every: float | None = None, timeout: float | None = None) -> list[Status]:
    return server().wait(*runs, every=every, timeout=timeout)


def cancel(run: str) -> Status:
    return server().cancel(run)


def logs(
    *,
    run: str | None = None,
    machine: str | None = None,
    experiment: str | None = None,
    job: str | None = None,
) -> LogSnapshot:
    """Read log evidence from Etude Server without reaching the machines."""
    return server().logs(run=run, machine=machine, experiment=experiment, job=job)


def fetch(run: str, name: str, destination: Path) -> Path:
    """Copy one of a run's output files, verified against its recorded digest."""
    return server().fetch(run, name, destination)


def usage(*, run: str | None = None, machine: str | None = None) -> Usage:
    """Read retained transfer usage without polling machines or storage."""
    return server().usage(run=run, machine=machine)


def standing(
    experiment: str | None = None,
    *,
    job: str | None = None,
    runs: Sequence[str] = (),
    done: bool = True,
) -> tuple[Standing, ...]:
    """Named runs, or the selected ones; finished ones only when named or with `done`.

    Without a configured Etude Server nothing has been launched, so nothing stands.
    """
    if client := ServerClient.configured():
        return client.standing(experiment, job=job, runs=runs, done=done)
    return ()


def observe_runs(
    experiment: str, positions: dict[str, dict[str, int]] | None = None
) -> RunObservation:
    """Read the experiment's standing and watched consoles."""
    return server().observe_runs(experiment, positions)


def limit(experiment: str) -> ExperimentLimit | None:
    """Read an experiment's spending ceiling and commitments; none without a server."""
    client = ServerClient.configured()
    found = client.limits(experiment).limits if client is not None else ()
    return found[0] if found else None


def limits() -> tuple[ExperimentLimit, ...]:
    """Read all configured spending ceilings and commitments."""
    return server().limits().limits


def reports(
    *,
    experiment: str | None = None,
    query: str | None = None,
    inquiry: str | None = None,
    tier: str | None = None,
    authorship: str | None = None,
    published: bool = False,
    verdict: str | None = None,
    tag: str | None = None,
    summarizes: str | None = None,
    revisit: str | None = None,
    has_revisit: bool = False,
    written: bool = False,
) -> ReportCatalog:
    """Query structured reports, tiers, inquiries, verdicts, tags, and revisit triggers."""
    return server().reports(
        experiment=experiment,
        query=query,
        inquiry=inquiry,
        tier=tier,
        authorship=authorship,
        published=published,
        verdict=verdict,
        tag=tag,
        summarizes=summarizes,
        revisit=revisit,
        has_revisit=has_revisit,
        written=written,
    )


def server() -> ServerClient:
    """The configured Etude Server, or guidance to configure one."""
    if client := ServerClient.configured():
        return client
    raise LauncherError(
        "this command asks Etude Server; ETUDE_SERVER_URL is not set",
        fix="start one with etude server up, then set ETUDE_SERVER_URL and ETUDE_SERVER_KEY",
    )
