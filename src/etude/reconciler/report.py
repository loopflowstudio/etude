"""Build a local report from an authored declaration and stored run evidence."""

from etude.experiment_state import stored_state
from etude.page import Page, build_page
from etude.reconciler.declarations import declare_experiment
from etude.reconciler.experiment import ExperimentFile
from etude.run import RunListing
from etude.storage import Storage


def build_report_page(source: RunListing | Storage, definition: ExperimentFile) -> Page:
    """Share one listing between declaration capture and report projection."""
    listing = source if isinstance(source, RunListing) else RunListing.read(source)
    state = stored_state(listing, definition.name) if definition.eval is not None else None
    declaration = declare_experiment(definition, state)
    page = build_page(definition.name, declaration, listing)
    if definition.file is None or declaration.report is not None:
        return page
    # Only the author's file can say where a missing report() belongs.
    note = f"{definition.file.name} defines no report(), so this is the default report."
    return page.model_copy(update={"notes": (note, *page.notes)})
