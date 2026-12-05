"""Build a local report from an authored declaration and stored run evidence."""

from etude.experiment import stored_state
from etude.page import Page, build_page
from etude.reconciler.declarations import declare_experiment
from etude.reconciler.experiment import ExperimentFile
from etude.run import RunListing
from etude.storage import Storage


def build_report_page(source: Storage, definition: ExperimentFile) -> Page:
    """Share one listing between declaration capture and report projection."""
    listing = RunListing.read(source)
    state = stored_state(listing, definition.name) if definition.eval is not None else None
    captured = declare_experiment(definition, state, experiment=definition.name)
    return build_page(definition.name, captured, listing)
