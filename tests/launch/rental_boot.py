"""Run the rental bootstrap against an already installed fixture client."""

import os
import sys
from pathlib import Path
from unittest.mock import patch

from etude.launch.provisioner.providers import bootstrap


def main() -> int:
    root = Path(os.environ["ETUDE_HOME"])
    marker = root / "guardian-started"
    if sys.argv[1:] == ["guard"]:
        # The test owns process cleanup. No fixture process may delete a host.
        marker.touch()
        return 0
    with (
        patch.object(bootstrap, "GUARDIAN_MARKER", marker),
        patch.object(bootstrap, "ensure_uv"),
        patch.object(bootstrap, "install", return_value=root),
    ):
        return bootstrap.boot("tests.launch.rental_boot", None, None)


if __name__ == "__main__":
    raise SystemExit(main())
