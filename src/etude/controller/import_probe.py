"""Measure a game's imports in a fresh interpreter using the game process baseline."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING

from etude.call import Function
from etude.errors import SourceLocation
from etude.eval.game import GAME_IMPORT_FIX, ImportTracker
from etude.eval.resources import Resources
from etude.records import Record

if TYPE_CHECKING:
    from etude.controller.diagnostics import Issue


class ImportProbe(Record):
    checkout: Path
    play: Function
    build: Function | None
    code: tuple[Function, ...] = ()
    location: SourceLocation

    @property
    def modules(self) -> tuple[Path, tuple[tuple[str, str], ...]]:
        """Import cost depends on the modules, irrespective of which functions a job uses."""
        functions = (self.play, self.build, *self.code)
        return self.checkout, tuple(sorted({(f.module, f.path) for f in functions if f}))


def _check(game: ImportProbe) -> Issue | None:
    with ImportTracker() as imports:
        game.play.load(game.checkout)
        if game.build is not None:
            game.build.load(game.checkout)
        for code in game.code:
            code.load(game.checkout)
        imports.capture_loaded()
        measured = imports.report(game.play.module)
    if (warning := measured.warning()) is None:
        return None
    # Load diagnostics only after measuring the author's modules.
    from etude.controller.diagnostics import Issue  # noqa: PLC0415

    return Issue(
        severity="warning",
        file=measured.file or game.location.file,
        line=measured.line or game.location.line,
        message=warning,
        fix=GAME_IMPORT_FIX,
    )


def main() -> None:
    result = Path(sys.argv[1])
    game = ImportProbe.model_validate_json(sys.stdin.buffer.read())
    Resources(scratch=result.parent, artifacts=result.parent).configure(1)
    try:
        issue = _check(game)
    except (Exception, SystemExit) as error:
        # This entry point only needs exception formatting when the probe fails.
        from etude.controller.diagnostics import Issue  # noqa: PLC0415

        issue = Issue.from_error(error, game.checkout, fallback=game.location)
    result.write_text(issue.model_dump_json() if issue is not None else "null", encoding="utf-8")


if __name__ == "__main__":
    main()
