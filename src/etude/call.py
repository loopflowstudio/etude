"""Call an author's function in a job's own environment, with the job's config.

    uv run python -m etude.call --function train:train

This is the command Etude's typed jobs (`etude.jobs.training`,
`etude.jobs.evaluation`) run, so nobody writes one. The function takes one
Pydantic config. The job's config text, at `ETUDE_CONFIG`, is validated back
into that parameter's type before the call, and the function runs in the source
checkout (`ETUDE_SOURCE_DIR`), which is the working directory. `Function` names
it by import path; `changed_config` validates CLI overrides for local runs and
continuations. Typer is loaded only when the command runs.
"""

from __future__ import annotations

import importlib
import inspect
import os
import sys
import typing
from collections.abc import Callable
from pathlib import Path

from pydantic import BaseModel, ConfigDict, JsonValue, TypeAdapter, ValidationError

from etude.errors import LauncherError


class Function(BaseModel):
    """A function by import path, as a job finds it in its source checkout."""

    model_config = ConfigDict(frozen=True)

    module: str
    name: str  # its qualified name in the module
    # The folder below the checkout its module is imported from: "" for the
    # checkout itself, "src" for a src layout, an experiment file's folder for its neighbours.
    # A direct eval script uses its absolute directory because it has no job checkout.
    path: str = ""

    def __str__(self) -> str:
        return f"{self.module}:{self.name}"

    def load(self, checkout: Path | str | None = None) -> Callable[..., object]:
        """Import the module, from `path` below the checkout, and find the function.

        The checkout is the working directory unless given, as in a job.
        """
        if self.path or checkout is not None:
            folder = Path(checkout or ".") / self.path
            sys.path.insert(0, str(folder.resolve()))
        found: object = importlib.import_module(self.module)
        for part in self.name.split("."):
            found = getattr(found, part)
        if not callable(found):
            raise TypeError(f"{self} is not a function")
        return found


def _locate_function(
    function: Callable[..., object], repo: Path | None, *, direct: bool = False
) -> Function:
    """Name an author's function by the import path a fresh interpreter can load."""
    authored = inspect.unwrap(function)
    module, name = authored.__module__, authored.__qualname__
    imported = sys.modules.get(module)
    spec = None if imported is None else imported.__spec__
    script = module in ("__main__", "<run_path>")
    if "<" not in name and (module == "<run_path>" or (direct and script)):
        if direct and spec is not None:
            # Running with -m preserves the qualified import name in __spec__.
            return Function(module=spec.name, name=name)
        try:
            where = Path(inspect.getfile(authored)).resolve()
        except (OSError, TypeError):
            where = None
        if where is not None and where.suffix == ".py" and where.stem.isidentifier():
            if where.is_file() and (direct or (module == "<run_path>" and repo is None)):
                return Function(module=where.stem, name=name, path=str(where.parent))
            if repo is not None and where.is_relative_to(repo):
                return Function(
                    module=where.stem,
                    name=name,
                    path=where.parent.relative_to(repo).as_posix().removesuffix("."),
                )
    found: object = imported if spec is not None else None
    if direct:
        for part in name.split("."):
            found = inspect.getattr_static(found, part, None)
    if script or "<" in name or (direct and not callable(found)):
        fix = (
            "move the function into a .py file beside your notebook or script and import it"
            if script and "<" not in name
            else "move the function to the top level of an importable Python module"
        )
        raise LauncherError(
            f"{name} must be defined at the top of an importable module, so the job can import it",
            fix=fix,
            at=function,
        )
    file = getattr(imported, "__file__", None)
    if repo is None or file is None:
        return Function(module=module, name=name)
    where = Path(file).resolve()
    if where.is_relative_to(Path(sys.prefix).resolve()) or not where.is_relative_to(repo):
        return Function(module=module, name=name)
    relative = where.relative_to(repo).parts
    named = (*module.split("."), "__init__.py") if where.name == "__init__.py" else None
    expected = named or (*module.split(".")[:-1], module.split(".")[-1] + ".py")
    if relative[-len(expected) :] != expected:
        raise LauncherError(
            f"{module} is at {'/'.join(relative)} in {repo}, where the job cannot import it"
            f" as {module}",
            fix=f"make the module importable as {module} from the job's checkout",
            at=function,
        )
    return Function(module=module, name=name, path="/".join(relative[: -len(expected)]))


def config_type(function: Callable[..., object]) -> type[BaseModel]:
    """The Pydantic type of the function's one parameter, which its config is validated into."""
    parameters = list(inspect.signature(function).parameters.values())
    if len(parameters) != 1 or parameters[0].kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise LauncherError(
            f"{function.__qualname__} must take exactly one parameter, its config; "
            f"it takes {len(parameters)}",
            fix=f"def {function.__name__}(config: Config) -> None:",
            at=function,
        )
    kind = typing.get_type_hints(function).get(parameters[0].name)
    if not (isinstance(kind, type) and issubclass(kind, BaseModel)):
        raise LauncherError(
            f"{function.__qualname__}'s parameter {parameters[0].name!r} must be annotated "
            "with a Pydantic model, the type of its config",
            fix=f"def {function.__name__}({parameters[0].name}: Config) -> None:",
            at=function,
        )
    return kind


def validation_message(error: ValidationError) -> str:
    """Name the first invalid field without echoing the supplied value."""
    problem = error.errors(include_input=False, include_context=False, include_url=False)[0]
    field = ".".join(map(str, (error.title, *problem["loc"])))
    return f"{field}: {problem['msg']}"


def changed_config(kind: type[BaseModel], changes: str, *, stored: str | None = None) -> BaseModel:
    """Validate typed JSON changes; stored config supplies a continuation's unchanged fields."""
    values = {} if stored is None else kind.model_validate_json(stored).model_dump(mode="json")
    try:
        fields = TypeAdapter(dict[str, JsonValue]).validate_json(changes)
    except ValidationError:
        raise ValueError('invalid config: expected a JSON object, such as {"rate":0.001}') from None
    unknown = fields.keys() - kind.model_fields.keys()
    if unknown and kind.model_config.get("extra") != "allow":
        raise ValueError(f"unknown config fields: {', '.join(sorted(unknown))}")
    try:
        return kind.model_validate({**values, **fields})
    except ValidationError as error:
        problems = "\n".join(
            f"{'.'.join(str(part) for part in problem['loc'])}: {problem['msg']}"
            for problem in error.errors()
        )
        raise ValueError(f"invalid config:\n{problems}") from None


def main() -> None:
    # The call command owns its parser. Game processes only import Function.
    import typer  # noqa: PLC0415

    from etude.stopping import Stopped  # noqa: PLC0415

    app = typer.Typer(add_completion=False, pretty_exceptions_enable=False, rich_markup_mode=None)

    @app.command()
    def call(
        function: str = typer.Option(..., help="MODULE:NAME, imported from the source checkout"),
        path: str = typer.Option("", help="the folder below the checkout to import from"),
    ) -> None:
        """Call FUNCTION with the job's config, validated into its parameter's type."""
        module, colon, name = function.partition(":")
        if not colon:
            raise typer.BadParameter(f"{function!r} is not MODULE:NAME", param_hint="--function")
        called = Function(module=module, name=name, path=path).load()
        given = os.environ.get("ETUDE_CONFIG")
        if not given:
            raise SystemExit("etude.call: ETUDE_CONFIG is not set; the job has no config")
        try:
            called(config_type(called).model_validate_json(Path(given).read_text()))
        except Stopped:
            raise typer.Exit(75) from None

    app()


if __name__ == "__main__":
    main()
