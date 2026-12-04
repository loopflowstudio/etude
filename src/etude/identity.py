"""Names for runs and machines, and the run settings an attempt must preserve.

`run_address` qualifies a run's name by its experiment, preserving compact
addresses and historical stored spellings. `resume_conflicts` supplies field-level refusals to local and launched
callers; source revisions and progress targets may change without changing
this identity.
"""

import json
import os
import re
import socket

# A run or experiment name that is safe as a folder in any bucket and shell.
SAFE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=@-]{0,199}$")


def machine_name(override: str | None = None) -> str:
    """The local machine's name in Etude Server."""
    if override is not None:
        return override
    return os.environ.get("ETUDE_MACHINE") or socket.gethostname()


def resume_conflicts(
    *,
    config: str | None,
    seed: int | None,
    prior_config: str | None,
    prior_seed: int | None,
) -> list[str]:
    """Describe changed identity fields; compare JSON by value, other formats by text."""
    differences: list[str] = []
    if prior_seed != seed:
        differences.append(f"seed was {prior_seed!r}, is {seed!r}")
    if prior_config == config:
        return differences
    try:
        before = None if prior_config is None else json.loads(prior_config)
        after = None if config is None else json.loads(config)
    except ValueError:
        # Command jobs can carry configs in their own formats, such as TOML.
        before, after = prior_config, config
    if isinstance(before, dict) and isinstance(after, dict):
        differences.extend(
            f"{key} was {before.get(key)!r}, is {after.get(key)!r}"
            for key in sorted(before.keys() | after.keys())
            if key not in before or key not in after or before[key] != after[key]
        )
    elif before != after:
        differences.append("config differs")
    return differences


def run_address(run: str, experiment: str | None) -> str:
    """The storage and launcher address of a run, qualified by its experiment.

    A sole job uses its experiment as its local name (optionally with @seed).
    Already qualified historical names retain their spelling. Unlabelled
    command jobs retain a flat address.
    """
    if not experiment:
        return run
    prefix = experiment + "/"
    name = run.removeprefix(prefix)
    if not (SAFE_NAME.fullmatch(experiment) and SAFE_NAME.fullmatch(name)):
        raise ValueError("run and experiment must be portable names")
    if run.startswith(prefix):
        return run  # Historical qualified addresses keep their stored spelling.
    if name == experiment or name.startswith(experiment + "@"):
        return name
    return prefix + name


def stored_owner(run: str, experiment: str | None, folder: str | None) -> str:
    """The producer address, preserving the spelling of its stored folder."""
    owner = run_address(run, experiment)
    if folder is not None:
        # Folders distinguish a compact sole job from an explicitly qualified
        # job bearing the experiment's name, including historical copies.
        qualified = f"{experiment}/{run}"
        if experiment and (folder == qualified or folder.endswith("/" + qualified)):
            return qualified
        if folder != owner and not folder.endswith("/" + owner):
            return run
    return owner
