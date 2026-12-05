"""File contracts for evaluation: players, environments, matches and tournaments.

An eval run is a run with kind "evaluation" and no clocks: `run.json`, then
`environment.json`, then sealed blocks of matches (`etude.eval.block`), each
holding the author's tables as Parquet, the blobs its matches kept and
Etude's record of each match (`MatchRecord`). Older eval runs kept a file per
fact (`matches/KEY.json`, `tables/TABLE_FILE`); `etude convert-eval` makes
blocks of them.

An eval run held for a tournament (`Benchmark` or `RoundRobin`) also stores
`tournament.json` (`TournamentRun`): the definition it was held with and what
it added. A tournament is nothing more than the eval runs naming it;
`assemble` makes one from them, and `Tournament.schedule` derives its matches.

A `Seating` is the rule for who meets whom in a benchmark. A relative seat
(`Earlier`, `Fraction`, `At`, `Final`, `Aligned`) names a checkpoint by where
it stands relative to the held one; it is found among the experiment's
training `Line`s, which the caller passes, since evaluation reads no training
run. What it finds is exact, so found for good: the hold records it
(`Seated`), and every later read schedules from the record.

A player is a resolved checkpoint, code, or a composition of other players.
Compositions store an author's qualified record type and fields; their identity
replaces every checkpoint leaf by its key, never its current byte location.
CheckpointSlot and relative seats resolve before play. Old inference-configured players
retain their keys and provenance. Match identity fixes player keys by seat,
groups, config, base seed and index. Released multi-game keys keep their game count.

Records published etude-sdk wrote, with `agents` and etude-sdk 0.2's digest
identities, load as players (`_player`); a 0.2 player's key equals no key
since, so its matches stay readable and are never counted as played again.
"""

from __future__ import annotations

import importlib
import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from itertools import combinations, islice, product
from math import prod
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Generic, Literal, Self
from urllib.parse import urlsplit

from pydantic import (
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    SerializeAsAny,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)
from typing_extensions import TypeVar

from etude.checkpoints import (
    CheckpointId,
    CheckpointRecord,
    CheckpointRef,
    PolicyKey,
    seen_from,
)
from etude.errors import EtudeError, LauncherError
from etude.eval.source import digest_files, source_commit
from etude.records import BUILT_IN_NAMES, Digest, Name, Record, TableIdentifier

__all__ = (
    "CheckpointPlayer",
    "Code",
    "PinnedArtifact",
    "UvRuntime",
    "ContainerRuntime",
    "EntrantRuntime",
    "EntrantMetadata",
    "Entrant",
    "ResourceLimits",
    "Qualifying",
    "Panel",
    "RoundRobinPairing",
    "AdaptivePairing",
    "PairingPolicy",
    "Ladder",
    "SubmissionStatus",
    "AdmissionReceipt",
    "Submission",
    "CheckpointSlot",
    "checkpoint_player",
    "Composition",
    "compose",
    "restore",
    "Benchmark",
    "RoundRobin",
    "Seating",
    "Seat",
    "Earlier",
    "Fraction",
    "At",
    "Final",
    "Aligned",
    "Match",
    "Environment",
    "Scenario",
    "Scenarios",
    "Player",
    "Rollup",
)


type Config = dict[str, JsonValue]
type ColumnType = Literal["BOOLEAN", "BIGINT", "DOUBLE", "VARCHAR"]

# The column type of each Python value a table or config may hold.
COLUMN_TYPES: dict[type, ColumnType] = {
    bool: "BOOLEAN",
    int: "BIGINT",
    float: "DOUBLE",
    str: "VARCHAR",
}

# Columns Etude adds to every row.
ADDED = ("run", "match")
# A rollup's count of the rows it summarizes.
ROLLUP_ROWS = "rows"
# Rollup `by` columns Etude fills from a row's seat: its player's key, and the others'.
ROLLUP_SEATED = ("player", "opponents")

# An eval run held for a tournament keeps this file in its folder (`TournamentRun`).
TOURNAMENT_FILE = "tournament.json"

# Every match has this group, holding every seat.
EVERYONE = "all"

# The per-file layout's `tables/TABLE.WRITTEN.WRITER.parquet`: WRITTEN is zero-padded
# nanoseconds, so a table's file names order by write time; WRITER is a match key or
# a merging process. Only `etude convert-eval` reads it.
TABLE_FILE = re.compile(r"^tables/([A-Za-z][A-Za-z0-9_]*)\.(\d{20})\.([0-9a-f]+)\.parquet$")


_CONFIG: TypeAdapter[Config] = TypeAdapter(dict[str, JsonValue])


def as_config(config: Mapping[str, object] | BaseModel | None) -> Config:
    """An author's config, a Pydantic model or a mapping, as the JSON Etude stores."""
    if config is None:
        return {}
    data = config.model_dump(mode="json") if isinstance(config, BaseModel) else dict(config)
    try:
        return _CONFIG.validate_python(data)
    except ValidationError as error:
        raise EtudeError("config_is_not_json", 422) from error


def digest(value: object) -> Digest:
    """The digest of a value's canonical JSON, so equal values agree on every machine."""
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(text.encode()).hexdigest()


def folder_name(name: str) -> str:
    """`name` as the start of an eval run's name, which is a folder: a tournament's name
    may hold spaces, as a seating's may; a name already safe is itself."""
    return re.sub(r"[^A-Za-z0-9._=-]+", "-", name).strip("-._=")[:150] or "tournament"


def version_of(code: Sequence[Path | str]) -> Version:
    """The version of the code in these source files: its commit, and their digest."""
    return Version(commit=source_commit(code), source=digest_files(code))


class Version(Record):
    """Which version of a player's code played: provenance, not identity."""

    # The git commit its source was at; None outside a checkout or launched job.
    commit: str | None = None
    # The digest of its named source files, so an uncommitted edit shows (`digest_files`).
    source: Digest | None = None


def _versioned(data: Any) -> Any:
    """Source files given as `source` become their `Version`; a stored record holds that."""
    if isinstance(data, dict) and "source" in data:
        data = dict(data)
        source = data.pop("source")
        if source:
            data["version"] = version_of(source)
    return data


def _config(value: object) -> object:
    return as_config(value) if value is None or isinstance(value, BaseModel) else value


# A config as an author gives it: a Pydantic model or None becomes stored JSON.
type _GivenConfig = Annotated[Config, BeforeValidator(_config)]


# The config key an author keeps execution setup under, such as `{"setup": {"device": "cuda"}}`:
# how a player or environment was run, recorded with each match and part of no identity, so a
# game played on one device counts as played on any.
SETUP = "setup"


def identifying(config: Config) -> Config:
    """A config without its execution setup: what identity takes of it."""
    return {key: value for key, value in config.items() if key != SETUP}


def _encoded(player: str, config: Config) -> str:
    config = identifying(config)
    if not config:
        return player
    return player + " " + json.dumps(config, sort_keys=True, separators=(",", ":"))


class CheckpointPlayer(Record):
    """A resolved checkpoint leaf. Config and version read released model players."""

    kind: Literal["model"] = "model"
    name: Name
    checkpoint: CheckpointRef
    config: _GivenConfig = {}
    version: Version = Version()

    @model_validator(mode="before")
    @classmethod
    def _released(cls, value: object) -> object:
        if isinstance(value, dict) and "inference" in value:
            value = dict(value)
            inference = value.pop("inference")
            return {**value, **inference}
        return value

    @property
    def key(self) -> str:
        return _encoded(f"checkpoint:{self.checkpoint.key}", self.config)


def compose(player: BaseModel) -> Composition:
    """Make an author's player record portable, retaining its type and fields."""
    return Composition.model_validate(_encode_tree(player))


def checkpoint_player(checkpoint: CheckpointRef | CheckpointRecord) -> CheckpointPlayer:
    """Seat a checkpoint directly, without an inference configuration."""
    if isinstance(checkpoint, CheckpointRecord):
        checkpoint = checkpoint.ref
    return CheckpointPlayer(
        name=re.sub(r"\s", "_", (checkpoint.name or checkpoint.key).rstrip("/").rsplit("/", 1)[-1]),
        checkpoint=checkpoint,
    )


class CheckpointSlot(Record):
    """A generator slot filled once for each checkpoint supplied to a benchmark."""

    kind: Literal["held"] = "held"


class Composition(Record):
    """Portable author record: its qualified type and recursively encoded fields.

    Only the game's build hook reconstructs author types. Reading results and
    scheduling never imports their code.
    """

    kind: Literal["composition"] = "composition"
    type: str  # "module:QualifiedName" of the author's record
    fields: dict[str, JsonValue]

    @property
    def key(self) -> str:
        if self.type == "etude:configured":
            over = _PLAYER.validate_python(self.fields["over"])
            config = _CONFIG.validate_python(self.fields["config"])
            if not isinstance(over, CheckpointPlayer):
                raise ValueError("configured checkpoint is unresolved")
            return _encoded(f"checkpoint:{over.checkpoint.key}", config)
        return "composition:" + digest([self.type, self.config])

    @property
    def name(self) -> str:
        """Qualified author type and fields, omitting fields set to None."""
        fields = ", ".join(
            f"{key}={_tree_name(value)}" for key, value in self.fields.items() if value is not None
        )
        return f"{self.type}({fields})"

    @property
    def config(self) -> Config:
        if self.type == "etude:configured":
            return _CONFIG.validate_python(self.fields["config"])
        return {key: _tree_identity(value) for key, value in self.fields.items()}

    @property
    def version(self) -> Version:
        if self.type == "etude:configured":
            return Version.model_validate(self.fields.get("version", {}))
        return Version()

    def player(self, checkpoint: CheckpointRef) -> Player:
        return _seat(self, checkpoint, None)


def _tree_identity(value: JsonValue) -> JsonValue:
    if isinstance(value, dict):
        if value.get("kind") == "mapping":
            items = _CONFIG.validate_python(value["items"])
            return {key: _tree_identity(each) for key, each in items.items()}
        if value.get("kind") in ("model", "code", "composition", "entrant"):
            return _PLAYER.validate_python(value).key
        return {key: _tree_identity(each) for key, each in value.items()}
    if isinstance(value, list):
        return [_tree_identity(each) for each in value]
    return value


def _tree_name(value: JsonValue) -> str:
    if isinstance(value, dict):
        kind = value.get("kind")
        if kind == "mapping":
            items = _CONFIG.validate_python(value["items"])
            return "{" + ", ".join(f"{k}: {_tree_name(v)}" for k, v in items.items()) + "}"
        if kind in ("model", "code", "composition", "entrant"):
            return _PLAYER.validate_python(value).name
        if isinstance(kind, str):
            return kind
    if isinstance(value, list):
        return "[" + ", ".join(_tree_name(each) for each in value) + "]"
    return json.dumps(value)


def _encode_tree(value: object) -> JsonValue:
    if isinstance(
        value, (CheckpointPlayer, Code, Entrant, CheckpointSlot, Composition, *_RELATIVE)
    ):
        return _JSON.validate_python(value.model_dump(mode="json"))
    if isinstance(value, BaseModel):
        kind = type(value)
        if "<locals>" in kind.__qualname__:
            raise ValueError("player records must be importable module-level types")
        return {
            "kind": "composition",
            "type": f"{kind.__module__}:{kind.__qualname__}",
            "fields": {name: _encode_tree(getattr(value, name)) for name in kind.model_fields},
        }
    if isinstance(value, (list, tuple)):
        return [_encode_tree(each) for each in value]
    if isinstance(value, dict):
        # Tag mappings too: an author's literal {"kind": "model"} is data, not a seat.
        return {
            "kind": "mapping",
            "items": {str(key): _encode_tree(each) for key, each in value.items()},
        }
    return _JSON.validate_json(TypeAdapter(type(value)).dump_json(value))


class Code(Record):
    """Code that plays, such as a heuristic, by its author's `name`, with its config."""

    kind: Literal["code"] = "code"
    name: Name
    config: _GivenConfig = {}
    version: Version = Version()

    if TYPE_CHECKING:
        # What a person writes; the validators below make the stored fields of it.
        def __init__(
            self,
            *,
            name: str,
            source: Sequence[Path | str] = (),
            config: Mapping[str, object] | BaseModel | None = None,
            version: Version = ...,
        ) -> None: ...

    @model_validator(mode="before")
    @classmethod
    def versioned(cls, data: Any) -> Any:
        return _versioned(data)

    @property
    def key(self) -> str:
        """Its identity as one string, for files, columns and indexes."""
        return _encoded(f"code:{self.name}", self.config)


_ARTIFACT_SCHEMES = frozenset({"hf", "r2", "s3", "https", "http", "file"})


class PinnedArtifact(Record):
    """Immutable external file staged read-only for an entrant before play."""

    name: str = Field(min_length=1, max_length=200)
    uri: str = Field(min_length=1)
    sha256: Digest
    bytes: int = Field(ge=0)

    @field_validator("name")
    @classmethod
    def _relative_name(cls, value: str) -> str:
        if "\\" in value or value.startswith("/"):
            raise ValueError("artifact_name_must_be_relative_posix_path")
        parts = PurePosixPath(value).parts
        if not parts or any(part in ("", ".", "..") for part in parts):
            raise ValueError("artifact_name_must_not_traverse")
        return "/".join(parts)

    @field_validator("uri")
    @classmethod
    def _supported_scheme(cls, value: str) -> str:
        scheme = urlsplit(value).scheme.lower()
        if scheme not in _ARTIFACT_SCHEMES:
            raise ValueError(f"unsupported_artifact_scheme:{scheme or 'none'}")
        return value


class UvRuntime(Record):
    """Reproducible Python entrant launched in an isolated uv environment."""

    kind: Literal["uv"] = "uv"
    source: str = Field(min_length=1)
    revision: str = Field(min_length=1)
    entrypoint: str = Field(min_length=1)
    lock_sha256: Digest
    python: str = Field(default="3.12", min_length=1)


class ContainerRuntime(Record):
    """Universal OCI container entrant pinned by immutable image digest."""

    kind: Literal["container"] = "container"
    image: str = Field(min_length=1)
    digest: str = Field(pattern=r"^sha256:[0-9a-f]{64}$")
    command: tuple[str, ...] = ()

    @property
    def reference(self) -> str:
        """Immutable image@digest reference passed to the container runtime."""
        return f"{self.image}@{self.digest}"


type EntrantRuntime = Annotated[UvRuntime | ContainerRuntime, Field(discriminator="kind")]


class EntrantMetadata(Record):
    """Display provenance for an entrant; excluded from match identity."""

    repo: str | None = None
    license: str | None = None
    description: str | None = None
    submitted_at: datetime | None = None


class Entrant(Record):
    """External competitor with its own code, dependencies and pinned artifacts.

    Identity (`key`) hashes execution facts only: runtime digest/revision,
    sorted artifact digests, config and compute class. Moving weights across
    mirrors or editing metadata preserves every prior match key.
    """

    kind: Literal["entrant"] = "entrant"
    author: Name
    name: Name
    release: Name
    runtime: EntrantRuntime
    artifacts: tuple[PinnedArtifact, ...] = ()
    config: _GivenConfig = {}
    compute_class: Name = "default"
    metadata: EntrantMetadata = EntrantMetadata()

    @model_validator(mode="after")
    def _unique_artifacts(self) -> Self:
        names = [artifact.name for artifact in self.artifacts]
        if len(set(names)) != len(names):
            raise ValueError("duplicate_entrant_artifact_name")
        return self

    @property
    def label(self) -> str:
        """Human-readable handle combining author, name and release."""
        return f"{self.author}/{self.name}:{self.release}"

    @property
    def version(self) -> Version:
        """Runtime provenance matching the uniform `Player.version` contract."""
        if isinstance(self.runtime, UvRuntime):
            return Version(commit=self.runtime.revision, source=self.runtime.lock_sha256)
        return Version(
            commit=self.runtime.image,
            source=self.runtime.digest.removeprefix("sha256:"),
        )

    @property
    def key(self) -> str:
        """Stable execution identity excluding mirrors and display metadata."""
        if isinstance(self.runtime, UvRuntime):
            runtime_id: dict[str, JsonValue] = {
                "kind": "uv",
                "revision": self.runtime.revision,
                "entrypoint": self.runtime.entrypoint,
                "lock_sha256": self.runtime.lock_sha256,
                "python": self.runtime.python,
            }
        else:
            runtime_id = {
                "kind": "container",
                "digest": self.runtime.digest,
                "command": list(self.runtime.command),
            }
        artifacts_id: list[JsonValue] = [
            [artifact.name, artifact.sha256, artifact.bytes]
            for artifact in sorted(self.artifacts, key=lambda item: item.name)
        ]
        return f"entrant:{
            digest(
                {
                    'runtime': runtime_id,
                    'artifacts': artifacts_id,
                    'config': self.config,
                    'compute_class': self.compute_class,
                }
            )
        }"


def _player(data: Any) -> Any:
    """A player as published etude-sdk stored it (an `Agent`), as a `CheckpointPlayer` or `Code`.

    An Agent was keyed by `key.checkpoint` or `key.code` with its config; an
    etude-sdk 0.2 agent by a digest of `kind`, `artifact`, `code` and `config`,
    which becomes the checkpoint address or code name `etude-sdk-0.2:DIGEST`,
    equal to no key since, so its matches are never counted as played again.
    """
    if isinstance(data, (CheckpointRef, CheckpointRecord)):
        return checkpoint_player(data)
    if isinstance(data, BaseModel) and not isinstance(
        data, (CheckpointPlayer, Code, Composition, Entrant, CheckpointSlot, *_RELATIVE)
    ):
        if type(data).__module__.startswith("etude."):
            raise LauncherError(
                f"{type(data).__name__} cannot take a seat",
                fix="pass a checkpoint from run.checkpoints() or a player",
            )
        return _encode_tree(data)
    if not isinstance(data, dict) or data.get("kind") in ("model", "entrant"):
        return data
    if "key" in data:
        key, version = data["key"], data.get("version") or {}
        config = key.get("config") or {}
        if key.get("checkpoint") is not None:
            ref = {"key": key["checkpoint"], "artifact": data.get("artifact")}
            return {
                "kind": "model",
                "name": data["name"],
                "checkpoint": ref,
                "config": config,
                "version": version,
            }
        if key.get("code") is not None:
            return {"kind": "code", "name": key["code"], "config": config, "version": version}
        return data
    if data.get("kind") == "checkpoint" or (
        data.get("kind") == "code" and {"artifact", "uri", "code"} & data.keys()
    ):
        # etude-sdk 0.2 stored `kind`, a digest `artifact`, `uri`, `code` and `config`.
        config = data.get("config") or {}
        code = data.get("code")
        parts = [data["kind"], data.get("artifact"), *([code] if code else []), config]
        recorded = f"etude-sdk-0.2:{digest(parts)}"
        if data["kind"] == "code":
            return {"kind": "code", "name": recorded, "config": config}
        ref = {
            "key": {"address": recorded},
            "artifact": {"uri": data.get("uri") or recorded, "sha256": data.get("artifact")},
        }
        return {"kind": "model", "name": data["name"], "checkpoint": ref, "config": config}
    return data


# What takes a seat: a checkpoint playing some way, code, composition, or external entrant.
type Player = Annotated[
    CheckpointPlayer | Code | Composition | Entrant,
    Field(discriminator="kind"),
    BeforeValidator(_player),
]


_FIELDS: TypeAdapter[dict[str, JsonValue]] = TypeAdapter(dict[str, JsonValue])


def _decode(value: JsonValue) -> object:
    if isinstance(value, list):
        return [_decode(each) for each in value]
    if not isinstance(value, dict):
        return value
    if value.get("kind") == "mapping":
        items = _FIELDS.validate_python(value["items"])
        return {key: _decode(each) for key, each in items.items()}
    if value.get("kind") == "composition":
        return _restore(Composition.model_validate(value))
    if value.get("kind") in ("model", "code", "entrant"):
        return _PLAYER.validate_python(value)
    return {key: _decode(each) for key, each in value.items()}


def _restore(value: object) -> object:
    if isinstance(value, Composition):
        if value.type == "etude:configured":
            return value
        module, name = value.type.split(":", 1)
        kind: object = importlib.import_module(module)
        for part in name.split("."):
            kind = getattr(kind, part)
        if not isinstance(kind, type) or not issubclass(kind, BaseModel):
            raise TypeError(f"player type {value.type} must be a Pydantic record")
        value = kind.model_validate(
            {key: _decode(each) for key, each in value.fields.items()}, by_name=True
        )
    if isinstance(value, BaseModel):
        # Seat validation lowers nested author records. Restore those after validation,
        # preserving the author's tuple/container types and field defaults.
        return value.model_copy(
            update={key: _restore(getattr(value, key)) for key in type(value).model_fields}
        )
    if isinstance(value, tuple):
        return tuple(_restore(each) for each in value)
    if isinstance(value, list):
        return [_restore(each) for each in value]
    if isinstance(value, dict):
        return {key: _restore(each) for key, each in value.items()}
    return value


def restore(player: Player) -> object:
    """Restore a composed author record with its portable player leaves intact."""
    return _restore(player) if isinstance(player, Composition) else player


class Scenario(Record):
    """The name and category of one authored starting position."""

    name: str = Field(min_length=1)
    category: str = Field(min_length=1)


class Scenarios(Record):
    """The expected items in one result table, at a version of the game's positions."""

    table: TableIdentifier
    version: str = Field(min_length=1)
    items: tuple[Scenario, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_items(self) -> Self:
        if len({item.name for item in self.items}) != len(self.items):
            raise ValueError("duplicate_scenario_item")
        return self

    @property
    def identity(self) -> Digest:
        return digest(self.model_dump(mode="json"))


class Environment(Record):
    """What matches are played in. Results from different identities are never pooled.

    Its `config`'s `setup` is how it was run, such as the device, and no part
    of its identity: games played under any setup pool.
    """

    name: Name
    # The digest of the files that define it.
    files: Digest
    config: Config = {}
    scenarios: Scenarios | None = Field(default=None, exclude_if=lambda value: value is None)

    @property
    def identity(self) -> Digest:
        parts = [self.name, self.files, identifying(self.config)]
        if self.scenarios is not None:
            parts.append(self.scenarios.identity)
        return digest(parts)


_MatchConfig = TypeVar(
    "_MatchConfig",
    bound=BaseModel | Mapping[str, JsonValue],
    default=Mapping[str, JsonValue] | BaseModel,
    covariant=True,
)


class Match(Record, Generic[_MatchConfig]):
    """Players in their seats under one config at one seed index.

    The unit Etude schedules, resumes and resamples. Group `all` holds every
    seat and is added when not given.
    """

    # By seat: `seat` in a row is a position here.
    players: tuple[Player, ...] = Field(min_length=1)
    groups: dict[Name, tuple[int, ...]] = {}
    model_config = ConfigDict(validate_by_name=True, serialize_by_alias=True)
    # The empty JSON default is validated into the specialized author type too.
    config: SerializeAsAny[_MatchConfig] = Field(
        default_factory=dict,
        validate_default=True,
        validation_alias=AliasChoices("config", "conditions"),
        serialization_alias="conditions",
    )

    # Released records may contain several games under their original key.
    games: int = Field(default=1, ge=1)
    index: int | None = Field(default=0, ge=0, exclude_if=lambda value: value is None)
    base_seed: int = Field(default=0, exclude_if=lambda value: value == 0)

    @model_validator(mode="before")
    @classmethod
    def _stored_games(cls, data: object, info: ValidationInfo) -> object:
        # Absent index in released JSON means the old multi-game key and seed.
        if (
            isinstance(data, dict)
            and "index" not in data
            and (info.mode == "json" or "games" in data)
        ):
            return {**data, "index": None}
        return data

    @model_validator(mode="before")
    @classmethod
    def everyone(cls, data: Any) -> Any:
        if isinstance(data, dict) and "agents" in data:
            # Published etude-sdk stores the players as `agents`.
            data = {("players" if key == "agents" else key): value for key, value in data.items()}
        if isinstance(data, dict) and EVERYONE not in data.get("groups", {}):
            seats = tuple(range(len(data.get("players", ()))))
            data = {**data, "groups": {EVERYONE: seats, **data.get("groups", {})}}
        return data

    @model_validator(mode="after")
    def seated(self) -> Self:
        if any(
            not isinstance(leaf, (CheckpointPlayer, Code, Entrant))
            for player in self.players
            for leaf in seat_leaves(player)
        ):
            raise ValueError("match_player_has_unresolved_checkpoint")
        if self.index is not None and self.games != 1:
            raise ValueError("indexed_match_is_one_game")
        if self.groups[EVERYONE] != tuple(range(len(self.players))):
            raise ValueError("group_all_is_every_seat")
        for seats in self.groups.values():
            if not seats or len(set(seats)) != len(seats):
                raise ValueError("group_seats_empty_or_repeated")
            if not all(0 <= seat < len(self.players) for seat in seats):
                raise ValueError("group_seat_out_of_range")
        return self

    @property
    def key(self) -> Digest:
        """Identifies the match wherever it is played."""
        seating = [player.key for player in self.players]
        groups = {name: list(seats) for name, seats in self.groups.items()}
        if self.index is None:
            return digest([seating, groups, as_config(self.config), self.games])
        return digest([seating, groups, as_config(self.config), self.base_seed, self.index])

    @property
    def seed(self) -> int:
        """SHA256 of [base_seed, index], first 60 bits; independent of players and config.

        Released multi-game records retain their original key-derived seed.
        """
        return int(
            (self.key if self.index is None else digest([self.base_seed, self.index]))[:15], 16
        )


# The error of a match that returned no rows: refused when played (`etude.eval.match`).
NO_ROWS = "match_has_no_rows"


class MatchRecord(Record):
    """How one match went, kept in its block's index after its tables and blobs.

    A failed match's record is replaced by a later done one, wherever it is kept
    (`outcomes`). A match is done only with rows: Etude refuses one that returns none, and
    reads an older run's done record without columns as failed, so its games
    are asked for again rather than counted as played.
    """

    match: Match
    state: Literal["done", "failed"]
    # Infrastructure failures remain eligible; ordinary game errors require an explicit retry.
    retry: bool = False
    error: str | None = None
    # Each table's column types in this match's write; a resume holds later writes to them.
    columns: dict[Name, dict[Name, ColumnType]] = {}
    # When it was recorded: of two runs holding one match, a tournament takes the later.
    wall_ms: int = Field(ge=0)
    # Wall time inside play, excluding result sealing and delivery; older records lack it.
    seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    # The SHA256 of each blob the match kept, which its rows may name.
    blobs: tuple[Digest, ...] = ()
    # Actual execution setup, supplied with the result; never part of a match's identity.
    execution: Config = {}

    @model_validator(mode="before")
    @classmethod
    def _failed_without_rows(cls, data: Any) -> Any:  # noqa: ANN401 - pydantic's raw input
        if isinstance(data, dict) and data.get("state") == "done" and not data.get("columns"):
            return {**data, "state": "failed", "error": f"EtudeError: {NO_ROWS}"}
        return data


def outcomes(records: Iterable[MatchRecord]) -> dict[Digest, MatchRecord]:
    """Each match's record that stands among `records`, by match key, in the order given.

    A done record replaces a failed one; of several done, the first stands, and
    of failures, the latest retry decision stands.
    """
    found: dict[Digest, MatchRecord] = {}
    for record in records:
        held = found.get(record.match.key)
        if (
            held is None
            or (held.state != "done" and record.state == "done")
            or (held.state == record.state == "failed" and record.wall_ms > held.wall_ms)
        ):
            found[record.match.key] = record
    return found


class Rollup(Record):
    """An additive summary of an author table, taken once per match as it is stored.

    `statsdb` keeps table `name`: for each run and each value of the `by`
    columns, how many rows there were (`rows`) and the total of each of
    `sums`, a DuckDB expression over a row (`"deck_copies > 0"`,
    `"opening_copies * win"`) in which a boolean counts as 1 and a null as 0;
    a mean is a total over `rows`. Only rows for which `where` holds count.

    A row is `table`'s, joined to each table in `join` on whichever of run,
    match, seat and game both have; a column of both is `table`'s. `by` may
    name `player`, the key of the player in the row's seat, and `opponents`,
    the other seats' player keys in seat order, a list. A block sealed by
    etude 0.3.0 or earlier stored `opponents` comma-joined, which cannot be
    split back because keys hold commas: it reads as a one-element list of
    that text, which is the opponent's key in a two-seat match. A column no
    row of a match gave reads as null there.

    Each block keeps its matches' partial totals in `NAME.parquet`, so
    `statsdb` adds a block's totals and never reads an earlier block or a raw
    row again.
    """

    name: TableIdentifier
    table: TableIdentifier
    join: tuple[TableIdentifier, ...] = ()
    by: tuple[TableIdentifier, ...]
    sums: dict[TableIdentifier, str] = {}
    where: str | None = None

    @property
    def digest(self) -> Digest:
        """The digest of its definition: beside its name, what makes it this rollup."""
        return digest(self.model_dump(mode="json"))

    @model_validator(mode="after")
    def distinct_columns(self) -> Self:
        columns = [*self.by, *self.sums]
        if len(set(columns)) != len(columns) or {*ADDED, ROLLUP_ROWS} & set(columns):
            raise ValueError("rollup_columns_must_be_distinct_author_columns")
        tables = [self.table, *self.join]
        if len(set(tables)) != len(tables):
            raise ValueError("rollup_tables_must_be_distinct")
        return self


class _PolicySeat(Record):
    """A named policy selection; absent parts retain the released relative-seat definition."""

    experiment: str | None = None
    job: str | None = None
    seed: int | None = None
    role: str | None = None
    policy: PolicyKey | None = None

    @model_validator(mode="after")
    def _one_selection(self) -> Self:
        if self.policy is not None and any(
            value is not None for value in (self.experiment, self.job, self.seed, self.role)
        ):
            raise ValueError("a seat takes policy= or experiment/job/seed/role, not both")
        return self

    @property
    def named(self) -> bool:
        return self.policy is not None or any(
            value is not None for value in (self.experiment, self.job, self.seed, self.role)
        )


class _OnClock(_PolicySeat):
    """A checkpoint seat that looks for a value of `clock`.

    It looks in the held checkpoint's line, or with `job` in each of that
    job's lines. Positions are exact: with no checkpoint there, the seat is a
    gap. With `at_or_before`, the latest checkpoint at or before there
    instead, once the line has saved past it or ended, so what it finds never
    changes after. With `trained`, only a checkpoint saved after training
    began: the line's initial weights, where every clock its run declared
    stands at 0, are never seated, and a held checkpoint with no trained one
    to meet is a gap for good.
    """

    clock: str
    at_or_before: bool = False
    trained: bool = False


class Earlier(_OnClock):
    """The held checkpoint's line exactly `by` before it on `clock`."""

    kind: Literal["earlier"] = "earlier"
    by: float = Field(gt=0)


class Fraction(_OnClock):
    """The held checkpoint's line at exactly `value` × where it stood on `clock`.

    `Fraction(clock="updates", value=0.5, ...)` seats 3,000 for 6,000.
    """

    kind: Literal["fraction"] = "fraction"
    value: float = Field(gt=0, lt=1)


class At(_OnClock):
    """The held checkpoint's line at `value` on `clock`, such as its initial weights at 0."""

    kind: Literal["at"] = "at"
    value: float


class Final(_PolicySeat):
    """The held checkpoint's line's last checkpoint, once its run has ended, finished or failed."""

    kind: Literal["final"] = "final"


class Aligned(_OnClock):
    """Each of job `job`'s lines at exactly where the held checkpoint stood on `clock`."""

    kind: Literal["aligned"] = "aligned"


# A seat naming a checkpoint by where it stands relative to the one a seating is held for.
type Relative = Annotated[Earlier | Fraction | At | Final | Aligned, Field(discriminator="kind")]
# The same seats, for isinstance.
_RELATIVE = (Earlier, Fraction, At, Final, Aligned)

# Why a relative seat has no checkpoint: none there yet, or there never will be.
type Missing = Literal["not_yet", "never"]

# Relative seat values match exactly, up to float arithmetic (0.3 × 1,000).
_EXACT = 1e-9


class Line(Record):
    """A learner line as relative seats find it: a training run and the runs continuing it.

    `name` is its first run (with `/roles/ROLE` for a nondefault role), as
    `CheckpointRef.line` names it; `seed` the
    seed that run declared; `job` the full name the report gives its job,
    `launch` its launch name; `ended` whether its latest run has ended, so it
    saves no more. `checkpoints` are its stored checkpoints in the order they
    were saved. A job's seeds are its lines.
    """

    name: str
    experiment: str = ""
    role: str = "policy"
    seed: int | None = None
    job: str | None = None
    launch: str | None = None
    ended: bool = False
    checkpoints: tuple[CheckpointRef, ...] = ()

    @property
    def policy(self) -> PolicyKey:
        return PolicyKey(experiment=self.experiment, job=self.job, seed=self.seed, role=self.role)

    def seen_from(self, experiment: str) -> Line:
        """This line as `experiment`'s evaluation seats its checkpoints (`seen_from`)."""
        return self.model_copy(
            update={"checkpoints": tuple(seen_from(ref, experiment) for ref in self.checkpoints)}
        )

    @property
    def order(self) -> tuple[bool, int, str]:
        """Lines sort by seed, then name; one with no declared seed after those with one."""
        return self.seed is None, self.seed or 0, self.name


def select_policy(lines: Sequence[Line], key: PolicyKey, *, experiment: str) -> Line:
    """Resolve one policy, choosing the lowest available seed when omitted."""
    experiment = key.experiment or experiment
    candidates = _select_jobs(lines, experiment=experiment, job=key.job)
    seed = key.seed
    if seed is None and candidates:
        seed = min(candidates, key=lambda line: line.order).seed
    found = select_seat_lines(
        candidates, experiment=experiment, job=key.job, seed=seed, role=key.role
    )
    if len(found) != 1:
        given = ", ".join(f"{k}={v!r}" for k, v in key.model_dump(exclude_none=True).items())
        have = sorted(
            {
                f"{line.job}@{line.seed}" + ("" if line.role == "policy" else f" ({line.role})")
                for line in lines
                if (line.experiment or experiment) == experiment
            }
        )
        raise EtudeError(
            "policy_not_found" if not found else "ambiguous_policy",
            422,
            detail=f"PolicyKey({given}) in {experiment}; it has {', '.join(have) or 'no runs'}",
        )
    return found[0]


def select_seat_lines(
    lines: Sequence[Line],
    *,
    experiment: str,
    job: str | None = None,
    seed: int | None = None,
    role: str | None = None,
) -> tuple[Line, ...]:
    """Select a seat's policies, retaining every seed unless one is named."""
    candidates = _select_jobs(lines, experiment=experiment, job=job)
    if seed is not None:
        candidates = [line for line in candidates if line.seed == seed]
    if role is not None:
        candidates = [line for line in candidates if line.role == role]
    elif len(roles := {line.role for line in candidates}) > 1:
        where = f"{experiment}/{job}" if job else experiment
        raise EtudeError(
            "ambiguous_policy", 422, detail=f"{where}: choose role from {sorted(roles)}"
        )
    return tuple(candidates)


def _select_jobs(
    lines: Sequence[Line],
    *,
    experiment: str,
    job: str | None,
) -> list[Line]:
    candidates = [line for line in lines if (line.experiment or experiment) == experiment]
    if job is not None:
        return [line for line in candidates if job in (line.job, line.launch)]
    jobs = {line.job for line in candidates}
    if len(jobs) > 1:
        raise EtudeError(
            "ambiguous_policy",
            422,
            detail=f"{experiment}: choose job from {sorted(str(j) for j in jobs)}",
        )
    return candidates


class Pairing(Record):
    """One seed pair a seating plays for a held checkpoint, and its share of the point's games."""

    # By seat: the checkpoint a relative seat found; None for any other seat.
    seats: tuple[CheckpointRef | None, ...]
    games: int = Field(ge=1)
    resolved: dict[str, CheckpointRef] = Field(
        default_factory=dict, exclude_if=lambda refs: not refs
    )


class Seated(Record):
    """The pairings a seating plays for one held checkpoint (`Seating.resolve`).

    Found among the experiment's lines, so the hold records it
    (`TournamentRun.seated`) and the schedule reads it back without them. A
    seed added to either job changes the split, and lines are only ever
    added, so of two the one that counted more lines stands, whichever eval
    run recorded it. No pairings: under `seeds="one"`, a checkpoint of a seed
    not chosen.
    """

    seating: str
    checkpoint: CheckpointId
    pairings: tuple[Pairing, ...]
    # The lines of both sides it counted, qualified by experiment and role.
    lines: tuple[str, ...] = ()


class Gap(Record):
    """A held checkpoint whose relative seat has no checkpoint, and why.

    `value` is where on `seat.clock` the seat looks for the held checkpoint;
    None for `Final`, or a held checkpoint whose `at` lacks that clock.
    """

    seating: str
    checkpoint: CheckpointId
    missing: Missing
    seat: Relative
    value: float | None = None


_SeatingConfig = TypeVar(
    "_SeatingConfig",
    bound=BaseModel | Mapping[str, JsonValue],
    default=Mapping[str, JsonValue] | BaseModel,
    covariant=True,
)


def _panel_config(data: object) -> object:
    """Distinguish one authored config from a released stored config panel."""
    if isinstance(data, dict):
        if "config" not in data and not ({"conditions", "configs"} & data.keys()):
            return {**data, "config": {}}
        panel = data.get("configs", data.get("conditions"))
        if data.get("config") is not None and panel:
            raise ValueError("give_one_match_config")
        if data.get("config") is None and not panel:
            raise ValueError("match_config_is_required")
    return data


class Seating(Record, Generic[_SeatingConfig]):
    """Generate indexed matches from one config and players in seat order.

    A seat is a fixed player, `CheckpointSlot()` for each supplied checkpoint,
    a relative seat, or an author's composition of these. No slot leaf means
    one panel, rather than one per checkpoint. Results belong to seated
    players, including a composition as a whole.

    `games` is per point: an `at` of the held checkpoint's
    job, whatever its seeds. With `seeds="every"` a point plays every pair of
    a seed of that job and a seed of the other seat's (its own line, or a
    fixed player, counting as one), its games split evenly over the pairs,
    the remainder to the lowest by seed. With `seeds="one"` it plays them all
    between one seed per side, chosen from the seating's name and the seed
    sets: faster, but the point shows one pair of seeds, not the jobs.
    """

    name: str = Field(min_length=1, max_length=200)
    players: tuple[Seat, Seat]
    # Mapping lets a JSON literal type-check as a config.
    model_config = ConfigDict(validate_by_name=True, serialize_by_alias=True)
    config: SerializeAsAny[_SeatingConfig] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    base_seed: int = Field(default=0, exclude_if=lambda value: value == 0)
    # Released config panels stay decodable, including their original schedule/keys.
    configs: tuple[SerializeAsAny[_SeatingConfig], ...] = Field(
        default=(),
        exclude_if=lambda value: not value,
        validation_alias=AliasChoices("configs", "conditions"),
        serialization_alias="conditions",
    )

    @model_validator(mode="before")
    @classmethod
    def _config_name(cls, data: object) -> object:
        return _panel_config(data)

    games: int = Field(ge=1)
    # The author's labels, such as "anchor" or "held-out", for choosing
    # which seatings a reading counts; `schedule` carries them.
    tags: tuple[Name, ...] = ()
    seeds: Literal["every", "one"] = "every"

    @model_validator(mode="after")
    def relative_to_a_held_checkpoint(self) -> Self:
        if self.relative and not any(isinstance(each, CheckpointSlot) for each in self.leaves):
            raise ValueError("relative_seat_needs_a_held_seat")
        return self

    @property
    def leaves(self) -> list[Seat]:
        return [leaf for player in self.players for leaf in seat_leaves(player)]

    @property
    def fixed(self) -> bool:
        """Whether every seat is a fixed player, so no checkpoint changes its matches."""
        return not any(isinstance(each, CheckpointSlot) for each in self.leaves)

    @property
    def relative(self) -> bool:
        """Whether a seat names a checkpoint relative to the held one."""
        return any(isinstance(each, _RELATIVE) for each in self.leaves)

    @property
    def definition(self) -> Digest:
        """What two eval runs must agree on to share the name: keys, not versions."""
        # Keep the released digest's ordered values.
        return digest(list(self._definition_fields().values()))

    def _definition_fields(self) -> dict[str, object]:
        fields: dict[str, object] = {
            "name": self.name,
            "players": [_seat_definition(each) for each in self.players],
        }
        if self.config is not None:
            fields.update(
                config=as_config(self.config),
                base_seed=self.base_seed,
                tags=self.tags,
                seeds=self.seeds,
            )
        else:
            # Preserve the released definitions of held and relative seats.
            fields.update(
                configs=[as_config(each) for each in self.configs],
                games=self.games,
                tags=self.tags,
            )
            if self.seeds != "every":
                fields["seeds"] = self.seeds
        return fields

    def matches(
        self, checkpoint: CheckpointRef | None = None, seated: Seated | None = None
    ) -> list[Match]:
        """Generate each pairing's indexed panel, filling checkpoint and relative slots.

        Released config panels retain one multi-game match per config/pairing.
        """
        if seated is None:
            if self.relative:
                raise ValueError("relative_seat_needs_its_checkpoints")
            pairings: tuple[Pairing, ...] = (
                Pairing(seats=(None,) * len(self.players), games=self.games),
            )
        else:
            pairings = seated.pairings
        matches: list[Match] = []
        for pairing in pairings:
            players = tuple(
                _seat(each, checkpoint, found, pairing.resolved)
                for each, found in zip(self.players, pairing.seats, strict=True)
            )
            if self.config is not None:
                matches.extend(
                    Match(
                        players=players,
                        config=as_config(self.config),
                        index=index,
                        base_seed=self.base_seed,
                    )
                    for index in range(pairing.games)
                )
            else:
                matches.extend(
                    Match(players=players, config=as_config(given), games=pairing.games, index=None)
                    for given in self.configs
                )
        return matches

    def resolve(
        self, checkpoint: CheckpointRef, lines: Sequence[Line], *, experiment: str | None = None
    ) -> Seated | Gap:
        """The pairings this seating plays for `checkpoint`, one seed of its job, among the
        experiment's `lines`; or why its relative seat finds nothing to play yet.

        A seat naming a job plays each of its lines with a checkpoint there, the
        held checkpoint's own job included, and waits while any may still save
        one. A seat that finds the held checkpoint itself seats it: self-play is
        a match like any other.
        """
        # By key first: another experiment's checkpoint names its experiment in its line.
        held = next(
            (line for line in lines if any(ref.key == checkpoint.key for ref in line.checkpoints)),
            None,
        )
        if held is None:
            candidates = [
                line
                for line in lines
                if line.name == checkpoint.line
                and (checkpoint.policy is None or line.policy == checkpoint.policy)
            ]
            held = candidates[0] if len(candidates) == 1 else None
        ordered = sorted(lines, key=lambda line: line.order)
        # The held checkpoint's side: its job's seeds, or its own line with no job.
        mine = (
            []
            if held is None
            else [held]
            if held.job is None
            else [
                line
                for line in ordered
                if line.job == held.job
                and line.experiment == held.experiment
                and line.role == held.role
            ]
        )
        relatives = {
            digest(_relative_definition(each)): each
            for each in self.leaves
            if isinstance(each, _RELATIVE)
        }
        axes: list[list[Line | None]] = []
        context = experiment if experiment is not None else held.experiment if held else ""
        for relative in relatives.values():
            if relative.policy is not None:
                try:
                    axes.append([select_policy(ordered, relative.policy, experiment=context)])
                except EtudeError as error:
                    if error.code != "policy_not_found":
                        raise
                    axes.append([])
            elif relative.named:
                axes.append(
                    list(
                        select_seat_lines(
                            ordered,
                            experiment=relative.experiment or context,
                            job=relative.job,
                            seed=relative.seed,
                            role=relative.role,
                        )
                    )
                )
            else:
                axes.append([None])
        counted = {
            f"{line.experiment}/{line.name}" if line.experiment else line.name
            for line in [*mine, *(line for axis in axes for line in axis if line is not None)]
        }
        if self.seeds == "one" and mine and all(axes):
            # Choose across all leaf axes together: independent choices could pick
            # incompatible held seeds and leave every seed with no matches.
            chosen = _chosen(self.name, [mine, *(axes or [[None]])])
            if held != chosen[0]:
                return Seated(
                    seating=self.name,
                    checkpoint=checkpoint.key,
                    pairings=(),
                    lines=tuple(sorted(counted)),
                )
            axes = [[line] for line in chosen[1:]] if axes else []
        choices: list[list[CheckpointRef]] = []
        for relative, axis in zip(relatives.values(), axes, strict=True):
            theirs = axis if relative.named else [held]
            results = [_find(relative, checkpoint, line) for line in theirs if line is not None]
            found = [each for each in results if isinstance(each, CheckpointRef)]
            if not found or "not_yet" in results:
                unknown = not results and (relative.named or checkpoint.line is not None)
                return Gap(
                    seating=self.name,
                    checkpoint=checkpoint.key,
                    missing="not_yet" if unknown or "not_yet" in results else "never",
                    seat=relative,
                    value=_wanted(relative, checkpoint),
                )
            choices.append(found)
        combinations_ = prod(len(choice) for choice in choices)
        seeds = 1 if self.seeds == "one" else max(len(mine), 1)
        first = (mine.index(held) if held in mine and self.seeds != "one" else 0) * combinations_
        pairs = seeds * combinations_
        pairings: list[Pairing] = []
        nested_relative = any(
            sum(isinstance(leaf, _RELATIVE) for leaf in seat_leaves(player)) > 1
            for player in self.players
        )
        # At most games pairings can get a game. Avoid materializing a Cartesian
        # product, especially when many checkpoint leaves each span several seeds.
        count = min(combinations_, max(self.games - first, 0))
        for index, refs in enumerate(islice(product(*choices), count), start=first):
            games = _share(self.games, pairs, index)
            if not games:
                continue
            resolved = dict(zip(relatives, refs, strict=True))
            pairings.append(
                Pairing(
                    seats=tuple(
                        next(
                            (
                                resolved[digest(_relative_definition(leaf))]
                                for leaf in seat_leaves(each)
                                if isinstance(leaf, _RELATIVE)
                            ),
                            None,
                        )
                        for each in self.players
                    ),
                    games=games,
                    # Flat released seats keep their original wire shape and definition.
                    resolved=resolved if nested_relative else {},
                )
            )
        return Seated(
            seating=self.name,
            checkpoint=checkpoint.key,
            pairings=tuple(pairings),
            lines=tuple(sorted(counted)),
        )


def _seat_definition(seat: Seat) -> JsonValue:
    if isinstance(seat, CheckpointSlot):
        return ["model", {}]
    if isinstance(seat, _RELATIVE):
        return ["relative", _relative_definition(seat)]
    if isinstance(seat, Composition) and seat.type == "etude:configured":
        over = _SEAT.validate_python(seat.fields["over"])
        config = identifying(_CONFIG.validate_python(seat.fields["config"]))
        if isinstance(over, CheckpointSlot):
            return ["model", config]
        if isinstance(over, _RELATIVE):
            return ["relative", {**_relative_definition(over), "inference": {"config": config}}]
    return seat.key


def _relative_definition(seat: Relative) -> dict[str, JsonValue]:
    # Empty inference was part of released seating identities.
    found = seat.model_dump(mode="json")
    for part in ("experiment", "seed", "role", "policy"):
        if found.get(part) is None:
            found.pop(part, None)
    return {**found, "inference": {"config": {}}}


def _seat(
    each: Seat,
    checkpoint: CheckpointRef | None,
    found: CheckpointRef | None,
    resolved: Mapping[str, CheckpointRef] | None = None,
) -> Player:
    if isinstance(each, Composition):
        if each.type == "etude:configured":
            over = _seat(_SEAT.validate_python(each.fields["over"]), checkpoint, found, resolved)
            if not isinstance(over, CheckpointPlayer):
                raise ValueError("stored config needs a checkpoint")
            return over.model_copy(update={"config": each.config, "version": each.version})
        return each.model_copy(
            update={
                "fields": _map_fields(
                    each.fields,
                    lambda seat: _seat(seat, checkpoint, found, resolved).model_dump(mode="json"),
                )
            }
        )
    if isinstance(each, _RELATIVE):
        found = (resolved or {}).get(digest(_relative_definition(each)), found)
        if found is None:
            raise ValueError("relative_seat_needs_its_checkpoints")
        return checkpoint_player(found)
    if isinstance(each, CheckpointSlot):
        if checkpoint is None:
            raise ValueError("held_seat_needs_a_checkpoint")
        return checkpoint_player(checkpoint)
    return each


def _seat_value(value: object) -> object:
    if (
        isinstance(value, dict)
        and not value.get("kind")
        and set(value) <= {"config", "version", "source", "code"}
    ):
        # Released Inference seats become an explicit configuration wrapper.
        config = value.get("config", {})
        return {
            "kind": "composition",
            "type": "etude:configured",
            "fields": {
                "over": {"kind": "held"},
                "config": config,
                "version": Version.model_validate(
                    value.get("version", {"source": value["code"]} if "code" in value else {})
                ).model_dump(mode="json"),
            },
        }
    if isinstance(value, BaseModel) and not isinstance(value, (CheckpointSlot, *_RELATIVE)):
        return _player(value)
    if isinstance(value, dict) and "inference" in value and value.get("kind") != "model":
        value = dict(value)
        inference = value.pop("inference")
        config = inference.get("config", {})
        return {
            "kind": "composition",
            "type": "etude:configured",
            "fields": {"over": value, "config": config},
        }
    return value


type Seat = Annotated[Player | CheckpointSlot | Relative, BeforeValidator(_seat_value)]
type Opponent = Seat | CheckpointRef | CheckpointRecord
_JSON: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
_PLAYER: TypeAdapter[Player] = TypeAdapter(Player)
_SEAT: TypeAdapter[Seat] = TypeAdapter(Seat)


def as_seat(value: Opponent) -> Seat:
    if isinstance(value, (str, bytes)):
        raise LauncherError(
            f"{value!r} is not a player",
            fix="seat a checkpoint, etude.Code(name=..., fn=...) or a composed player",
        )
    return _SEAT.validate_python(value)


def as_opponents(vs: Opponent | Sequence[Opponent]) -> tuple[Seat, ...]:
    # A misspelled string player should be diagnosed as one value.
    given = vs if isinstance(vs, Sequence) and not isinstance(vs, (str, bytes)) else (vs,)
    return tuple(as_seat(player) for player in given)


def _map_fields(
    fields: dict[str, JsonValue], visit: Callable[[Seat], JsonValue]
) -> dict[str, JsonValue]:
    def walk(value: JsonValue) -> JsonValue:
        if isinstance(value, dict):
            if value.get("kind") == "mapping":
                items = _CONFIG.validate_python(value["items"])
                return {
                    "kind": "mapping",
                    "items": {key: walk(each) for key, each in items.items()},
                }
            if value.get("kind") in (
                "model",
                "code",
                "entrant",
                "held",
                "composition",
                "earlier",
                "fraction",
                "at",
                "final",
                "aligned",
            ):
                return visit(_SEAT.validate_python(value))
            return {key: walk(each) for key, each in value.items()}
        if isinstance(value, list):
            return [walk(each) for each in value]
        return value

    return {key: walk(value) for key, value in fields.items()}


def seat_leaves(player: Seat) -> list[Seat]:
    if not isinstance(player, Composition):
        return [player]
    if player.type == "etude:configured":
        return seat_leaves(_SEAT.validate_python(player.fields["over"]))
    found: list[Seat] = []

    def visit(seat: Seat) -> JsonValue:
        found.extend(seat_leaves(seat))
        return None

    _map_fields(player.fields, visit)
    return found


def player_checkpoints(player: Seat) -> tuple[CheckpointRef, ...]:
    """Every checkpoint in a player tree, including repeated leaves."""
    return tuple(
        leaf.checkpoint for leaf in seat_leaves(player) if isinstance(leaf, CheckpointPlayer)
    )


def player_entrants(player: Seat) -> tuple[Entrant, ...]:
    """Every external entrant in a player tree, including repeated leaves."""
    return tuple(leaf for leaf in seat_leaves(player) if isinstance(leaf, Entrant))


def player_checkpoint(player: Player) -> CheckpointRef | None:
    """The checkpoint of a single-network player; multiple different leaves have no primary."""
    found = {checkpoint.key: checkpoint for checkpoint in player_checkpoints(player)}
    return next(iter(found.values())) if len(found) == 1 else None


def relocate_match(match: Match, here: Mapping[str, str]) -> Match:
    return match.model_copy(
        update={"players": tuple(relocate_player(player, here) for player in match.players)}
    )


def relocate_player(player: Player, here: Mapping[str, str]) -> Player:
    if isinstance(player, Composition):
        return player.model_copy(
            update={
                "fields": _map_fields(
                    player.fields,
                    lambda seat: relocate_player(_PLAYER.validate_python(seat), here).model_dump(
                        mode="json"
                    ),
                )
            }
        )
    if not isinstance(player, CheckpointPlayer) or player.checkpoint.key not in here:
        return player
    checkpoint = player.checkpoint
    return player.model_copy(
        update={
            "checkpoint": checkpoint.model_copy(
                update={
                    "artifact": checkpoint.artifact.model_copy(update={"uri": here[checkpoint.key]})
                }
            )
        }
    )


def _share(games: int, pairs: int, index: int) -> int:
    """Pair `index`'s games of `games` split evenly over `pairs`, the remainder to the lowest."""
    return games // pairs + (1 if index < games % pairs else 0)


def _chosen(seating: str, sides: Sequence[Sequence[Line | None]]) -> tuple[Line | None, ...]:
    """Choose one stable seed tuple without enumerating the Cartesian product."""
    seeds = [[None if line is None else [line.seed, line.name] for line in side] for side in sides]
    index = int(digest([seating, seeds])[:15], 16) % prod(len(side) for side in sides)
    chosen: list[Line | None] = []
    for side in reversed(sides):
        index, pick = divmod(index, len(side))
        chosen.append(side[pick])
    return tuple(reversed(chosen))


def _wanted(seat: Relative, held: CheckpointRef) -> float | None:
    """Where on its clock the seat looks for `held`; None for `Final`, or with no value there."""
    if isinstance(seat, Final):
        return None
    if isinstance(seat, At):
        return seat.value
    here = held.at.get(seat.clock)
    if here is None:
        return None
    if isinstance(seat, Earlier):
        return here - seat.by
    if isinstance(seat, Fraction):
        return here * seat.value
    return here


def _find(seat: Relative, held: CheckpointRef, line: Line) -> CheckpointRef | Missing:
    """The checkpoint of `line` the seat names for `held`, or why there is none.

    "never" once the line has ended or has passed the value without saving there.
    At or before, the latest checkpoint up to the value, once one is past it or
    the line has ended: until then a later save could still be nearer.
    """
    if isinstance(seat, Final):
        if not line.ended:
            return "not_yet"
        return line.checkpoints[-1] if line.checkpoints else "never"
    wanted = _wanted(seat, held)
    if wanted is None:
        return "never"
    clock, tolerance = seat.clock, _EXACT * max(1.0, abs(wanted))
    passed = any(each.at.get(clock, float("-inf")) > wanted for each in line.checkpoints)
    seatable = [c for c in line.checkpoints if not seat.trained or _trained(c)]
    if seat.at_or_before:
        if not (passed or line.ended):
            return "not_yet"
        before = [c for c in seatable if c.at.get(clock, float("inf")) <= wanted + tolerance]
        latest = max(before, key=lambda c: c.at[clock], default=None)
        return "never" if latest is None else latest
    for each in seatable:
        if abs(each.at.get(clock, float("inf")) - wanted) <= tolerance:
            return each
    return "never" if line.ended or passed else "not_yet"


def _trained(checkpoint: CheckpointRef) -> bool:
    """Whether it was saved after training began: a clock its run declared stands above 0.

    Etude's hours run from `track(...)`, so they are above 0 even for initial
    weights; they decide only for a run that declared no clock.
    """
    declared = [value for clock, value in checkpoint.at.items() if clock not in BUILT_IN_NAMES]
    return any(value > 0 for value in declared or checkpoint.at.values())


class Benchmark(Record):
    """Seatings a model's checkpoints are each held for, to follow it through training.

    Its seatings are every seating any of its eval runs was held with. A
    seating of fixed players is held once, such as one checkpoint against an
    earlier one, so an experiment can name the pairs it wants as checkpoints
    appear and a batch hold plays those not yet played.
    """

    kind: ClassVar[Literal["benchmark"]] = "benchmark"
    name: str = Field(min_length=1, max_length=200)
    environment: Environment
    rollups: tuple[Rollup, ...] = Field(default=(), exclude_if=lambda rollups: not rollups)
    seatings: tuple[Seating, ...] = ()

    @property
    def experiments(self) -> frozenset[str]:
        """Experiments explicitly named by relative seats."""
        return frozenset(
            name
            for seating in self.seatings
            for seat in seating.leaves
            if isinstance(seat, _RELATIVE)
            if (name := seat.policy.experiment if seat.policy is not None else seat.experiment)
            is not None
        )

    @model_validator(mode="before")
    @classmethod
    def seatings_were_matchups(cls, data: Any) -> Any:  # noqa: ANN401 - pydantic's raw input
        # etude-sdk before 0.3 stored them as `matchups`.
        if isinstance(data, dict) and "matchups" in data:
            data = {("seatings" if key == "matchups" else key): v for key, v in data.items()}
        return data

    @model_validator(mode="after")
    def named(self) -> Self:
        if len({each.name for each in self.seatings}) != len(self.seatings):
            raise ValueError("duplicate_seating_name")
        return self


class RoundRobin(Record, Generic[_SeatingConfig]):
    """Generate indexed matches for every unordered pair of entrants under one config.

    Its entrants are every player any of its eval runs entered. Seat swaps
    belong inside the author's match.
    """

    kind: ClassVar[Literal["round_robin"]] = "round_robin"
    name: str = Field(min_length=1, max_length=200)
    environment: Environment
    rollups: tuple[Rollup, ...] = Field(default=(), exclude_if=lambda rollups: not rollups)
    # Mapping lets a JSON literal type-check as a config.
    model_config = ConfigDict(validate_by_name=True, serialize_by_alias=True)
    config: SerializeAsAny[_SeatingConfig] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    base_seed: int = Field(default=0, exclude_if=lambda value: value == 0)
    # Released config panels stay decodable, including their original schedule/keys.
    configs: tuple[SerializeAsAny[_SeatingConfig], ...] = Field(
        default=(),
        exclude_if=lambda value: not value,
        validation_alias=AliasChoices("configs", "conditions"),
        serialization_alias="conditions",
    )

    @model_validator(mode="before")
    @classmethod
    def _config_name(cls, data: object) -> object:
        return _panel_config(data)

    games: int = Field(ge=1)

    def matches(self, entrants: Iterable[Player]) -> list[Match]:
        """Each pair's indexed panel in key order; later same-key entrants replace earlier ones."""
        ordered = sorted({each.key: each for each in entrants}.items())
        if self.config is not None:
            return [
                Match(
                    players=(a, b),
                    config=as_config(self.config),
                    index=index,
                    base_seed=self.base_seed,
                )
                for (_, a), (_, b) in combinations(ordered, 2)
                for index in range(self.games)
            ]
        return [
            Match(players=(a, b), config=as_config(given), games=self.games, index=None)
            for (_, a), (_, b) in combinations(ordered, 2)
            for given in self.configs
        ]


class ResourceLimits(Record):
    """Per-entrant isolation and timing bounds enforced by the tournament harness."""

    max_wall_seconds: float | None = Field(default=None, gt=0)
    max_decision_seconds: float | None = Field(default=None, gt=0)
    max_memory_mb: int | None = Field(default=None, ge=16)
    max_vram_mb: int | None = Field(default=None, ge=16)
    startup_seconds: float = Field(default=30.0, gt=0)
    max_frame_bytes: int = Field(default=64 * 1024 * 1024, ge=1024)
    network: Literal["none"] = "none"
    pids_limit: int | None = Field(default=256, ge=1)


def panel_commitment(config: Config, base_seed: int) -> Digest:
    """Cryptographic commitment to a panel's match config and base seed."""
    return digest({"config": config, "base_seed": base_seed})


class Qualifying(Record):
    """Cheap admission gate run on every new entrant before spending rated pool compute."""

    opponents: tuple[Player, ...] = Field(min_length=1)
    config: _GivenConfig = {}
    base_seed: int = 0
    games: int = Field(default=16, ge=1)
    limits: ResourceLimits = ResourceLimits()
    min_score: float | None = None
    max_usd: Decimal | None = Field(default=None, gt=0)

    def matches(self, entrant: Player) -> list[Match]:
        """Generate indexed qualifying matches seating `entrant` against each gate opponent."""
        return [
            Match(
                players=(entrant, opponent),
                config=as_config(self.config),
                index=index,
                base_seed=self.base_seed,
            )
            for opponent in self.opponents
            for index in range(self.games)
        ]


class Panel(Record):
    """ARC-AGI style evaluation tier (`public`, `semi_private`, or blind `private`)."""

    name: Name
    visibility: Literal["public", "semi_private", "private"] = "public"
    config: _GivenConfig | None = None
    config_sha256: Digest = ""
    base_seed: int | None = None
    games_per_pair: int = Field(default=32, ge=1)
    publish_replays: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _seal_commitment(self) -> Self:
        if self.visibility == "public" and self.config is None:
            raise ValueError("public_panel_requires_config")
        if self.config is not None:
            seed = 0 if self.base_seed is None else self.base_seed
            expected = panel_commitment(self.config, seed)
            if not self.config_sha256:
                object.__setattr__(self, "config_sha256", expected)
            elif self.config_sha256 != expected:
                raise ValueError("panel_config_sha256_mismatch")
        elif not self.config_sha256:
            raise ValueError("held_out_panel_requires_config_sha256")
        return self

    def verify(self, config: Config, base_seed: int) -> None:
        """Confirm a host-supplied held-out panel matches the public `config_sha256`."""
        actual = panel_commitment(config, base_seed)
        if actual != self.config_sha256:
            raise EtudeError(
                "panel_commitment_mismatch",
                422,
                detail=f"panel {self.name!r}: expected {self.config_sha256[:12]}, got {actual[:12]}",
            )

    def public_view(self) -> Panel:
        """Return a declaration safe to publish publicly without leaking held-out seeds."""
        if self.visibility == "public":
            return self
        return self.model_copy(update={"config": None, "base_seed": None})


class RoundRobinPairing(Record):
    """Pair every unordered pair of active participants up to `panel.games_per_pair`."""

    kind: Literal["round_robin"] = "round_robin"


class AdaptivePairing(Record):
    """Anchor-first, uncertainty-targeted pairing bounded by per-entrant compute budgets."""

    kind: Literal["adaptive"] = "adaptive"
    anchor_games: int = Field(default=16, ge=1)
    target_ci_width: float = Field(default=25.0, gt=0)
    max_opponents: int = Field(default=8, ge=1)
    min_games_per_pair: int = Field(default=8, ge=1)
    per_entrant_max_usd: Decimal | None = Field(default=None, gt=0)


type PairingPolicy = Annotated[RoundRobinPairing | AdaptivePairing, Field(discriminator="kind")]


type SubmissionStatus = Literal["pending_review", "qualifying", "admitted", "rejected", "withdrawn"]


class AdmissionReceipt(Record):
    """Immutable outcome of running an entrant through a Ladder's Qualifying gate."""

    submission_id: str = Field(min_length=1)
    entrant_key: str = Field(min_length=1)
    passed: bool
    eval_run_uid: str = ""
    score: float | None = None
    p95_decision_ms: float | None = None
    peak_memory_mb: float | None = None
    replay_verified: bool = True
    games_played: int = Field(default=0, ge=0)
    reason: str | None = None
    finished_at: datetime


class Submission(Record):
    """Immutable ask entering an external `Entrant` into an open `Ladder`."""

    id: str = Field(min_length=1)
    ladder: str = Field(min_length=1)
    entrant: Entrant
    submitted_by: Name
    submitted_at: datetime
    status: SubmissionStatus = "pending_review"
    receipt: AdmissionReceipt | None = None


class Ladder(Record):
    """Open, growing competitive league with qualifying, tiered panels and budget-bounded pairing."""

    kind: ClassVar[Literal["ladder"]] = "ladder"
    name: str = Field(min_length=1, max_length=200)
    environment: Environment
    rollups: tuple[Rollup, ...] = Field(default=(), exclude_if=lambda rollups: not rollups)
    anchors: tuple[Player, ...] = Field(min_length=1)
    anchor_origin: tuple[str, float]
    qualifying: Qualifying
    panels: tuple[Panel, ...] = Field(min_length=1)
    pairing: PairingPolicy = RoundRobinPairing()
    divisions: tuple[Name, ...] = ()

    @model_validator(mode="after")
    def _unique_panels(self) -> Self:
        names = [panel.name for panel in self.panels]
        if len(set(names)) != len(names):
            raise ValueError("duplicate_ladder_panel_name")
        return self

    def panel(self, name: str | None = None) -> Panel:
        """Select a named panel, defaulting to `'standing'` when present else the first panel."""
        if name is None:
            for item in self.panels:
                if item.name == "standing":
                    return item
            return self.panels[0]
        for item in self.panels:
            if item.name == name:
                return item
        raise EtudeError("ladder_panel_not_found", 404, detail=f"{self.name}: no panel {name!r}")

    def public_view(self) -> Ladder:
        """Strip private/semi-private panel configs and seeds while preserving commitments."""
        return self.model_copy(update={"panels": tuple(item.public_view() for item in self.panels)})

    def matches(
        self,
        entrants: Iterable[Player],
        *,
        panel: str | None = None,
        panel_config: Config | None = None,
        panel_base_seed: int | None = None,
    ) -> list[Match]:
        """Static schedule for `panel`: all pairs under RoundRobin, or anchor matches under Adaptive."""
        target = self.panel(panel)
        cfg = (
            as_config(target.config)
            if panel_config is None and target.config is not None
            else panel_config
        )
        seed = (
            (0 if target.base_seed is None else target.base_seed)
            if panel_base_seed is None
            else panel_base_seed
        )
        if cfg is None:
            raise EtudeError(
                "held_out_panel_config_required",
                422,
                detail=f"panel {target.name!r} is {target.visibility}; pass panel_config and panel_base_seed",
            )
        target.verify(cfg, seed)
        anchor_map = {player.key: player for player in self.anchors}
        pool = {**anchor_map, **{player.key: player for player in entrants}}
        ordered = sorted(pool.items())
        if isinstance(self.pairing, AdaptivePairing):
            # Static schedule covers anchor calibration; adaptive waves add neighbor matches via plan_ladder.
            games = min(self.pairing.anchor_games, target.games_per_pair)
            anchor_keys = set(anchor_map)
            return [
                Match(players=(a, b), config=cfg, index=index, base_seed=seed)
                for (key_a, a), (key_b, b) in combinations(ordered, 2)
                if key_a in anchor_keys or key_b in anchor_keys
                for index in range(games)
            ]
        return [
            Match(players=(a, b), config=cfg, index=index, base_seed=seed)
            for (_, a), (_, b) in combinations(ordered, 2)
            for index in range(target.games_per_pair)
        ]


type TournamentDefinition = Benchmark | RoundRobin | Ladder
type TournamentKind = Literal["benchmark", "round_robin", "ladder"]


class Share(Record):
    """Part `index` of `count` contiguous parts of a hold's scheduled matches in play order."""

    index: int = Field(default=0, ge=0)
    count: int = Field(default=1, ge=1)

    @model_validator(mode="after")
    def _within(self) -> Self:
        if self.index >= self.count:
            raise ValueError("share_out_of_range")
        return self


def resolve_checkpoint(
    ref: CheckpointRef, lines: Sequence[Line], *, experiment: str
) -> CheckpointRef:
    """Fill a reference's policy defaults from the same lines relative seats use."""
    policy = ref.policy
    if policy is None or policy.experiment == "":
        return ref
    # An explicitly recorded None seed is an unseeded run, not an omitted default.
    if (
        all(part is not None for part in (policy.experiment, policy.job, policy.role))
        and "seed" in policy.model_fields_set
    ):
        return ref
    if lines:
        policy = select_policy(lines, policy, experiment=experiment).policy
    else:
        # With no lines, only a fully named policy can be seated by hand.
        if policy.job is None or policy.seed is None:
            raise EtudeError("checkpoint_policy_needs_lines", 422)
        policy = policy.model_copy(
            update={
                "experiment": policy.experiment or experiment,
                "role": policy.role or "policy",
            }
        )
    return ref.model_copy(update={"policy": policy})


def resolve_player(player: Player, lines: Sequence[Line], *, experiment: str) -> Player:
    """Resolve and label every checkpoint leaf from the observing experiment."""
    if isinstance(player, Composition):

        def leaf(seat: Seat) -> JsonValue:
            if isinstance(seat, (Code, Composition, CheckpointPlayer, Entrant)):
                return resolve_player(seat, lines, experiment=experiment).model_dump(mode="json")
            return seat.model_dump(mode="json")

        return player.model_copy(update={"fields": _map_fields(player.fields, leaf)})
    if isinstance(player, CheckpointPlayer):
        return player.model_copy(
            update={
                "checkpoint": seen_from(
                    resolve_checkpoint(player.checkpoint, lines, experiment=experiment), experiment
                )
            }
        )
    return player


class TournamentRun(Record):
    """`RUN/tournament.json`: the tournament an eval run was held for, and what it added."""

    tournament: TournamentDefinition
    checkpoints: tuple[CheckpointRef, ...] = ()
    entrants: tuple[Player, ...] = ()
    # What relative seats found for the checkpoints it scheduled (`Seating.resolve`).
    seated: tuple[Seated, ...] = ()
    # Released runs could play one part of a split hold; new runs play the whole of it.
    # The field stays in the record so stored holds read and run names keep their digests.
    share: Share = Share()

    def as_tournament(self) -> Tournament:
        return Tournament(
            definition=self.tournament,
            checkpoints=self.checkpoints,
            entrants=self.entrants,
            seated=self.seated,
        )

    def bind(self, lines: Sequence[Line], *, experiment: str) -> TournamentRun:
        """Resolve author references before comparing or storing their identities."""

        def checkpoint(ref: CheckpointRef) -> CheckpointRef:
            return resolve_checkpoint(ref, lines, experiment=experiment)

        def player(given: Seat) -> Seat:
            if isinstance(given, (Code, Composition, CheckpointPlayer, Entrant)):
                return resolve_player(given, lines, experiment=experiment)
            return given

        tournament = self.tournament
        if isinstance(tournament, Benchmark):
            tournament = tournament.model_copy(
                update={
                    "seatings": tuple(
                        seating.model_copy(
                            update={"players": tuple(player(p) for p in seating.players)}
                        )
                        for seating in tournament.seatings
                    )
                }
            )
        return self.model_copy(
            update={
                "tournament": tournament,
                "checkpoints": tuple(checkpoint(ref) for ref in self.checkpoints),
                "entrants": tuple(player(p) for p in self.entrants),
            }
        )

    @field_validator("share", mode="before")
    @classmethod
    def _share_pair(cls, given: object) -> object:
        # etude 0.3.0 and earlier stored the share as an [index, count] pair.
        if isinstance(given, (list, tuple)) and len(given) == 2:
            return {"index": given[0], "count": given[1]}
        return given

    @model_validator(mode="before")
    @classmethod
    def one_checkpoint(cls, data: Any) -> Any:
        # Files from etude-sdk 0.2 name at most one checkpoint, as `checkpoint`, by its
        # file alone; its key is its digest, which no key since is, so nothing is reused.
        if isinstance(data, dict) and "checkpoint" in data:
            data = dict(data)
            given = data.pop("checkpoint")
            held = (
                []
                if given is None
                else [
                    {"key": {"address": f"etude-sdk-0.2:{given.get('sha256')}"}, "artifact": given}
                ]
            )
            data["checkpoints"] = held
        return data


class Scheduled(Record):
    """A tournament match with its benchmark seating or held checkpoint, when applicable."""

    match: Match
    seating: str | None = None
    checkpoint: CheckpointId | None = None
    tags: tuple[Name, ...] = ()


class Tournament(Record):
    """A tournament as its eval runs hold it: every seating, checkpoint and entrant they added."""

    definition: TournamentDefinition
    checkpoints: tuple[CheckpointRef, ...] = ()
    entrants: tuple[Player, ...] = ()
    seated: tuple[Seated, ...] = ()

    def schedule(self) -> list[Scheduled]:
        """Schedule the pairs or seatings this tournament calls for.

        A relative seating waits for recorded pairings. Other seatings play
        every game in one pairing until then.
        """
        if isinstance(self.definition, (RoundRobin, Ladder)):
            return [Scheduled(match=match) for match in self.definition.matches(self.entrants)]
        found = {(each.seating, str(each.checkpoint)): each for each in self.seated}
        scheduled = [
            Scheduled(match=match, seating=seating.name, tags=seating.tags)
            for seating in self.definition.seatings
            if seating.fixed
            for match in seating.matches()
        ]
        for seating in self.definition.seatings:
            if seating.fixed:
                continue
            for checkpoint in self.checkpoints:
                seated = found.get((seating.name, str(checkpoint.key)))
                if seating.relative and seated is None:
                    continue
                scheduled += [
                    Scheduled(
                        match=match,
                        seating=seating.name,
                        checkpoint=checkpoint.key,
                        tags=seating.tags,
                    )
                    for match in seating.matches(checkpoint, seated)
                ]
        return scheduled

    def resolve(
        self, lines: Sequence[Line], *, experiment: str | None = None
    ) -> tuple[Tournament, tuple[Gap, ...]]:
        """The tournament with each held checkpoint's pairings among `lines` in `seated`, each
        replacing what was recorded; and each held checkpoint a relative seat still finds
        nothing for. A gap keeps a recorded resolution: it stands until the new one plays."""
        if not isinstance(self.definition, Benchmark):
            return self, ()
        seated = list(self.seated)
        gaps: list[Gap] = []
        recorded = {(each.seating, str(each.checkpoint)) for each in self.seated}
        for seating in self.definition.seatings:
            if seating.fixed:
                continue
            for checkpoint in self.checkpoints:
                result = seating.resolve(checkpoint, lines, experiment=experiment)
                if isinstance(result, Seated):
                    seated.append(result)
                elif (seating.name, str(checkpoint.key)) not in recorded:
                    gaps.append(result)
        return self.model_copy(update={"seated": _most_lines(seated)}), tuple(gaps)


def find_line_experiments(tournaments: Iterable[Tournament | TournamentRun]) -> set[str]:
    """Experiments whose learner lines can resolve these tournaments' relative seats."""
    names: set[str] = set()
    for held in tournaments:
        definition = held.definition if isinstance(held, Tournament) else held.tournament
        if isinstance(definition, Benchmark) and any(seat.relative for seat in definition.seatings):
            names.update(definition.experiments)
            names.update(
                ref.policy.experiment
                for ref in held.checkpoints
                if ref.policy is not None and ref.policy.experiment is not None
            )
    return names


def _most_lines(seated: Iterable[Seated]) -> tuple[Seated, ...]:
    """One `Seated` per seating and held checkpoint: of two, the one that counted more lines,
    and of those resolved alike, the later."""
    merged: dict[tuple[str, str], Seated] = {}
    for each in seated:
        key = (each.seating, str(each.checkpoint))
        kept = merged.get(key)
        if kept is None or len(each.lines) >= len(kept.lines):
            merged[key] = each
    return tuple(merged[key] for key in sorted(merged))


def validate_checkpoints(checkpoints: Iterable[CheckpointRef]) -> None:
    """Refuse different checkpoint contents under one portable key, even after relocation."""
    found: dict[str, CheckpointRef] = {}
    for checkpoint in checkpoints:
        prior = found.setdefault(checkpoint.key, checkpoint)
        a, b = prior.artifact, checkpoint.artifact
        if a.sha256 != b.sha256 or (
            a.size_bytes is not None and b.size_bytes is not None and a.size_bytes != b.size_bytes
        ):
            raise EtudeError(
                "checkpoint_key_conflict",
                409,
                detail=f"{checkpoint.key}: different contents at {a.uri} and {b.uri}",
            )
        if a.size_bytes is None and b.size_bytes is not None:
            found[checkpoint.key] = checkpoint


def _checkpoint_refs(run: TournamentRun) -> Iterable[CheckpointRef]:
    """Every checkpoint a tournament record can seat, before deduplication."""
    yield from run.checkpoints
    for seated in run.seated:
        for pairing in seated.pairings:
            yield from (c for c in pairing.seats if c is not None)
            yield from pairing.resolved.values()
    players: list[Seat] = list(run.entrants)
    if isinstance(run.tournament, Benchmark):
        players.extend(p for seating in run.tournament.seatings for p in seating.players)
    elif isinstance(run.tournament, Ladder):
        players.extend(run.tournament.anchors)
        players.extend(run.tournament.qualifying.opponents)
    yield from (c for p in players for c in player_checkpoints(p))


def _tournament_differences(first: TournamentDefinition, given: TournamentDefinition) -> list[str]:
    changed = []
    if first.kind != given.kind:
        changed.append("kind")
    if first.environment.identity != given.environment.identity:
        changed.append("environment")
    if isinstance(first, Ladder) and isinstance(given, Ladder):
        if first.anchor_origin != given.anchor_origin:
            changed.append("anchor_origin")
        return changed
    if not isinstance(first, RoundRobin) or not isinstance(given, RoundRobin):
        return changed
    excluded = {"environment"}
    if first.config is not None and given.config is not None:
        excluded.add("games")  # Indexed round robins can extend their seed panel.
    before = first.model_dump(mode="json", exclude=excluded)
    after = given.model_dump(mode="json", exclude=excluded)
    changed.extend(
        field
        for field in sorted(before.keys() | after.keys())
        if field not in before or field not in after or before[field] != after[field]
    )
    return changed


def assemble(held: Iterable[TournamentRun]) -> Tournament:
    """The tournament its eval runs make together, from the first of them on.

    Raises `EtudeError("tournament_conflict")` when they disagree on its
    format, environment (its setup aside), or a round robin's config and seed
    panel. Defining one seating name two ways raises `EtudeError("seating_conflict")`.
    Different contents under one checkpoint key raise `checkpoint_key_conflict`.
    Versions are not definitions: a later run's seating, checkpoint or entrant
    with the same key replaces an earlier one, so what is played next records
    the version that plays it.
    """
    runs = list(held)
    validate_checkpoints(c for run in runs for c in _checkpoint_refs(run))
    first = runs[0].tournament
    seatings: dict[str, Seating] = {}
    checkpoints: dict[str, CheckpointRef] = {}
    entrants: dict[str, Player] = {}
    for run in runs:
        given = run.tournament
        if changed := _tournament_differences(first, given):
            raise EtudeError(
                "tournament_conflict",
                409,
                detail=f"tournament {first.name!r} differs in {', '.join(changed)}",
                fix="give the changed tournament a new name",
            )
        if isinstance(given, RoundRobin) and isinstance(first, RoundRobin):
            first = first.model_copy(update={"games": max(first.games, given.games)})
        if isinstance(given, Benchmark):
            for each in given.seatings:
                prior = seatings.setdefault(each.name, each)
                if prior.definition != each.definition:
                    before, after = prior._definition_fields(), each._definition_fields()
                    changed = [
                        field
                        for field in before.keys() | after.keys()
                        if field not in before
                        or field not in after
                        or digest(before[field]) != digest(after[field])
                    ]
                    raise EtudeError(
                        "seating_conflict",
                        409,
                        detail=f"seating {each.name!r} differs in {', '.join(sorted(changed))}",
                    )
                seatings[each.name] = (
                    each.model_copy(update={"games": max(prior.games, each.games)})
                    if each.config is not None
                    else each
                )
        checkpoints.update((str(each.key), each) for each in run.checkpoints)
        entrants.update((each.key, each) for each in run.entrants)
    definition = (
        first.model_copy(update={"seatings": tuple(seatings[name] for name in sorted(seatings))})
        if isinstance(first, Benchmark)
        else first
    )
    return Tournament(
        definition=definition,
        checkpoints=tuple(checkpoints[key] for key in sorted(checkpoints)),
        entrants=tuple(entrants[key] for key in sorted(entrants)),
        seated=_most_lines(each for run in runs for each in run.seated),
    )
