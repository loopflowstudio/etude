"""The authored forward interface and errors shared across inference modes."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Protocol

__all__ = ("Forward", "ModelForward", "ForwardError")


type ModelForward = Callable[[list[object]], list[object]]


class LoaderImportError(RuntimeError):
    """A permanent error resolving the group's authored checkpoint loader."""


class Forward(Protocol):
    """Awaitable game-side handle for one checkpoint's batched forward."""

    def __call__(
        self, inputs: list[object], *, rows: int | None = None
    ) -> Awaitable[list[object]]: ...


class ForwardError(RuntimeError):
    """A checkpoint load or forward call failed."""

    def __init__(self, checkpoint: str, message: str) -> None:
        super().__init__(message)
        self.checkpoint = checkpoint

    def __reduce__(self) -> tuple[type[ForwardError], tuple[str, str]]:
        return ForwardError, (self.checkpoint, str(self))


class LoadFailure(ForwardError):
    """The scheduler also fails unplayed matches seating this checkpoint."""

    def __reduce__(self) -> tuple[type[LoadFailure], tuple[str, str]]:
        return LoadFailure, (self.checkpoint, str(self))
