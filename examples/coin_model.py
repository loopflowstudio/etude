"""Configuration and saved coin counts shared by the coin examples."""

from pydantic import BaseModel, Field


class Rules(BaseModel, frozen=True):
    heads: float = Field(default=0.7, ge=0, le=1)


class Config(Rules, frozen=True):
    updates: int = Field(default=20, ge=1)


class Counts(BaseModel):
    heads: int = 0
    tosses: int = 0
