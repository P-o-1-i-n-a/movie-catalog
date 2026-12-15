
from typing import Literal

from pydantic import BaseModel, Field


class TitleCreate(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    description: str | None = None
    type: Literal["movie", "series"]
    release_year: int | None = None
    duration: int | None = None
    seasons_count: int | None = None
    rating: float | None = None
    genre_ids: list[int] = Field(default_factory=list)
