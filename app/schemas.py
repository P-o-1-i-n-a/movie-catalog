
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


# Схема создания фильма или сериала
class TitleCreate(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    description: str | None = None
    type: Literal["movie", "series"]
    release_year: int | None = None
    duration: int | None = None
    seasons_count: int | None = None
    rating: float | None = None
    genre_ids: list[int] = Field(default_factory=list)


# Схема изменения фильма или сериала
class TitleUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=255)
    description: str | None = None
    type: Literal["movie", "series"] | None = None
    release_year: int | None = None
    duration: int | None = None
    seasons_count: int | None = None
    rating: float | None = None
    genre_ids: list[int] | None = None


# Схема ответа с информацией о жанре
class GenreResponse(BaseModel):
    id: int
    name: str

    model_config = ConfigDict(from_attributes=True)


# Схема ответа с информацией о фильме или сериале
class TitleResponse(BaseModel):
    id: int
    name: str
    description: str | None = None
    type: Literal["movie", "series"]
    release_year: int | None = None
    duration: int | None = None
    seasons_count: int | None = None
    rating: float | None = None
    created_at: datetime
    updated_at: datetime
    genres: list[GenreResponse] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


# Полный снимок фильма или сериала для Kafka
class TitleEventData(BaseModel):
    id: int
    name: str
    description: str | None = None
    type: Literal["movie", "series"]
    release_year: int | None = None
    duration: int | None = None
    seasons_count: int | None = None
    rating: float | None = None
    created_at: datetime
    updated_at: datetime
    genres: list[GenreResponse] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


# Схема Kafka-события
class TitleEvent(BaseModel):
    event_id: UUID
    event_type: Literal[
        "title.created",
        "title.updated",
        "title.deleted"
    ]
    event_time: datetime
    schema_version: int = 1
    title_id: int
    title: TitleEventData
