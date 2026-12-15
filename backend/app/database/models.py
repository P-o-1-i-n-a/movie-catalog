from sqlalchemy import (Column, Integer,String,Text,Numeric,
    DateTime,ForeignKey,Table,CheckConstraint,UniqueConstraint,func,)
from sqlalchemy.orm import relationship

from .database import Base


title_genres = Table(
    "title_genres",
    Base.metadata,
    Column(
        "title_id",
        Integer,
        ForeignKey("titles.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column(
        "genre_id",
        Integer,
        ForeignKey("genres.id", ondelete="CASCADE"),
        primary_key=True,
    ),
)



class Title(Base):
    __tablename__ = "titles"

    __table_args__ = (
        CheckConstraint(
            "type IN ('movie', 'series')",
            name="check_title_type",
        ),
        CheckConstraint(
            "(type = 'movie' AND duration IS NOT NULL AND duration > 0 "
            "AND seasons_count IS NULL) OR "
            "(type = 'series' AND seasons_count IS NOT NULL "
            "AND seasons_count > 0 AND duration IS NULL)",
            name="check_title_duration_seasons",
        ),
        CheckConstraint(
            "rating IS NULL OR (rating >= 0 AND rating <= 10)",
            name="check_title_rating",
        ),
    )

    id = Column(Integer, primary_key=True)
    name = Column(String(255), nullable=False)
    description = Column(Text, nullable=True)
    type = Column(String(20), nullable=False)
    release_year = Column(Integer)
    duration = Column(Integer)
    seasons_count = Column(Integer)
    rating = Column(Numeric(3, 1))

    created_at = Column(DateTime, server_default=func.now())
    updated_at = Column(
        DateTime,
        server_default=func.now(),
        onupdate=func.now(),
    )

    genres = relationship(
        "Genre",
        secondary=title_genres,
        back_populates="titles",
    )


class Genre(Base):
    __tablename__ = "genres"

    __table_args__ = (
        UniqueConstraint("name", name="uq_genre_name"),
    )

    id = Column(Integer, primary_key=True)
    name = Column(String(100), nullable=False)

    titles = relationship(
        "Title",
        secondary=title_genres,
        back_populates="genres",
    )
