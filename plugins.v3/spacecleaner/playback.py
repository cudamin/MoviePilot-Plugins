"""SpaceCleaner playback identity and legacy key compatibility.

The persisted representation remains ``{tmdb_id}:M`` for movies and
``{tmdb_id}:SxxExx`` for TV episodes. This module owns its interpretation so
callers do not have to reimplement key formatting or scope matching.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum
from typing import Optional


def playback_progress(value: object) -> float:
    """旧数值字符串可用，布尔值、非有限数及范围外的进度不能作为已看依据。"""
    if isinstance(value, bool):
        return 0.0
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return number if 0 <= number <= 100 else 0.0


class PlaybackKind(str, Enum):
    MOVIE = "movie"
    TV = "tv"


@dataclass(frozen=True)
class PlaybackKey:
    """A parsed playback identity, serialized using the existing stored key."""

    tmdb_id: int
    kind: PlaybackKind
    season: Optional[int] = None
    episode: Optional[int] = None

    @classmethod
    def movie(cls, tmdb_id: int) -> "PlaybackKey":
        return cls(int(tmdb_id), PlaybackKind.MOVIE)

    @classmethod
    def tv_episode(cls, tmdb_id: int, season: int, episode: int) -> "PlaybackKey":
        return cls(int(tmdb_id), PlaybackKind.TV, int(season), int(episode))

    @classmethod
    def parse(cls, value: object) -> Optional["PlaybackKey"]:
        """Parse current and older unpadded episode keys; unknown keys stay opaque."""
        match = re.fullmatch(r"(?P<tmdb_id>\d+):M", str(value or ""))
        if match:
            return cls.movie(int(match.group("tmdb_id")))
        match = re.fullmatch(r"(?P<tmdb_id>\d+):S(?P<season>\d+)E(?P<episode>\d+)",
                             str(value or ""))
        if match:
            return cls.tv_episode(
                int(match.group("tmdb_id")),
                int(match.group("season")),
                int(match.group("episode")),
            )
        return None

    def serialize(self) -> str:
        if self.kind == PlaybackKind.MOVIE:
            return f"{self.tmdb_id}:M"
        return f"{self.tmdb_id}:{self.label}"

    @property
    def label(self) -> str:
        if self.kind == PlaybackKind.MOVIE:
            return "电影"
        if self.season is None or self.episode is None:
            raise ValueError("TV playback keys require a season and episode")
        return f"S{self.season:02d}E{self.episode:02d}"

    @staticmethod
    def tv_season_prefix(tmdb_id: int, season: Optional[int] = None) -> str:
        prefix = f"{int(tmdb_id)}:S"
        if season is None:
            return prefix
        return f"{prefix}{int(season):02d}E"

    def belongs_to(self, tmdb_id: int, *, is_tv: bool, season: Optional[int] = None) -> bool:
        """Match a deletion scope without allowing movie/TV IDs to overlap."""
        if self.tmdb_id != int(tmdb_id):
            return False
        expected_kind = PlaybackKind.TV if is_tv else PlaybackKind.MOVIE
        if self.kind != expected_kind:
            return False
        if not is_tv or season is None:
            return True
        return self.season == int(season)
