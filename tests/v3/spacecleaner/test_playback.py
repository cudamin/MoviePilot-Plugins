"""Playback key compatibility and identity scope tests."""

import pytest

from app.plugins.spacecleaner.playback import PlaybackKey, PlaybackKind


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("123:M", PlaybackKey.movie(123)),
        ("123:S01E02", PlaybackKey.tv_episode(123, 1, 2)),
        # Legacy data may contain non-zero-padded season and episode values.
        ("123:S1E2", PlaybackKey.tv_episode(123, 1, 2)),
    ],
)
def test_parse_preserves_existing_playback_key_meaning(key, expected):
    parsed = PlaybackKey.parse(key)
    assert parsed == expected
    assert parsed.serialize() == ("123:S01E02" if key == "123:S1E2" else key)


@pytest.mark.parametrize("key", ["", "abc:M", "123:S01", "123:SxEy", "123:unknown"])
def test_unknown_playback_keys_remain_unparsed(key):
    assert PlaybackKey.parse(key) is None


def test_movie_and_tv_with_same_tmdb_id_have_disjoint_scopes():
    movie = PlaybackKey.movie(123)
    episode = PlaybackKey.tv_episode(123, 1, 2)

    assert movie.kind == PlaybackKind.MOVIE
    assert movie.belongs_to(123, is_tv=False)
    assert not movie.belongs_to(123, is_tv=True)
    assert episode.belongs_to(123, is_tv=True)
    assert episode.belongs_to(123, is_tv=True, season=1)
    assert not episode.belongs_to(123, is_tv=True, season=2)
    assert not episode.belongs_to(123, is_tv=False)


def test_serialize_keeps_the_existing_storage_format():
    assert PlaybackKey.movie(311842).serialize() == "311842:M"
    assert PlaybackKey.tv_episode(311842, 2, 10).serialize() == "311842:S02E10"
