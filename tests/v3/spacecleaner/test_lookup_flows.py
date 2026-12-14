"""识别缓存、季集定位与智能助手的离线回归。"""
import json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.schemas.types import MediaSource, MediaType

from .test_rss_safety import rss_plugin  # noqa: F401


def test_cache_migration_dedup_and_recency(rss_plugin):
    plugin, data, _ = rss_plugin
    plugin._api_recognize_cache_max = 2
    data["api_recognize_cache"] = [
        {"key": "obsolete", "negative": True}, {"key": "old-positive", "tmdb_id": 4},
        {"key": "tv|K-On!|2009|1|12", "negative": True},
        {"key": "kon", "name": "K On", "negative": True}, {"key": "Show", "negative": True},
    ]
    plugin._api_recognize_cache = plugin._load_api_recognize_cache()
    assert data["api_recognize_cache"] == [
        {"key": "kon", "name": "", "negative": True}, {"key": "show", "name": "", "negative": True}]
    assert plugin._has_api_negative_cache("kon")
    plugin._save_api_negative_cache("new", " New ")
    assert [item["key"] for item in data["api_recognize_cache"]] == ["kon", "new"]
    assert data["api_recognize_cache"][-1]["name"] == "New"


def test_success_cache_year_and_type_fallback(rss_plugin):
    plugin, data, _ = rss_plugin
    data["api_recognize_success_cache"] = [
        {"key": " alien ", "media_type": "unknown-value", "tmdb_id": "42", "year": " 1979 "},
        {"key": "alien", "tmdb_id": 43}, None,
    ]
    plugin._api_recognize_success_cache = plugin._load_api_recognize_success_cache()
    assert len(data["api_recognize_success_cache"]) == 1
    meta = SimpleNamespace(name="Alien", year=2017, begin_season=2)
    assert plugin._get_api_success_cache_media("alien", meta) is None
    meta.year = 1979
    hit = plugin._get_api_success_cache_media("alien", meta)
    assert (hit.media_source, hit.media_id, hit.type) == (MediaSource.TMDB, "42", MediaType.UNKNOWN)
    assert hit.title == "Alien" and hit.recognize_cache_hit
    plugin._save_api_success_cache("alien", "Unrelated", hit)
    assert data["api_recognize_success_cache"][0]["name"] == ""


@pytest.mark.parametrize("outcome", [{"id": 42, "type": "bad", "year": 2017}, RuntimeError("offline")])
def test_local_cache_restores_inferred_type(rss_plugin, monkeypatch, outcome):
    from app.modules.themoviedb import cache

    plugin, _, _ = rss_plugin
    meta = SimpleNamespace(type=MediaType.MOVIE, name="Show", begin_season=2)
    tried = []

    def lookup(probe):
        tried.append(probe.type)
        if probe.type == MediaType.TV:
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

    monkeypatch.setattr(cache, "TmdbCache", lambda: SimpleNamespace(get=lookup))
    hit = plugin._get_tmdb_local_cache_media(meta)
    assert tried == [MediaType.MOVIE, MediaType.TV] and meta.type == MediaType.MOVIE
    if isinstance(outcome, Exception):
        assert hit is None
    else:
        assert hit.type == MediaType.TV and hit.year == "2017" and hit.recognize_cache_hit


@pytest.mark.parametrize("precision,expected", [("day", 30), ("month", 31)])
def test_premiere_offset_precedes_published_date(rss_plugin, precision, expected):
    """第二季合并至第一季时优先按精确首播日，按发布日兜底时优先选已播集。"""
    plugin, data, _ = rss_plugin
    api = Mock()
    api.get_info.return_value = {"seasons": [{"season_number": 1, "air_date": "2022-01-01", "episode_count": 38}]}
    api.get_tv_season_detail.return_value = {"episodes": [
        None, {"episode_number": "bad"}, {"episode_number": 28},
        {"episode_number": 29, "air_date": "2026-01-01"},
        {"episode_number": 31, "air_date": "2026-01-15"},
        {"episode_number": 32, "air_date": "2026-01-22"},
    ]}
    plugin.chain = SimpleNamespace(modulemanager=SimpleNamespace(get_running_module=lambda name: SimpleNamespace(tmdb=api)))
    pack = {"premiere": "2026-01-01", "premierePrecision": precision, "episodes": 10}
    published = datetime(2026, 1, 21).timestamp()
    assert plugin._rss_pick_tmdb_season(12, pack, published, 2)[:2] == (1, expected)
    assert plugin._rss_pick_tmdb_season(12, pack, published, 29) is None
    assert [ep["episode"] for ep in data["rss_anibt_cache"]["eps"]["12:1"]] == [29, 31, 32]
    api.get_tv_season_detail.assert_called_once_with(12, 1)


@pytest.mark.parametrize("reply,reason", [
    (RuntimeError("offline"), "调用失败"), ("invalid", "回复无法解析"),
    ({"title": "Show", "season": 0}, "季号无效"), ({"title": "Show", "episode": 0}, "集号无效"),
    ({"season": 1}, "结果不完整"), ({"title": "Show", "season": 2, "episode": 3}, "季号仍不一致"),
    ({"tmdb_id": 12, "episode": 14}, "集号仍超跨度"),
])
def test_ai_rejection_is_memoized_without_side_effects(rss_plugin, reply, reason):
    plugin, data, _ = rss_plugin
    plugin._rss_ai_identify = True
    plugin._rss_ai_failed = {}
    plugin._rss_ai_calls = 0
    plugin._pb = [{"k": "12:S01E02", "s": 1, "e": 2, "p": 100}]
    plugin._rss_ai_ask = Mock(side_effect=[json.dumps(reply) if isinstance(reply, dict) else reply])
    plugin._rss_ai_save_word = Mock()
    deferred = set()
    for _ in range(2):
        assert plugin._rss_ai_fallback({}, "Show S01E03", "识别失败", [1], deferred=deferred) == (None, None, "")
    assert plugin._rss_ai_failed == {"shows01e03": reason}
    plugin._rss_ai_ask.assert_called_once()
    plugin._rss_ai_save_word.assert_not_called()
    assert not data and not deferred
