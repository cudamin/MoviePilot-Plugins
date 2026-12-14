"""配置重载与播放记录迁移的隔离回归。"""

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.schemas.mediaserver import WebhookEventInfo
from app.schemas.types import MediaSource

from .test_lifecycle_safety import _plugin


@pytest.mark.parametrize("enabled", [True, False])
def test_migration_and_all_one_shots_are_saved_together_before_dispatch(enabled):
    """以初始化的最后一次实际写入重新加载，检查自动迁移和一次性开关。"""
    plugin, _ = _plugin()
    writes, launched = [], []
    plugin.update_config = lambda config: writes.append(deepcopy(config))
    plugin._start_thread = lambda target, label: launched.append((label, len(writes)))
    plugin.init_plugin(dict(run_now=True, rss_once=True, rename_once=True, rss_on=enabled,
                            rename_on=enabled, rss_urls="https://anibt.net/rss\nother", check_interval=4))
    assert len(writes) == 1
    saved = writes[0]
    assert all(saved[key] is False for key in ("run_now", "rss_once", "rename_once"))
    assert (saved["rss_urls"], saved["rss_urls_anibt"]) == ("other", "https://anibt.net/rss")
    assert saved["check_cron"] == "0 */4 * * *"
    assert launched == [("SC-RunNow", 1)] + ([("SC-RssOnce", 1), ("SC-RenameOnce", 1)] if enabled else [])
    launched.clear()
    plugin.init_plugin(deepcopy(saved))
    assert not launched and len(writes) == 1


@pytest.mark.parametrize("reverse", [False, True])
def test_reload_preserves_priority_and_progress_independently(reverse):
    """同集的高进度、优先标志可能分别存在于有补零和无补零的键中。"""
    plugin, data = _plugin()
    watched = {"k": "123:S01E13", "p": 95, "t": "2026-01-01", "n": "Show"}
    marked = {"k": "123:S1E13", "p": 20, "t": "2026-01-02", "prio": True}
    data["pb"] = [marked, watched] if reverse else [watched, marked]
    plugin.init_plugin({})
    assert data["pb"] == [dict(watched, prio=True)]
    plugin.init_plugin({})
    assert data["pb"] == [dict(watched, prio=True)]


@pytest.mark.parametrize("bad", ["95%", "NaN", "inf", -1, 101, {}, True])
def test_invalid_playback_is_not_watched_or_promoted_from_an_earlier_episode(bad):
    plugin, data = _plugin()
    data["pb"] = [{"k": "123:S01E12", "p": 95, "prio": True}, {"k": "123:S01E13", "p": bad}]
    plugin.init_plugin({})
    assert data["pb"] == [{"k": "123:S01E13", "p": 0}]


@pytest.mark.parametrize("channel", ["jellyfin", "plex"])
def test_episode_id_does_not_mark_another_series(channel):
    """单集 TMDB ID 与另一剧重复时，目录中的整剧 ID 指明实际播放的剧。"""
    plugin, data = _plugin()
    other = {"k": "456:S01E02", "n": "Other", "p": 10}
    data["pb"] = [dict(other)]
    if channel == "jellyfin":
        event = WebhookEventInfo(channel=channel, event="PlaybackStop", media_type="Episode",
                                 media_source=MediaSource.TMDB, media_id="456", percentage=95,
                                 item_path=r"D:\Show {tmdbid=123}\Season 1\S01E02 [tmdbid=456].mkv")
    else:
        event = WebhookEventInfo(channel=channel, event="media.scrobble", item_type="TV", json_object={
            "Metadata": {"Guid": [{"id": "tmdb://456"}], "Media": [{"Part": [
                {"file": "/tv/Show [tmdb-123]/S01E02.mkv"},
            ]}]},
        })
    event.item_name, event.season_id, event.episode_id = "Show S01E02", "1", "2"
    plugin.on_webhook(SimpleNamespace(event_data=event))
    assert data["pb"][0] == other
    assert data["pb"][1]["k"] == "123:S01E02"
    assert data["pb"][1]["p"] == (95 if channel == "jellyfin" else 100)


def test_conflicting_episode_directories_are_not_guessed():
    plugin, _ = _plugin()
    plugin.save_data = Mock()
    event = WebhookEventInfo(channel="plex", item_type="TV", event="media.scrobble", item_name="Show",
                             season_id="1", episode_id="2", item_path="/Show {tmdbid=123}/S01E02.mkv",
                             json_object={"Metadata": {"Guid": [{"id": "tmdb://456"}], "Media": [
                                 {"Part": [{"file": "/Show {tmdbid=789}/S01E02.mkv"}]},
                             ]}})
    plugin.on_webhook(SimpleNamespace(event_data=event))
    plugin.save_data.assert_not_called()
    assert plugin._pb == []


@pytest.mark.parametrize(("channel", "kind", "expected"), [("emby", "Episode", "456:S01E02"),
                                                         ("jellyfin", "Movie", "456:M")])
def test_series_level_and_movie_identity_remain_authoritative(channel, kind, expected):
    plugin, data = _plugin()
    event = WebhookEventInfo(channel=channel, media_type=kind, event="playback.stop", item_name="Show",
                             media_source=MediaSource.TMDB, media_id="456", percentage=98,
                             item_path="/Show {tmdbid=123}/video.mkv", season_id="1", episode_id="2")
    plugin.on_webhook(SimpleNamespace(event_data=event))
    assert data["pb"][0]["k"] == expected
