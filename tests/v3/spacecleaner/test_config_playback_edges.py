"""旧配置、跨实例播放缓存与不同媒体服务器父剧身份的边界回归。"""

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.schemas.mediaserver import WebhookEventInfo
from app.schemas.types import MediaSource

from .test_lifecycle_safety import _plugin


def test_legacy_interval_alone_is_saved_once():
    plugin, _ = _plugin()
    writes = []
    plugin.update_config = writes.append
    plugin.init_plugin({"check_interval": 1})
    saved, = writes
    assert saved["check_cron"] == "0 * * * *" and "check_interval" not in saved
    plugin.init_plugin(saved)
    assert len(writes) == 1


def test_one_shots_wait_for_reset_and_do_not_mutate_input_on_save_error():
    plugin, _ = _plugin()
    config = dict(run_now=True, rss_once=True, rename_once=True)
    plugin.update_config = Mock(side_effect=RuntimeError("save failed"))
    plugin._start_thread = Mock()
    with pytest.raises(RuntimeError, match="save failed"):
        plugin.init_plugin(config)
    assert all(config.values())
    assert not any(plugin.update_config.call_args.args[0][k] for k in config)
    plugin._start_thread.assert_not_called()


def test_rejected_config_write_prevents_dispatch():
    plugin, _ = _plugin()
    plugin.update_config = Mock(return_value=False)
    plugin._start_thread = Mock()
    plugin.init_plugin(dict(run_now=True, rss_once=True, rename_once=True,
                            rss_on=True, rss_urls="fixture", rename_on=True))
    plugin._start_thread.assert_not_called()
    plugin.update_config.assert_called_once()


@pytest.mark.parametrize("raw", ["false", "0", " off "])
def test_string_false_is_not_a_one_shot_request(raw):
    plugin, _ = _plugin()
    plugin.update_config = Mock()
    plugin._start_thread = Mock()
    plugin.init_plugin(dict(run_now=raw, rss_once=raw, rename_once=raw, rss_on=True, rss_urls="fixture",
                            rename_on=True, delete_other_versions=raw, dry_run="true"))
    plugin._start_thread.assert_not_called()
    assert plugin._dry_run and not plugin._delete_other_versions


@pytest.mark.parametrize("bad", [float("inf"), 101, "bad"])
def test_external_playback_aliases_are_merged_before_the_next_event(bad):
    plugin, data = _plugin()
    high = {"k": "123:S1E2", "p": "93.5", "n": "Show", "t": "2026-01-01"}
    rows = [high, {"k": "123:S01E02", "p": bad, "prio": True}, {"k": "123:M", "p": 30}]
    data["pb"] = deepcopy(rows)
    plugin._sync_pb_from_data()
    assert data["pb"] == rows
    assert {row["k"]: row for row in plugin._pb} == {
        "123:S1E2": dict(high, p=93.5, prio=True), "123:M": rows[2],
    }


@pytest.mark.parametrize(("channel", "payload"), [
    ("jellyfin", {"SeriesProviderIds": {"Tmdb": "123"}, "SeriesId": "789"}),
    ("jellyfin", {"SeriesProvider_tmdb": "123", "Provider_tmdb": "456"}),
    ("plex", {"Metadata": {"grandparentGuid": "tmdb://123", "Guid": [{"id": "tmdb://456"}]}}),
])
def test_explicit_series_identity_wins_over_episode_id(channel, payload):
    plugin, data = _plugin()
    event = WebhookEventInfo(channel=channel, event="PlaybackStop" if channel == "jellyfin" else "media.stop",
                             media_type="Episode", season_id="1", episode_id="2", item_name="Show",
                             media_source=MediaSource.TMDB, media_id="456", percentage=91,
                             item_path="/tv/Show/S01E02 [tmdbid=456].mkv", json_object=payload)
    plugin.on_webhook(SimpleNamespace(event_data=event))
    assert [row["k"] for row in data["pb"]] == ["123:S01E02"]


@pytest.mark.parametrize("meta", [
    {"Media": [{"Part": [{"file": "/tv/Show [tmdb-123]/one.mkv"}, {"file": "/tv/Show [tmdb-789]/two.mkv"}]}]},
    {"Media": [{"Part": [{"file": r"D:\Show {tmdbid=123}\Season 1 [tmdb-789]\one.mkv"}]}]},
    {"grandparentGuid": "tmdb://123", "Media": [{"Part": [{"file": "/tv/Show [tmdb-789]/one.mkv"}]}]},
])
def test_ambiguous_series_identity_leaves_cache_untouched(meta):
    plugin, _ = _plugin()
    plugin.save_data = Mock()
    event = WebhookEventInfo(channel="plex", event="media.scrobble", item_type="TV", item_name="Show",
                             season_id="1", episode_id="2", json_object={"Metadata": dict(meta, Guid="tmdb://456")})
    plugin.on_webhook(SimpleNamespace(event_data=event))
    assert not plugin._pb
    plugin.save_data.assert_not_called()


@pytest.mark.parametrize(("percentage", "meta"), [(101, {}), (None, {"viewOffset": 102, "duration": 100})])
def test_invalid_percentage_cannot_promote_a_movie(percentage, meta):
    plugin, data = _plugin()
    existing = {"k": "456:M", "p": 40}
    data["pb"] = [dict(existing)]
    event = WebhookEventInfo(channel="plex", event="media.stop", item_type="MOV", item_name="Movie",
                             media_source=MediaSource.TMDB, media_id="456", percentage=percentage,
                             json_object={"Metadata": meta})
    plugin.on_webhook(SimpleNamespace(event_data=event))
    assert data["pb"] == [existing]


@pytest.mark.parametrize("channel", ["jellyfin", "plex", "emby"])
def test_episode_only_identifier_never_authorizes_playback_for_another_show(channel):
    """宿主未提供父剧身份时，单集的编号或文件名不能当作剧的编号。"""
    plugin, data = _plugin()
    data["pb"] = [{"k": "456:S01E02", "p": 10}]
    plugin.save_data = Mock()
    event = WebhookEventInfo(channel=channel, event="media.scrobble" if channel == "plex" else "playback.stop",
                             media_type="Episode", season_id="1", episode_id="2", item_name="Show",
                             percentage=98, item_path="/tv/Show/S01E02 [tmdbid=456].mkv",
                             json_object={"Metadata": {"Guid": [{"id": "tmdb://456"}]}} if channel == "plex" else {})
    if channel == "jellyfin":
        event.media_source, event.media_id = MediaSource.TMDB, "456"
        event.json_object = {"Provider_tmdb": "456", "ItemType": "Episode"}
    plugin.on_webhook(SimpleNamespace(event_data=event))
    plugin.save_data.assert_not_called()
    assert data["pb"] == [{"k": "456:S01E02", "p": 10}]


@pytest.mark.parametrize("bad", [101, "Infinity", True])
def test_out_of_range_snapshot_cannot_authorize_deletion(bad):
    from app.plugins.spacecleaner.cleaning import CleaningPlanner

    item = dict(id=1, tmdbid=123, title="Fixture", type="电影", seasons="", episodes="",
                download_hash="", src="/download/Movie.mkv", dest="/library/Movie.mkv")
    units, _ = CleaningPlanner.candidates(
        [item], [{"k": "123:M", "p": bad}], threshold=1, downloaders=[],
        delete_other_versions=False, by_record=False,
    )
    assert units == []
