"""RSS 刷新前读取失败、单项清除和新季查询恢复的回归用例。"""
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.plugins import spacecleaner as plugin_module
from app.sdk.media import MetaInfo

from .test_lifecycle_safety import _plugin as memory_plugin
from .test_rss_safety import _mock_download, rss_plugin  # noqa: F401


def _saved_history():
    return {"rss_seen": ["already-seen"], "rss_washed": {"123:S01E02": "Show"},
            "rss_fail_count": {"retry": 2}}


@pytest.mark.parametrize("failed_key", ["pb", "rss_seen", "rss_washed", "rss_fail_count"])
def test_read_failure_preserves_persisted_history_and_releases_busy(rss_plugin, failed_key):
    """快照尚未同步时，只释放刷新占用，下一轮要能重新读取持久化状态。"""
    plugin, data, _ = rss_plugin
    data.update(_saved_history())
    plugin._rss_seen["stale"] = None
    plugin._rss_urls = "fixture"
    plugin._rss_parse = Mock(return_value=[])
    plugin.save_data = Mock(wraps=plugin.save_data)
    read = plugin.get_data

    def fail_one_read(key):
        if key == failed_key:
            raise OSError("temporary read failure")
        return read(key)

    plugin.get_data = fail_one_read
    plugin._rss_run()
    assert not plugin._rss_busy
    plugin._rss_parse.assert_not_called()
    plugin.save_data.assert_not_called()
    assert data == _saved_history()

    plugin.get_data = read
    plugin._rss_run()
    plugin._rss_parse.assert_called_once_with("fixture")
    assert data == _saved_history()
    assert list(plugin._rss_seen) == ["already-seen"]


@pytest.mark.parametrize("action, cleared", [
    ("rss_ca", {"rss_seen": [], "rss_fail_count": {}}),
    ("rss_wash_clear", {"rss_washed": {}}),
])
@pytest.mark.parametrize("active", [False, True], ids=["no-config", "in-flight"])
def test_clear_only_requested_history_and_preserve_reservations(monkeypatch, action, cleared, active):
    """空配置、已预留和已完成的报文均不得因清除另一类记录而丢失。"""
    plugin, data = memory_plugin()
    data.update(_saved_history())
    plugin.init_plugin({"rss_urls": "fixture"} if active else {})
    monkeypatch.setattr(plugin_module, "settings", SimpleNamespace(API_TOKEN="fixture"))
    if active:
        plugin._rss_begin_refresh()
        assert plugin._rss_reserve("working") and plugin._rss_reserve("done")
        plugin._rss_finish("done", plugin_module.RssOutcome.DEFERRED)
    plugin.save_data = Mock(wraps=plugin.save_data)
    clear = getattr(plugin, action)
    assert clear(apikey="fixture").success
    assert {key: data[key] for key in _saved_history()} == _saved_history()
    assert clear(confirm=1, apikey="fixture").success
    assert {key: data[key] for key in _saved_history()} == {**_saved_history(), **cleared}
    writes = [call.args[0] for call in plugin.save_data.call_args_list if call.args[0].startswith("rss_")]
    assert sorted(writes) == sorted(cleared)
    if active:
        assert not plugin._rss_reserve("working") and not plugin._rss_reserve("done")
        plugin._rss_finish("working", plugin_module.RssOutcome.SUCCESS, wash_key="123:S02E01", title="Show")
        plugin._rss_finalize()
        plugin._rss_save_dedup()
        assert "done" not in data["rss_seen"] and "working" in data["rss_seen"]
        assert data["rss_washed"]["123:S02E01"] == "Show"


def test_clear_invalidates_an_older_in_flight_snapshot(rss_plugin):
    """全量保存中途发生清除时，旧快照不能最后写回已清除的数据。"""
    plugin, data, _ = rss_plugin
    plugin_module.settings.API_TOKEN = "fixture"
    data.update(_saved_history())
    plugin._sync_rss_state_from_data()
    save = plugin.save_data
    entered = False

    def intercept(key, value):
        nonlocal entered
        if key == "rss_seen" and not entered:
            entered = True
            plugin.rss_wash_clear(confirm=1, apikey="fixture")
        save(key, value)

    plugin.save_data = intercept
    plugin._rss_save_dedup()
    assert entered and data["rss_washed"] == {}
    assert data["rss_seen"] == ["already-seen"] and data["rss_fail_count"] == {"retry": 2}


@pytest.mark.parametrize("failure", ["missing", OSError("outage"), None, {"seasons": {}},
                                     {"seasons": [None, {"season_number": "bad"}]}],
                         ids=["module", "outage", "no-reply", "bad-list", "bad-rows"])
def test_new_season_lookup_failure_defers_then_retries_once(rss_plugin, monkeypatch, failure):
    """查季失败推迟当前报文，其他报文可提交，恢复后原报文应只提交一次。"""
    plugin, data, _ = rss_plugin
    plugin._rss_urls = "fixture"
    plugin._rss_rule_group = ""
    plugin._rss_ai_identify = True
    plugin._rss_ai_ask = Mock(return_value="{}")
    data.update(pb=[{"k": "123:S01E02", "p": 98}], rss_fail_count={"new": 1})
    items = [{"title": "Show.S02E01.1080p", "link": "new"},
             {"title": "Show.S01E03.1080p", "link": "current"}]
    plugin._rss_parse = lambda url: deepcopy(items)
    media, _, _ = plugin._rss_id({}, "Show")
    plugin._rss_id = lambda item, title: (media, MetaInfo(title), title)
    new_season = {"seasons": [{"season_number": 2}]}
    query = Mock(side_effect=[new_season] if failure == "missing" else [failure, new_season])
    api = SimpleNamespace(get_info=query)
    plugin._rss_tmdb_api = lambda: None if failure == "missing" else api
    submitted = _mock_download(monkeypatch, iter([("one", None), ("two", None)]))

    plugin._rss_run()
    assert submitted == [items[1]["title"]]
    assert data["rss_seen"] == ["current"] and data["rss_fail_count"] == {"new": 1}
    assert "123" not in plugin._rss_tmdb_seasons
    plugin._rss_ai_ask.assert_not_called()
    plugin._rss_tmdb_api = lambda: api
    plugin._rss_run()
    plugin._rss_run()
    assert submitted == [items[1]["title"], items[0]["title"]]
    assert data["rss_seen"] == ["current", "new"] and data["rss_fail_count"] == {}
    assert data["rss_washed"] == {"123:S01E03": "Show", "123:S02E01": "Show"}


@pytest.mark.parametrize("seasons", [[], [{"season_number": 1}]])
def test_valid_season_list_without_requested_season_still_skips(rss_plugin, seasons):
    """有效空清单和明确不存在的季仍按原规则处理，不发起无休止的重试。"""
    plugin, data, _ = rss_plugin
    plugin._rss_urls = "fixture"
    data["pb"] = [{"k": "123:S01E02", "p": 95}]
    plugin._rss_parse = lambda url: [{"title": "Show.S02E01", "link": "new"}]
    media, _, _ = plugin._rss_id({}, "Show")
    plugin._rss_id = lambda item, title: (media, MetaInfo(title), title)
    query = Mock(return_value={"seasons": seasons})
    plugin._rss_tmdb_api = lambda: SimpleNamespace(get_info=query)
    plugin._rss_dl_add = Mock()
    plugin._rss_run()
    assert data["rss_seen"] == ["new"] and data["rss_fail_count"] == {}
    assert "123" in plugin._rss_tmdb_seasons
    plugin._rss_dl_add.assert_not_called()
    query.assert_called_once()
