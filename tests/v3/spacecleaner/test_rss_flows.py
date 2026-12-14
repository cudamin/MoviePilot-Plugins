"""普通与洗版 RSS 的过滤、识别、提交、通知及异常收尾。"""
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
from app.plugins import spacecleaner as plugin_module
from app.schemas.types import MediaType

from .test_rss_safety import rss_plugin  # noqa: F401


@pytest.mark.parametrize("wash", [False, True])
def test_filter_before_identification_and_choose_earliest_across_sources(rss_plugin, wash):
    plugin, data, _ = rss_plugin
    plugin._rss_wash_mode = wash
    plugin._rss_inc, plugin._rss_exc, plugin._rss_sz = "SHOW", "bad", "1-2"
    plugin._rss_sources = lambda: [("first", False), ("second", True)]
    gib = 1024 ** 3
    items = [
        {"title": "other", "link": "missing"}, {"title": "Show BAD", "link": "bad"},
        {"title": "Show", "link": "small", "size": gib - 1},
        {"title": "Show", "link": "large", "size": 2 * gib + 1},
        {"title": "Show.S01E01", "link": "late", "size": gib, "pubdate": 20},
        {"title": "Show.S01E01", "link": "early", "size": 2 * gib, "pubdate": 10},
        {"title": "Show.S01E01", "link": "unknown"},
    ]
    plugin._rss_parse = lambda url: items[:5] if url == "first" else items[4:]
    plugin._rss_id = Mock(wraps=plugin._rss_id)
    plugin._rss_id_anibt = Mock(return_value=(None, None, ""))
    plugin._rss_rule_pass = Mock(return_value=True)
    plugin._rss_dl_add = Mock(return_value=True)
    plugin._rss_add_direct = Mock(return_value=True)
    plugin._rss_run()
    assert set(data["rss_seen"]) == {item["link"] for item in items}
    assert plugin._rss_id.call_count == (3 if wash else 0)
    assert plugin._rss_id_anibt.call_count == (2 if wash else 0)
    assert plugin._rss_rule_pass.call_count == 3
    assert [c.args[0] for c in plugin._rss_dl_add.call_args_list] == ([items[5]] if wash else [])
    assert [c.args[0] for c in plugin._rss_add_direct.call_args_list] == ([] if wash else items[4:])


@pytest.mark.parametrize("wash", [False, True])
def test_submit_failure_then_success_keeps_mode_specific_messages(rss_plugin, wash):
    plugin, data, _ = rss_plugin
    plugin._rss_wash_mode = wash
    plugin._rss_ntf = True
    plugin._rss_sources = lambda: [("feed", False)]
    title = "Show.S01E01.1080p"
    plugin._rss_parse = lambda url: [{"title": title, "link": "item", "size": 1024 ** 3}]
    plugin._rss_rule_group = ""
    plugin._rss_dl_add = plugin._rss_add_direct = Mock(side_effect=[False, True])
    plugin.post_message = Mock()
    plugin._rss_log = Mock()
    plugin._rss_run()
    assert data["rss_fail_count"] == {"item": 1}
    detail = "推送下载器失败" if wash else "添加下载器失败"
    assert call("下载失败", title, detail + "，下一轮重试") in plugin._rss_log.call_args_list
    plugin._rss_run()
    name = "Show S01E01" if wash else title
    assert plugin.post_message.call_args_list == [
        call(title="SC-RSS 添加失败", text=f"名称: {name}"),
        call(title="SC-RSS 已添加下载", text=f"类别: {MediaType.TV.value}\n质量: 1080p\n大小: 1.00 GB\n名称: {name}"),
    ]
    assert data["rss_fail_count"] == {} and data["rss_seen"] == ["item"]


@pytest.mark.parametrize("wash", [False, True])
def test_standalone_error_releases_reservations_and_preserves_completed_work(rss_plugin, wash):
    plugin, data, _ = rss_plugin
    items = [{"title": "Show.S01E01", "link": link} for link in ("one", "two")]
    plugin._rss_parse = lambda url: items
    plugin._rss_rule_pass = Mock(side_effect=[True, RuntimeError("offline"), True, True])
    submit = plugin._rss_add_direct = plugin._rss_dl_add = Mock(return_value=True)
    run = plugin._rss_run_dedup if wash else plugin._rss_proc
    source = [("feed", False)] if wash else "feed"
    with pytest.raises(RuntimeError, match="offline"):
        run(source)
    assert data["rss_seen"] == ([] if wash else ["one"])
    assert not plugin._make_rss_state().reserved
    run(source)
    assert set(data["rss_seen"]) == {"one", "two"}
    assert submit.call_count == (1 if wash else 2)


@pytest.mark.parametrize("case", ["season", "gap", "episode", "no_id", "no_match"])
def test_ai_correction_uses_new_episode_before_washing(rss_plugin, case):
    plugin, data, _ = rss_plugin
    plugin._rss_ai_identify = True
    plugin._pb = [{"k": "123:S01E01", "p": 100}]
    plugin._rss_parse = lambda url: [{"title": "Show", "link": "item"}]
    media, meta, name = plugin._rss_id({}, "Show")
    meta.begin_episode = 2
    original = SimpleNamespace(title="Show", tmdb_id=None if case == "no_id" else 123, type=MediaType.TV)
    parsed = SimpleNamespace(begin_season=3 if case == "season" else 1,
                             begin_episode={"gap": 13, "episode": None}.get(case, 2))
    missing = (None, None, "")
    plugin._rss_id = Mock(return_value=missing if case == "no_match" else (original, parsed, name))
    plugin._rss_tmdb_season_exists = Mock(return_value=False)
    plugin._rss_anibt_fallback = Mock(return_value=missing)
    plugin._rss_ai_fallback = Mock(return_value=(media, meta, name))
    plugin._rss_rule_group = ""
    plugin._rss_dl_add = Mock(return_value=True)
    plugin._rss_run_dedup([("feed", False)])
    assert plugin._rss_anibt_fallback.called == (case in ("no_id", "no_match"))
    plugin._rss_ai_fallback.assert_called_once()
    assert plugin._rss_dl_add.call_args.args[1:] == (media, meta)
    assert data["rss_washed"] == {"123:S01E02": "Show"}


def test_proxy_submission_falls_back_once_and_renames_only_success(rss_plugin, monkeypatch):
    plugin, _, _ = rss_plugin
    plugin._rss_proxy_retry = True
    monkeypatch.setattr(plugin_module.settings, "PROXY", {"https": "http://mock-proxy"})
    plugin._rss_http_torrent = Mock(return_value=(b"content", ""))
    plugin._rss_schedule_rename = Mock()
    submit = Mock(side_effect=[(None, "timeout"), "hash"])
    monkeypatch.setattr(plugin_module, "DownloadChain", lambda: SimpleNamespace(download_single=submit))
    item = {"title": "Show", "link": "https://fixture.invalid/torrent"}
    media, meta, _ = plugin._rss_id(item, "Show")
    assert plugin._rss_dl_add(item, media, meta, rule_checked=True)
    assert [c.kwargs["torrent_content"] for c in submit.call_args_list] == [b"content", None]
    plugin._rss_schedule_rename.assert_called_once_with("hash", media, meta, "Show")


@pytest.mark.parametrize("reply, ok, rename", [
    ((True, [None, 42, 43]), True, True), ((False, [42]), False, False),
    ("hash", True, False), (False, False, False), ((True,), True, False),
])
def test_direct_magnet_uses_first_active_service_and_only_known_ids(rss_plugin, monkeypatch, reply, ok, rename):
    plugin, _, _ = rss_plugin
    plugin._rss_rule_pass = Mock(return_value=True)
    plugin._rss_schedule_rename = Mock()
    downloader = Mock()
    downloader.is_inactive.return_value = False
    downloader.add_torrent.return_value = reply
    inactive = Mock()
    inactive.is_inactive.return_value = True
    services = {name: SimpleNamespace(config=SimpleNamespace(enabled=True), instance=instance)
                for name, instance in [("offline", inactive), ("available", downloader)]}
    monkeypatch.setattr(plugin_module, "DownloaderHelper", lambda: SimpleNamespace(get_services=lambda: services))
    item = {"title": "Show", "link": "magnet:test"}
    assert plugin._rss_add_direct(item) is ok
    plugin._rss_rule_pass.assert_called_once_with(item)
    inactive.add_torrent.assert_not_called()
    downloader.add_torrent.assert_called_once_with(content="magnet:test", download_dir=None)
    assert plugin._rss_schedule_rename.call_args_list == ([call("42", orig_name="Show")] if rename else [])
