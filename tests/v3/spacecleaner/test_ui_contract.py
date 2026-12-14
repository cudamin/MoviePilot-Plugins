"""SpaceCleaner settings and details-page API contracts."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.plugins import spacecleaner as plugin_module

from .test_plugin import _plugin


def _walk(nodes):
    for node in nodes:
        if not isinstance(node, dict):
            continue
        yield node
        yield from _walk(node.get("content") or [])


def test_settings_form_preserves_all_controls_and_defaults(monkeypatch):
    """The three settings tabs keep each control model and component type."""
    monkeypatch.setattr(plugin_module, "DownloaderHelper", lambda: SimpleNamespace(
        get_services=lambda: {"qb": SimpleNamespace(config=SimpleNamespace(enabled=True))}
    ))
    monkeypatch.setattr(plugin_module, "RuleHelper", lambda: SimpleNamespace(
        get_rule_groups=lambda: [SimpleNamespace(name="fixture-rule")]
    ))
    form, defaults = _plugin().get_form()
    assert [tab["text"] for tab in form[0]["content"]] == [
        "空间清理", "AniBT下载与洗版", "种子自动重命名",
    ]

    controls = [(node["component"], node["props"]["model"])
                for node in _walk(form) if node.get("props", {}).get("model")]
    assert controls == [
        ("VTabs", "_active_tab"), ("VWindow", "_active_tab"),
        ("VSwitch", "enabled"), ("VSwitch", "notify"), ("VSwitch", "dry_run"),
        ("VSwitch", "run_now"), ("VTextField", "min_free_percent"),
        ("VTextField", "target_free_percent"), ("VTextField", "delete_count"),
        ("VTextField", "watched_threshold"), ("VCronField", "check_cron"),
        ("VSelect", "clean_downloader"), ("VSwitch", "delete_by_target"),
        ("VSwitch", "delete_other_versions"), ("VSwitch", "delete_by_record"),
        ("VSwitch", "rss_on"), ("VSwitch", "rss_ntf"), ("VSwitch", "rss_once"),
        ("VSwitch", "rss_wash_mode"), ("VSwitch", "rss_anibt_match"),
        ("VSwitch", "rss_ai_identify"), ("VSwitch", "rss_ai_add_words"),
        ("VTextField", "rss_ep_gap"), ("VTextField", "rss_th"),
        ("VTextField", "rss_sz"), ("VCronField", "rss_cron"),
        ("VSelect", "rss_dl"), ("VSelect", "rss_rule_group"),
        ("VTextField", "rss_save_path"), ("VSwitch", "rss_proxy_retry"),
        ("VTextarea", "rss_urls_anibt"), ("VTextarea", "rss_urls"),
        ("VTextField", "rss_inc"), ("VTextField", "rss_exc"),
        ("VSwitch", "rename_on"), ("VSwitch", "rss_rename_listen"),
        ("VSwitch", "rename_listen_native"), ("VSwitch", "rename_once"),
        ("VSwitch", "rename_skip_tagged"), ("VCronField", "rename_cron"),
        ("VSelect", "rename_downloader"), ("VTextField", "rename_tag"),
        ("VTextarea", "rename_format"),
    ]
    fields = {n["props"]["model"]: n["props"] for n in _walk(form) if "model" in n.get("props", {})}
    assert set(defaults) == {*fields, "pb_filter_watched"}
    assert fields["rss_rule_group"]["items"] == [{"title": "fixture-rule", "value": "fixture-rule"}]
    for key in ("clean_downloader", "rss_dl", "rename_downloader"):
        assert fields[key]["items"] == [{"title": "qb", "value": "qb"}]
    assert all(p.get("persistent-hint") for p in fields.values() if "hint" in p)
    assert defaults["_active_tab"] == "clean"
    assert defaults["dry_run"] is False and defaults["delete_other_versions"] is True
    assert defaults["rss_wash_mode"] is False and defaults["rename_skip_tagged"] is True


def test_details_api_keeps_routes_and_methods():
    """Page actions and public endpoints remain registered as GET routes."""
    routes = _plugin().get_api()
    assert [(route["path"], route["endpoint"].__name__) for route in routes] == [
        ("/dry_run", "api_dry_run"), ("/run_now", "api_run_now"),
        ("/delete_history", "api_delete_history"), ("/space_info", "api_space_info"),
        ("/refresh", "page_refresh"), ("/dt_tab", "set_data_tab"),
        ("/notice_clear", "clear_notice"), ("/pb_page", "set_pb_page"),
        ("/pb_size", "set_pb_size"), ("/pb_sort", "set_pb_sort"),
        ("/pb_filter", "set_pb_filter"), ("/pb_filter_toggle", "toggle_pb_filter"),
        ("/pb_search", "set_pb_search"), ("/pb_mark_watched", "pb_mark_watched"),
        ("/pb_mark_all_watched", "pb_mark_all_watched"), ("/pb_toggle_prio", "pb_toggle_prio"),
        ("/del_pb_item", "del_pb_item"), ("/clear_pb", "clear_pb"),
        ("/dh_filter", "set_dh_filter"), ("/dh_clear", "clear_delete_history"),
        ("/quick_clean", "quick_clean"), ("/rss_run_once", "rss_run_once"),
        ("/rss_ca", "rss_ca"), ("/rss_wash_clear", "rss_wash_clear"),
        ("/rename_run_once", "rename_run_once"), ("/cache_clear", "cache_clear"),
        ("/del_cache_item", "del_cache_item"),
    ]
    assert all(route["methods"] == ["GET"] and route["summary"] for route in routes)


@pytest.mark.parametrize("kind", ["success", "negative"])
def test_cache_action_removes_only_matching_keys_in_selected_cache(monkeypatch, kind):
    monkeypatch.setattr(plugin_module, "settings", SimpleNamespace(API_TOKEN="fixture"))
    plugin = _plugin()
    plugin._set_notice = Mock()
    plugin.save_data = Mock()
    keys = ["api_recognize_success_cache", "api_recognize_cache"]
    if kind == "negative":
        keys.reverse()
    rows = [{"key": "one"}, {"key": " one "}, {"key": "two"}]
    for key in keys:
        setattr(plugin, "_" + key, list(rows))
    assert not plugin.del_cache_item("one", kind, "wrong").success
    assert not plugin.del_cache_item("missing", kind, "fixture").success
    plugin.save_data.assert_not_called()
    assert plugin.del_cache_item(" one ", kind, "fixture").success
    plugin.save_data.assert_called_once_with(keys[0], rows[2:])
    assert getattr(plugin, "_" + keys[0]) == rows[2:]
    assert getattr(plugin, "_" + keys[1]) == rows


@pytest.mark.parametrize("kind", ["success", "negative", "all", "invalid"])
def test_cache_clear_scope_and_controls(monkeypatch, kind):
    plugin = _plugin()
    plugin._set_notice = Mock()
    plugin.save_data = Mock()
    plugin._page_api = lambda path, **params: (path, params)
    monkeypatch.setattr(plugin_module, "settings", SimpleNamespace(API_TOKEN="fixture"))
    plugin._api_recognize_success_cache = [{"key": "hit", "title": "Show", "tmdb_id": 123}]
    plugin._api_recognize_cache = [{"key": "miss", "name": "Raw"}]
    blocks = plugin._page_tab_cache({}, plugin._api_recognize_success_cache, plugin._api_recognize_cache)
    assert [n["events"] for n in _walk(blocks) if "events" in n] == [
        ("cache_clear", {"kind": "success"}), ("del_cache_item", {"key": "hit", "kind": "success"}),
        ("cache_clear", {"kind": "negative"}), ("del_cache_item", {"key": "miss", "kind": "negative"}),
    ]
    assert not plugin.cache_clear(kind, "wrong").success
    plugin.save_data.assert_not_called()
    assert plugin.cache_clear(kind, "fixture").success == (kind != "invalid")
    caches = {"success": "api_recognize_success_cache", "negative": "api_recognize_cache"}
    cleared = [name for key, name in caches.items() if kind in (key, "all")]
    assert [call.args for call in plugin.save_data.call_args_list] == [(name, []) for name in cleared]
    for name in caches.values():
        assert bool(getattr(plugin, "_" + name)) == (name not in cleared)


def test_config_round_trip_migration_and_reset(monkeypatch):
    from .test_lifecycle_safety import _plugin as lifecycle_plugin

    plugin, _ = lifecycle_plugin()
    updates = []
    plugin.update_config = updates.append
    plugin.init_plugin({"check_interval": "25", "rss_urls": "https://anibt.net/rss\nother",
                        "clean_downloader": "qb", "rename_downloader": [None, 3, "tr"],
                        "min_free_percent": "0", "target_free_percent": "104", "rss_ep_gap": "0",
                        "rename_tag": "  ", "rename_format": " test ", "rss_inc": " abc ",
                        "rss_rename_listen": True, "watched_threshold": "85.9", "delete_count": "bad"})
    saved, = updates
    monkeypatch.setattr(plugin_module, "DownloaderHelper", Mock(side_effect=RuntimeError))
    monkeypatch.setattr(plugin_module, "RuleHelper", Mock(side_effect=RuntimeError))
    _, defaults = plugin.get_form()
    defaults.pop("_active_tab")
    assert saved == dict(defaults, check_cron="0 */23 * * *", clean_downloader=["qb"],
                         rename_downloader=["3", "tr"], min_free_percent=1, target_free_percent=99,
                         rss_ep_gap=0, rss_urls_anibt="https://anibt.net/rss", rss_urls="other",
                         rename_format="test", rss_inc=" abc ", rss_rename_listen=True, rss_cron="", rename_cron="")
    plugin.init_plugin(None)
    plugin._update_config()
    assert updates[-1] == dict(defaults, notify=False, rss_ntf=False, rss_cron="", rename_cron="")
    assert not plugin.get_state()


def test_schedulers_fallback_and_one_shot_flags(monkeypatch):
    from .test_lifecycle_safety import _plugin as lifecycle_plugin

    plugin, _ = lifecycle_plugin()
    rss, rename = Mock(), Mock()
    monkeypatch.setattr(plugin_module, "BackgroundScheduler", Mock(side_effect=[rss, rename]))
    plugin._start_thread = Mock()
    plugin.update_config = Mock()
    plugin.init_plugin(dict(rss_on=True, rss_cron="invalid", rss_urls="fixture", rss_once=True,
                            rename_on=True, rename_cron="bad", rename_once=True, run_now=True))
    assert [call.args[1] for call in plugin._start_thread.call_args_list] == [
        "SC-RunNow", "SC-RssOnce", "SC-RenameOnce"]
    for job, name, target, cron in [(rss, "SC-RssScheduled", plugin._rss_run, "*/30 * * * *"),
                                    (rename, "SC-RenameScheduled", plugin._rename_run, "0 */12 * * *")]:
        job.start.assert_called_once_with()
        args, kwargs = job.add_job.call_args
        assert args[0] == plugin._start_thread
        assert str(args[1]) == str(plugin_module.CronTrigger.from_crontab(cron))
        assert kwargs == dict(args=(target, name), kwargs={"stop_event": plugin._stop_event})
    saved = plugin.update_config.call_args.args[0]
    assert not any(saved[k] for k in ("run_now", "rss_once", "rename_once"))
    plugin.update_config.assert_called_once()
    rss.shutdown.side_effect = RuntimeError("already stopped")
    assert plugin.stop_service() and plugin.stop_service()
    for job in (rss, rename):
        job.shutdown.assert_called_once_with(wait=False)
    assert plugin._rss_s is plugin._rename_s is None
