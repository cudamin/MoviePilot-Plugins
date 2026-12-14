"""种子识别缓存与 RSS 多候选重命名链路回归。"""

from __future__ import annotations

import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.plugins import spacecleaner as plugin_module

from .test_plugin import _plugin


def _recognition(plugin, monkeypatch):
    """隔离媒体解析和所有外部识别边界，只保留缓存/分支逻辑。"""
    monkeypatch.setattr(
        plugin_module, "MetaInfo",
        lambda title, subtitle="": SimpleNamespace(
            name=title, title=title, begin_episode=None, type=None,
        ),
    )
    plugin._api_recognize_cache_key = lambda meta: meta.name
    plugin._get_api_success_cache_media = lambda key, meta: None
    plugin._get_tmdb_local_cache_media = lambda meta: None
    plugin._complete_media_by_tmdbid = lambda meta, media: media
    plugin._rename_log = Mock()
    plugin._rss_log = Mock()
    negative = set()
    plugin._has_api_negative_cache = lambda key: key in negative
    plugin._save_api_negative_cache = lambda key, name: negative.add(key)
    calls = []
    plugin.chain = SimpleNamespace(modulemanager=SimpleNamespace(
        get_running_module=lambda name: SimpleNamespace(
            recognize_media=lambda **kwargs: calls.append(kwargs) or None,
        ),
    ))
    return negative, calls


def test_native_listener_failure_does_not_write_negative_cache(monkeypatch):
    """本地监听只读缓存，不污染独立负缓存；批量重命名仍可记失败。"""
    plugin = _plugin()
    negative, calls = _recognition(plugin, monkeypatch)

    media, meta = plugin._recognize_media_by_name("Show S01E02", write_cache=False)
    assert media is None
    assert meta.name == "Show S01E02"
    assert negative == set()
    assert calls == [{"meta": meta, "cache": False}]

    plugin._recognize_media_by_name("Show S01E02")
    assert negative == {"Show S01E02"}
    plugin._recognize_media_by_name("Show S01E02")
    assert len(calls) == 2


def test_rss_candidates_defer_negative_cache_until_all_fail(monkeypatch):
    """RSS 多译名失败只在候选耗尽后写各自负缓存。"""
    plugin = _plugin()
    plugin._stop_event = threading.Event()
    negative, calls = _recognition(plugin, monkeypatch)
    plugin._rss_title_candidates = lambda title: ["title A", "title B"]
    plugin._rss_log_meta = Mock()
    plugin._rss_merge_episode_from_title = lambda meta, title: meta

    media, meta, candidate = plugin._rss_id({"description": "subtitle"}, "raw title")

    assert (media, meta, candidate) == (None, None, "")
    assert negative == {"title A", "title B"}
    assert len(calls) == 2


@pytest.mark.parametrize("source,write_cache,save_count", [
    ("success", False, 0), ("local", False, 0), ("local", True, 1),
    ("api", False, 0), ("api", True, 1),
])
def test_successful_recognition_preserves_cache_write_policy(monkeypatch, source, write_cache, save_count):
    """缓存命中与 API 成功共用识别链，但本地监听仍只读独立缓存。"""
    plugin = _plugin()
    _recognition(plugin, monkeypatch)
    media = SimpleNamespace(tmdb_id=42, title="Show")
    plugin._save_api_success_cache = Mock()
    if source == "success":
        plugin._get_api_success_cache_media = Mock(return_value=media)
    elif source == "local":
        plugin._get_tmdb_local_cache_media = Mock(return_value=media)
    else:
        plugin.chain.modulemanager.get_running_module = lambda name: SimpleNamespace(
            recognize_media=lambda **kwargs: media,
        )

    result, meta = plugin._recognize_media_by_name("Show S01E02", write_cache=write_cache)

    assert result is media and meta.name == "Show S01E02"
    assert plugin._save_api_success_cache.call_count == save_count


def test_rss_successful_alternate_does_not_cache_earlier_failed_candidate(monkeypatch):
    """多译名里一项失败、另一项成功时，不把临时失败写成负缓存。"""
    plugin = _plugin()
    negative, _ = _recognition(plugin, monkeypatch)
    plugin._rss_title_candidates = lambda title: ["first title", "second title"]
    plugin._rss_log_meta = Mock()
    plugin._rss_merge_episode_from_title = lambda meta, title: meta
    media = SimpleNamespace(tmdb_id=42, title="Second Title")
    plugin._save_api_success_cache = Mock()
    recognize = Mock(side_effect=[None, media])
    plugin.chain.modulemanager.get_running_module = lambda name: SimpleNamespace(
        recognize_media=recognize,
    )

    result, meta, candidate = plugin._rss_id({"description": "subtitle"}, "raw title")

    assert recognize.call_count == 2
    assert result is media and meta.name == "second title" and candidate == "second title"
    assert negative == set()


@pytest.mark.parametrize("source", ["host", "jinja", "minimal", "invalid"])
def test_rename_template_fallbacks(monkeypatch, source):
    import sys

    plugin = _plugin()
    plugin._rename_log = Mock()
    handler = Mock()
    handler.get_naming_dict.return_value = {"title": "full/name"}
    handler.get_rename_path.return_value = "from/host"
    if source == "minimal":
        handler.get_naming_dict.side_effect = RuntimeError("no dict")
    elif source != "host":
        handler.get_rename_path.side_effect = RuntimeError("host failed")
    monkeypatch.setitem(sys.modules, "app.modules.filemanager.transhandler", SimpleNamespace(TransHandler=lambda: handler))
    template = "{{" if source == "invalid" else "{{ title }}"
    actual = plugin._render_rename(template, SimpleNamespace(), SimpleNamespace(title="simple/name"), "orig")
    assert actual == {"host": "from host", "jinja": "full name", "minimal": "simple name", "invalid": ""}[source]
    if source == "invalid":
        plugin._rename_log.assert_called_once_with("模板渲染失败", "orig", "host failed")


def test_rename_template_sanitizes_newlines_and_path_separators():
    """模板输出不得将单个种子显示名变成路径或多行字符串。"""
    plugin = _plugin()
    assert plugin._sanitize_torrent_name("Show/Season\\01\n1080p") == "Show Season 01 1080p"


@pytest.mark.parametrize("listener", [False, True])
@pytest.mark.parametrize("result", ["changed", "original", "", "tagged", "stop"])
def test_rename_and_tag_side_effects(monkeypatch, listener, result):
    plugin = _plugin()
    plugin._rename_on = plugin._rename_skip_tagged = True
    plugin._rename_tag = "done"
    plugin._rename_downloader = ["qb"]
    info = {"hash": "id", "name": "original", "tags": "x, done" if result == "tagged" else ""}
    client = Mock()
    client.torrents_info.return_value = [info]
    service = SimpleNamespace(type="qbittorrent", instance=SimpleNamespace(
        qbc=client, is_inactive=lambda: False, get_torrents=lambda: ([info], False)))
    helper = Mock()
    helper.get_services.return_value = {"qb": service}
    monkeypatch.setattr(plugin_module, "DownloaderHelper", lambda: helper)
    plugin._recognize_media_by_name = Mock(return_value=(object(), object()))
    plugin._render_rename = Mock(return_value=result)
    if result == "stop":
        client.torrents_rename.side_effect = lambda **kw: plugin._stop_event.set()
    if listener:
        plugin._rss_rename_after_add("id", write_cache=False)
    else:
        plugin._rename_run()
    helper.get_services.assert_called_once_with(name_filters=["qb"])
    assert plugin._recognize_media_by_name.called == (result != "tagged")
    if listener and result != "tagged":
        plugin._recognize_media_by_name.assert_called_once_with("original", write_cache=False)
    if result in ("changed", "stop"):
        client.torrents_rename.assert_called_once_with(torrent_hash="id", new_torrent_name=result)
    else:
        client.torrents_rename.assert_not_called()
    if result in ("changed", "original") or (listener and not result):
        client.torrents_add_tags.assert_called_once_with(tags="done", torrent_hashes="id")
    else:
        client.torrents_add_tags.assert_not_called()
