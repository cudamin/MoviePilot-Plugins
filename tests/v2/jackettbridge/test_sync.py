"""V2 同步回归。保留真实请求解析和发布顺序，隔离站点、配置和网络。"""

import copy
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

import jackettbridge as module
from .test_regressions import _response


@pytest.fixture
def runtime(monkeypatch):
    data, config, sites = {}, {}, {}

    class Site(SimpleNamespace):
        @staticmethod
        def get_by_domain(db, domain):
            return sites.get(domain)

        @staticmethod
        def list_order_by_pri(db):
            return list(sites.values())

        def create(self, db):
            self.id = len(sites) + 1
            sites[self.domain] = self

        def update(self, db, changes):
            vars(self).update(changes)

        @staticmethod
        def delete(db, site_id):
            domain = next(key for key, site in sites.items() if site.id == site_id)
            del sites[domain]

    monkeypatch.setattr(module, "Site", Site)
    monkeypatch.setattr(module, "SitesHelper", Mock)
    monkeypatch.setattr(module._PluginBase, "__init__", lambda self: None)
    plugin = module.JackettBridge()
    plugin.eventmanager = Mock()
    plugin.get_data = lambda key: copy.deepcopy(data.get(key))
    plugin.save_data = lambda key, value: data.__setitem__(key, copy.deepcopy(value))
    plugin.get_config = lambda: dict(config)
    plugin.update_config = lambda value: config.update(value)
    # 初始化时同步执行，只有跨代测试显式使用一个工作线程。
    plugin._JackettBridge__start_sync_thread = lambda **kwargs: plugin.sync_indexers(**kwargs)
    config.update(enabled=True, host="https://old.invalid", api_key="placeholder")
    response = _response('<indexers><indexer id="a"/><indexer id="b"/></indexers>')
    monkeypatch.setattr(requests, "request", lambda *a, **kw: response)
    plugin.init_plugin(dict(config))
    assert set(sites) == {"jackett-a.extend", "jackett-b.extend"}
    return plugin, data, config, sites


@pytest.mark.parametrize("response", [
    '<indexers><indexer id="a"/><indexer/></indexers>',
    '<indexers><indexer id=" "/></indexers>',
    '<indexers><error/></indexers>',
    '[{"name": "a"}]',
    '[{"id": "a"}, null]',
])
def test_incomplete_directory_preserves_sites(runtime, monkeypatch, response):
    plugin, data, _, sites = runtime
    before = copy.deepcopy(data)
    monkeypatch.setattr(requests, "request", lambda *a, **kw: _response(response))
    plugin.sync_indexers()
    assert set(sites) == {"jackett-a.extend", "jackett-b.extend"}
    assert data == before


@pytest.mark.parametrize("action", ["stop", "disable", "reconfigure"])
def test_late_sync_cannot_publish(runtime, monkeypatch, action):
    plugin, data, config, sites = runtime
    entered, release = threading.Event(), threading.Event()

    def fetch(instance):
        if instance._host == "https://new.invalid":
            return [instance._JackettBridge__build_indexer("new", "New")]
        entered.set()
        assert release.wait(5)
        return [instance._JackettBridge__build_indexer("stale", "Stale")]

    monkeypatch.setattr(module.JackettBridge, "get_indexers", fetch)
    with ThreadPoolExecutor(max_workers=1) as executor:
        worker = executor.submit(plugin.sync_indexers)
        try:
            assert entered.wait(2)
            if action == "stop":
                plugin.stop_service()
            else:
                config.update(enabled=action == "reconfigure", host="https://new.invalid")
                plugin.init_plugin(dict(config))
            before = copy.deepcopy(data)
        finally:
            release.set()
        worker.result(timeout=2)
    assert "jackett-stale.extend" not in sites
    assert data == before
    if action == "reconfigure":
        assert "jackett-new.extend" in sites


@pytest.mark.parametrize("changed", [
    {"host": "https://new.invalid"}, {"selected_indexers": ["a"]},
    {"api_key": "new"}, {"result_num": 42}, {},
])
def test_restore_only_for_matching_config(runtime, monkeypatch, changed):
    plugin, _, config, sites = runtime
    request = Mock(return_value=_response('<indexers><indexer id="a"/><indexer id="b"/></indexers>'))
    monkeypatch.setattr(requests, "request", request)
    config.update(changed)
    plugin.init_plugin(dict(config))
    assert request.call_count == int(bool(changed))
    rss = sites["jackett-a.extend"].rss
    assert rss.startswith(config["host"] + "/")
    assert "apikey=" + config["api_key"] in rss
    assert f"limit={config.get('result_num', 100)}" in rss
    assert ("jackett-b.extend" in sites) == ("selected_indexers" not in changed)


def test_sync_preserves_user_settings(runtime):
    plugin, _, _, sites = runtime
    site = sites["jackett-a.extend"]
    site.is_active, site.pri, site.proxy, site.render, site.timeout = False, 8, 1, 1, 23
    site.note = {"custom": "keep", "indexer_id": "wrong"}
    site.rss = "outdated"
    plugin.sync_indexers()
    assert (site.is_active, site.pri, site.proxy, site.render, site.timeout) == (False, 8, 1, 1, 23)
    assert site.note["custom"] == "keep" and site.note["indexer_id"] == "a"
    assert site.rss.startswith("https://old.invalid/")


def test_background_sync_does_not_rewrite_config(runtime):
    plugin, _, config, _ = runtime
    config.update(enabled=False, host="https://new.invalid", custom=1)
    saved = dict(config)
    plugin.sync_indexers()
    assert config == saved


def test_failed_sync_cannot_query_deselected_site(runtime, monkeypatch):
    plugin, _, config, sites = runtime
    stale = vars(sites["jackett-b.extend"])
    monkeypatch.setattr(module.JackettBridge, "get_indexers", lambda self: None)
    plugin.init_plugin({**config, "selected_indexers": ["missing"]})
    request = Mock(return_value=None)
    monkeypatch.setattr(requests, "request", request)
    plugin.search_torrents(site=stale)
    request.assert_not_called()
    assert plugin._indexers == []


def test_queued_sync_cannot_restart_after_disable(runtime, monkeypatch):
    """后台任务已创建、尚未执行时停用，随后才被调度也不能请求或写入。"""
    plugin, data, config, sites = runtime
    queued = []
    del plugin._JackettBridge__start_sync_thread

    class QueuedThread:
        def __init__(self, target, kwargs, **options):
            self.run = lambda: target(**kwargs)

        def start(self):
            queued.append(self.run)

        def is_alive(self):
            return False

    with monkeypatch.context() as patch:
        patch.setattr(module.threading, "Thread", QueuedThread)
        assert plugin.api_sync()["code"] == 0
    assert len(queued) == 1
    plugin.init_plugin({**config, "enabled": False})
    before = copy.deepcopy(data)
    request = Mock(return_value=_response("<indexers/>"))
    monkeypatch.setattr(requests, "request", request)
    queued[0]()
    request.assert_not_called()
    assert data == before
    assert len(sites) == 2


def test_scheduled_sync_stops_with_its_configuration(runtime, monkeypatch):
    plugin, data, config, sites = runtime
    job = plugin.get_service()[0]
    plugin.init_plugin({**config, "enabled": False})
    before = copy.deepcopy(data)
    request = Mock(return_value=_response("<indexers/>"))
    monkeypatch.setattr(requests, "request", request)
    job["func"](**job.get("func_kwargs", {}))
    request.assert_not_called()
    assert data == before
    assert len(sites) == 2
