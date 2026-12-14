"""表单、详情页及仪表盘共享状态，但保留各自的显示约定。"""

from copy import deepcopy
from unittest.mock import Mock

import pytest

from .test_mode_views import set_modes
from .test_plugin import PLUGIN_ID, profile
from .test_plugin import plugin as plugin
from .test_views import actions, nodes, visible_text


@pytest.mark.parametrize("active, view, expected", [
    ("unknown", "stack", "当前生效：直连 · 正在查看：聚合"),
    ("route", "unknown", "当前生效：路由 · 正在查看：路由"),
    (None, None, "当前生效：直连 · 正在查看：直连"),
])
def test_invalid_modes_fall_back_consistently(plugin, monkeypatch, active, view, expected):
    p, _, settings = plugin
    status = {"active": active, "view": view}
    monkeypatch.setattr(p, "_mode_status", lambda: status)
    form, _ = p.get_form()
    page = p.get_page()
    assert expected in visible_text(form)
    tabs = [node for node, _ in actions(page, "mode_view")]
    current = next(tab for tab in tabs if "is-current" in tab["props"]["class"])
    selected = next(tab for tab in tabs if tab["props"]["aria-pressed"])
    assert f"当前生效：{current['content'][1]['text']} · 正在查看：{selected['content'][1]['text']}" == expected
    assert status == {"active": active, "view": view}
    assert not settings.writes


@pytest.mark.parametrize("done, total, percent", [(1, 3, 33), (2, 0, 200), (-1, 2, -50)])
def test_parallel_progress_and_refresh(plugin, done, total, percent):
    p, store, _ = plugin
    store.data[PLUGIN_ID, "profiles"] = [profile(key="sample-key")]
    store.data[PLUGIN_ID, "discovery"] = {
        "status": "running", "providers": {"openai": {"models": [{"id": "model"}]}},
    }
    p._discover_providers = ["openai", "anthropic"]
    p._runtime["probe_all"] = {"status": "running", "done": done, "total": total, "current": "sample-key"}
    snapshot = deepcopy(store.data)
    page = p.get_page()
    _, options, dashboard = p.get_dashboard()

    def bars(tree):
        return [(n["props"]["model-value"], n["props"]["height"], n["props"]["color"])
                for n in nodes(tree) if n["component"] == "VProgressLinear"]

    assert bars(page) == [(min(100, max(0, percent)), 4, "primary"), (50, 4, "primary")]
    assert bars(dashboard) == [(percent, 6, "info"), (50, 6, "success")]
    assert options["refresh"] == 5
    assert "sample-key" not in visible_text(dashboard)
    assert "刷新进度" in visible_text(page)
    imports = actions(page, "import_discovered")
    assert len(imports) == 2 and all(node["props"]["disabled"] for node, _ in imports)
    assert store.data == snapshot

    p._runtime["probe_all"] = {"finished_at": "12:00", "ok": 1, "fail": 2}
    store.data[PLUGIN_ID, "discovery"]["status"] = "done"
    _, options, dashboard = p.get_dashboard()
    assert options["refresh"] == 30
    assert not bars(dashboard) and not bars(p.get_page())
    assert "上次全量探活 12:00：正常 1 个，失败 2 个" in visible_text(dashboard)


def test_progress_and_import_buttons_share_one_discovery_snapshot(plugin, monkeypatch):
    p, _, _ = plugin
    states = iter(["running", "done"])

    def read_discovery():
        return {"status": next(states), "providers": {"openai": {"models": [{"id": "m1"}]}}}

    monkeypatch.setattr(p, "_load_discovery", read_discovery)
    for running in (True, False):
        page = p.get_page()
        assert ("正在发现端点模型" in visible_text(page)) is running
        assert [button["props"]["disabled"] for button, _ in actions(page, "import_discovered")] == [running, running]


def test_reuse_provider_and_health_reads_for_one_render_only(plugin, monkeypatch):
    p, store, _ = plugin
    set_modes(plugin, monkeypatch, active="route", view="route")
    p._auto_failover = True
    store.data[PLUGIN_ID, "discovery"] = {"providers": {"openai": {"models": [{"id": "sample-model"}]}}}
    label = Mock()
    health = Mock(wraps=p._health_label)
    sanitize = Mock(wraps=p._sanitize)
    monkeypatch.setattr(p, "_provider_label", label)
    monkeypatch.setattr(p, "_health_label", health)
    monkeypatch.setattr(p, "_sanitize", sanitize)
    for iteration in (1, 2):
        label.return_value = f"供应商名称 {iteration}"
        page = p.get_page()
        assert visible_text(page).count(label.return_value) == 4
        assert label.call_count == iteration
        assert health.call_count == 3 * iteration
        assert sum(call.args == ("sample-model",) for call in sanitize.call_args_list) == iteration
