"""统一模型目录、批量操作和错误路径。"""

from copy import deepcopy
from threading import Event

import pytest

from .test_plugin import plugin as plugin
from .test_plugin import profile


@pytest.fixture
def catalog(plugin):
    p, _, _ = plugin
    p._discover_api_key = "catalog-fixture"
    p._save_profiles([profile("a", "A", model="alpha"), profile("b", "B", model="beta")])
    p._save_discovery({
        "status": "done", "base_url": p._discover_base_url, "started_at": "first",
        "providers": {"openai": {"ok": True, "models": [{"id": "gamma"}, {"id": "delta"}]}}
    })
    return p


def _choices(p):
    return [item["value"] for item in p._catalog_items()]


def test_search_items_include_entire_directory_and_redact(catalog):
    p = catalog
    data = p._load_discovery()
    data["providers"]["openai"]["models"] += [{"id": f"sample-{i}"} for i in range(250)]
    data["providers"]["anthropic"] = {"ok": True, "models": [{"id": "gamma", "name": "catalog-fixture"}]}
    data["providers"]["deepseek"] = {"ok": False, "models": [{"id": "hidden"}]}
    p._save_discovery(data)
    p._save_profiles([profile(name="sample sk-a test-token")])
    items = p._catalog_items()
    assert len(items) == len(set(_choices(p))) == 254
    assert all(set(item) == {"title", "value"} for item in items)
    assert "sample-249" in str(items) and "Anthropic" in str(items)
    assert not any(key in str(items) for key in ("sk-a", "test-token", "catalog-fixture", "a.example", "hidden"))


def test_favorites_template_and_discovered_preserve_queue_order(catalog):
    p = catalog
    a, b, g, d = _choices(p)
    assert "收藏 2 项" in p._catalog_batch("favorite", [d, b, b])
    assert _choices(p) == [b, d, a, g]
    assert all(item["title"].startswith("★") for item in p._catalog_items()[:2])
    assert p._favorite_ids() == {"b"}
    assert "收藏 0 项" in p._catalog_batch("favorite", [d, b])
    assert "取消收藏" in p._toggle_favorite("b")
    assert "不存在" in p._toggle_favorite("gone")
    assert "已收藏" in p._toggle_favorite("a")
    assert p._favorite_ids() == {"a"}
    assert [q["id"] for q in p._load_profiles()] == ["a", "b"]
    assert "取消收藏 2 项" in p._catalog_batch("unfavorite", [a, d])
    assert _choices(p) == [a, b, g, d]


def test_favorite_rollback_on_store_failure(catalog):
    p = catalog
    a, _, g, _ = _choices(p)
    def fail(_):
        raise RuntimeError("test failure")
    p._save_profiles = fail
    with pytest.raises(RuntimeError):
        p._catalog_batch("favorite", [a, g])
    assert not p._directory_stars() and not p._favorite_ids()


def test_refresh_same_provider_different_url_rejects_stale_actions(catalog):
    p = catalog
    a, _, g, _ = _choices(p)
    p._catalog_batch("favorite", [g])
    data = p._load_discovery()
    data["base_url"] = "https://other.example/v1"
    p._save_discovery(data)
    assert g not in _choices(p)
    assert "★" not in str(p._catalog_items())
    assert "目录已变化" in p._catalog_batch("favorite", [a, g])
    assert "目录已变化" in p._catalog_batch("apply", [g])
    assert "密钥已失效" in p._catalog_batch("add", _choices(p)[2:])
    assert len(p._load_profiles()) == 2 and not p._favorite_ids() and not p._settings.writes


def test_stale_template_and_new_discovery_round_rejected(catalog):
    p = catalog
    a, _, g, _ = _choices(p)
    p._save_profiles([profile("a", model="other")])
    data = p._load_discovery()
    data["started_at"] = "second"
    p._save_discovery(data)
    assert "目录已变化" in p._catalog_batch("delete", [a], True)
    assert "目录已变化" in p._catalog_batch("add", [g])
    assert len(p._load_profiles()) == 1


def test_create_favorite_then_apply_preserves_credentials_and_deduplicates(catalog):
    p = catalog
    a, _, g, d = _choices(p)
    p._catalog_batch("favorite", [g])
    assert "已切换" in p._catalog_batch("apply", g)
    assert p._settings.LLM_MODEL == "gamma" and p._settings.LLM_API_KEY == "catalog-fixture"
    assert p._load_profiles()[-1]["favorite"] is True
    assert "已切换" in p._catalog_batch("apply", [g])
    assert "已添加 1 个模板，跳过 1" in p._catalog_batch("add", [d, g, g])
    assert len(p._load_profiles()) == 4
    first = p._catalog_items()[0]["title"]
    assert first.startswith("★ 模板 · gamma · ") and first.count("gamma") == first.count("OpenAI") == 1
    assert "已切换" in p._catalog_batch("apply", [a]) and p._settings.LLM_MODEL == "alpha"


@pytest.mark.parametrize("mode", ["direct", "route"])
def test_refuse_unusable_discovery_before_saving_it(catalog, mode):
    p = catalog
    p._include_credentials = False
    p._mode_state().update(active=mode)
    before = p._load_profiles()
    model = _choices(p)[2]
    assert "API Key" in p._catalog_batch("apply", model)
    assert p._load_profiles() == before and not p._settings.writes
    assert "已添加 1" in p._catalog_batch("add", model)
    assert "LLM_API_KEY" not in p._profile_llm(p._load_profiles()[-1])


def test_apply_discovery_does_not_reuse_unrelated_account(catalog):
    p = catalog
    p._settings.LLM_BASE_URL = p._discover_base_url
    p._save_profiles([profile("a", "A", model="gamma", key="")])
    model = _choices(p)[1]
    assert "API Key" in p._catalog_batch("apply", model)
    assert not p._settings.writes
    p._settings.LLM_API_KEY = p._discover_api_key
    assert "已切换" in p._catalog_batch("apply", model)
    assert p._mode_state()["direct_id"] == "a"


def test_discovery_prefers_exact_key_and_refuses_ambiguous_matches(catalog):
    p = catalog
    entries = [profile("a", "A", model="gamma", key=""),
               profile("b", "B", model="gamma", key=p._discover_api_key)]
    p._save_profiles(entries)
    model = _choices(p)[2]
    assert "已切换" in p._catalog_batch("apply", model)
    assert p._mode_state()["direct_id"] == "b"
    writes = len(p._settings.writes)
    p._save_profiles(entries + [profile("c", "C", model="gamma", key=p._discover_api_key)])
    assert "多个" in p._catalog_batch("apply", model)
    assert len(p._settings.writes) == writes


@pytest.mark.parametrize("selection", [None, [], "", [None], [{"title": "demo", "value": "a"}]])
def test_reject_invalid_input_without_mutations(catalog, selection):
    p = catalog
    before = deepcopy(p._load_profiles())
    assert "选择模型" in p._catalog_batch("delete", selection, True)
    assert before == p._load_profiles()


def test_operations_reject_mixed_or_multiple_selection(catalog):
    p = catalog
    a, b, g, _ = _choices(p)
    before = p._load_profiles()
    for operation in ("delete", "enqueue", "dequeue", "probe"):
        assert "只支持已存" in p._catalog_batch(operation, [a, g], True)
    assert "只选一项" in p._catalog_batch("apply", [a, b])
    assert "有效" in p._catalog_batch("other", [a])
    assert p._load_profiles() == before and not p._settings.writes


def test_form_batch_saves_once_and_rejects_conflicting_actions(catalog):
    p = catalog
    p._report_install = lambda: None
    a, b, g, _ = _choices(p)
    p.init_plugin({"batch_selection": [a, g], "batch_action": "favorite"})
    config = p.get_config()
    assert "收藏 2 项" in config["last_action_message"]
    assert not any(key.startswith("batch_") for key in config)
    assert p._favorite_ids() == {"a"} and len(p._directory_stars()) == 1
    assert "取消收藏" in p._toggle_favorite("a")
    p.init_plugin(config)
    assert not p._favorite_ids()
    p.init_plugin({"batch_selection": [b], "batch_action": "delete", "batch_confirm": "false"})
    assert "确认" in p.get_config()["last_action_message"]
    p.init_plugin({"batch_selection": [b], "batch_action": "delete", "batch_confirm": True, "action": "save"})
    assert "一次只能执行一个动作" in p.get_config()["last_action_message"]
    assert [item["id"] for item in p._load_profiles()] == ["a", "b"]
    assert not p._settings.writes


def test_queue_revision_changes_once_and_delete_confirm_is_strict(catalog):
    p = catalog
    selected = _choices(p)[:2]
    revision = p.gateway_mode_revision()
    assert "2 个模板移出" in p._catalog_batch("dequeue", selected)
    assert "0 个模板移出" in p._catalog_batch("dequeue", selected)
    assert not any(p._in_failover_queue(q) for q in p._load_profiles())
    assert p.gateway_mode_revision() == revision + 1
    assert "2 个模板加入" in p._catalog_batch("enqueue", selected)
    assert all(p._in_failover_queue(q) for q in p._load_profiles())
    assert "确认" in p._catalog_batch("delete", selected, "false")
    assert "确认" in p._catalog_batch("delete", selected)
    assert "已删除 2" in p._catalog_batch("delete", selected, True)
    assert p._load_profiles() == []


@pytest.mark.parametrize("state", [
    {"active": "direct", "direct_id": "a"},
    {"active": "route", "route_id": "b"},
    {"active": "stack", "selected_model": "ccs-selected/alpha", "stack_keys": {"selected": "a"}},
])
def test_batch_delete_protected_member_rejects_whole_selection(catalog, state):
    p = catalog
    p._mode_state().update(state)
    before = p._load_profiles()
    assert "未删除" in p._catalog_batch("delete", _choices(p)[:2], True)
    assert p._load_profiles() == before


def test_batch_probe_runs_only_selected_templates(catalog):
    p = catalog
    complete, calls = Event(), []
    def probe(llm):
        calls.append(llm["LLM_MODEL"])
        return True, "ok", 5
    save = p._save_runtime
    def track():
        save()
        if p._runtime["probe_all"]["status"] != "running":
            complete.set()
    p._probe, p._save_runtime = probe, track
    assert "已开始" in p._catalog_batch("probe", _choices(p)[:1])
    assert complete.wait(3)
    assert calls == ["alpha"] and p._runtime["probe_all"]["ok"] == 1
    assert [q["health"]["status"] for q in p._load_profiles()] == ["ok", "unknown"]


def test_changed_template_never_probed_and_older_task_cannot_save(catalog):
    p = catalog
    tasks = [("a", "stale fingerprint")]
    calls = []
    p._probe = lambda cfg: (False, str(calls.append(cfg)), 0)
    progress = {"status": "running", "ok": 0, "fail": 0, "done": 0}
    p._runtime["probe_all"] = progress
    assert "进行中" in p._catalog_batch("probe", _choices(p)[:1])
    p._probe_selected_worker(tasks, progress, p._generation - 1, p._stop_event)
    assert progress["status"] == "running"
    p._probe_selected_worker(tasks, progress, p._generation, p._stop_event)
    assert progress["status"] == "done" and progress["fail"] == 1 and not calls


def test_failed_probe_launch_does_not_lock_future_jobs(catalog, monkeypatch):
    p = catalog

    def fail(_):
        raise RuntimeError("thread start failed")

    monkeypatch.setattr("agentconfigprofile.catalog.threading.Thread.start", fail)
    assert "失败" in p._catalog_batch("probe", _choices(p)[:1])
    assert p._runtime["probe_all"]["status"] == "error"
    assert p._load_runtime()["probe_all"]["status"] == "error"


def test_cancelled_probe_releases_its_progress_slot(catalog):
    p = catalog
    progress = {"status": "running", "ok": 0, "fail": 0, "done": 0}
    p._runtime["probe_all"] = progress
    p._stop_event.set()
    p._probe_selected_worker([("a", "unused")], progress, p._generation, p._stop_event)
    assert progress["status"] == "error" and progress["done"] == 0
    assert "停止" in progress["message"]
