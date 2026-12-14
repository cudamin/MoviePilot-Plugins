"""模型目录导入、快照身份与写入副作用。"""

import hashlib
import threading

import pytest

from .test_plugin import PLUGIN_ID, llm, profile
from .test_plugin import plugin as plugin


def test_endpoint_and_fingerprint_keep_legacy_protocol_and_distinct_credentials(plugin):
    p, _, _ = plugin
    legacy = llm(model=" gpt-a ", key=" test-key ", preset=" custom ")
    del legacy["LLM_API_PROTOCOL"]
    digest = hashlib.sha256(b"test-key").hexdigest()[:16]
    assert p._fingerprint(legacy) == f"openai|gpt-a|https://a.example/v1|auto|custom|{digest}"
    assert p._same_endpoint(legacy, llm(preset="custom", key=""))
    assert not p._same_endpoint(legacy, llm(preset="custom", key="different"))
    assert not p._same_endpoint(legacy, llm(preset="other", key=""))


def test_global_update_rolls_back_successful_fields_before_touching_profiles(plugin):
    p, store, settings = plugin
    p._save_profiles([profile()])
    p._g_thinking_level, p._g_use_proxy = "high", False
    settings.locked.add("LLM_USE_PROXY")
    with pytest.raises(RuntimeError, match="全局参数写入失败：LLM_USE_PROXY"):
        p._apply_global_options()
    assert len(settings.writes) == 2
    assert "LLM_USE_PROXY" not in settings.writes[-1]
    assert settings.LLM_THINKING_LEVEL == "off"
    assert p._load_profiles() == [profile()]
    assert (PLUGIN_ID, "runtime") not in store.data


def test_whitelist_keeps_order_and_protocol_hints_over_filter_and_limit(plugin):
    p, _, _ = plugin
    p._whitelist = p._parse_list("CLaude、gpt-b\ngpt-a|gpt-a；missing")
    p._discover_smart_match = False
    p._discover_filter, p._discover_limit = "exclude-everything", 1
    directory = {"ok": True, "models": [{"id": name} for name in ("gpt-a", "gpt-b", "claude")]}
    result = {"providers": {"openai": directory, "anthropic": directory, "deepseek": {"ok": False}}}
    assert p.whitelist_status(result) == {"hit": ["CLaude", "gpt-b", "gpt-a"], "miss": ["missing"]}
    assert p._import_discovered(api_key="test-key", discovery=result) == (
        "已导入 3 个模板，跳过 0 个已存在（按白名单），白名单未探测到：missing")
    models = [p._profile_llm(item) for item in p._load_profiles()]
    assert [(m["LLM_PROVIDER"], m["LLM_MODEL"]) for m in models] == [
        ("anthropic", "claude"), ("openai", "gpt-b"), ("openai", "gpt-a")]


@pytest.mark.parametrize("provider_filter", ["", "anthropic"])
def test_plain_import_keeps_catalog_order_last_metadata_and_matching_providers(plugin, provider_filter):
    p, _, _ = plugin
    p._discover_filter, p._discover_smart_match = "^GPT", False
    directory = {"ok": True, "models": [
        {"id": "gpt-b"}, {"id": "skip"}, {"id": "gpt-a"}, {"id": "gpt-b", "context_tokens_k": 42}]}
    result = {"providers": {"openai": directory, "anthropic": directory, "deepseek": {"ok": False}}}
    p._import_discovered(provider_filter, "test-key", result)
    providers = [provider_filter] if provider_filter else ["openai", "anthropic"]
    models = [p._profile_llm(item) for item in p._load_profiles()]
    assert [(m["LLM_MODEL"], m["LLM_PROVIDER"], m["LLM_MAX_CONTEXT_TOKENS"]) for m in models] == [
        (name, provider, context) for name, context in [("gpt-b", 42), ("gpt-a", 128)] for provider in providers]


@pytest.mark.parametrize("include", [True, False])
def test_single_and_batch_share_duplicate_rules_and_count_only_new_profiles(plugin, include):
    p, store, settings = plugin
    p._include_credentials, p._discover_limit = include, 1
    p._apply_global, p._g_api_protocol = True, "responses"
    p._discover_api_key = "test-key"
    settings.LLM_TEMPERATURE = 0
    models = [{"id": name} for name in ("first", "second", "third")]
    p._save_discovery({"api_key": "legacy", "providers": {"openai": {"ok": True, "models": models}}})
    name = "first · OpenAI 兼容 · a.example"
    assert p._add_model_profile("openai", "first") == f"已添加模板 [{name}]"
    assert "api_key" not in store.data[PLUGIN_ID, "discovery"]
    assert p._import_discovered() == "已导入 1 个模板，跳过 1 个已存在"
    assert p._add_model_profile("openai", "second") == "模板已存在：second · OpenAI 兼容 · a.example"
    first, second = p._load_profiles()
    for item in (first, second):
        snapshot = p._profile_llm(item)
        assert item["source"] == "discover"
        assert snapshot["LLM_API_PROTOCOL"] == "responses"
        assert snapshot["LLM_TEMPERATURE"] == 0
        assert ("LLM_API_KEY" in snapshot) is include
    p._discover_api_key = "other-key"
    expected = f"已添加模板 [{name} #2]" if include else f"模板已存在：{name}"
    assert p._add_model_profile("openai", "first") == expected


def test_duplicate_detection_precedes_snapshot_conversion_and_avoids_writes(plugin):
    p, store, settings = plugin
    p._discover_api_key = "test-key"
    p._save_profiles([profile(name="已有", key="test-key")])
    p._save_discovery({"providers": {"openai": {"ok": True, "models": [{"id": "gpt-a"}]}}})
    settings.LLM_TEMPERATURE = ""
    writes = []
    p.save_data = lambda key, value: writes.append(key)
    assert p._add_model_profile("openai", "gpt-a") == "模板已存在：已有"
    assert p._import_discovered() == "已导入 0 个模板，跳过 1 个已存在"
    assert not writes
    assert (PLUGIN_ID, "runtime") not in store.data


@pytest.mark.parametrize("reload", [True, False])
def test_cancelled_discovery_only_finalizes_its_own_generation(plugin, reload):
    p, store, _ = plugin
    p._discover_auto_import = True
    p._save_discovery({"status": "running"})

    def stop_after_list(*args):
        p._stop_event.set()
        if reload:
            p._generation += 1
            p._save_discovery({"status": "running", "providers": {"new": {}}})
        return True, "ok", [{"id": "old"}]

    p._list_models = stop_after_list
    p._discovery_worker(p._discover_base_url, "test-key", p._generation, p._stop_event)
    result = p._load_discovery()
    if reload:
        assert result == {"status": "running", "providers": {"new": {}}}
    else:
        assert result["status"] == "error" and result["message"] == "任务已停止"
        assert result["finished_at"]
    assert (PLUGIN_ID, "profiles") not in store.data


@pytest.mark.parametrize("interrupt", ["stop", "reload"])
def test_interrupted_auto_import_discards_entire_batch_before_save(plugin, interrupt):
    p, store, _ = plugin
    p._discover_auto_import = True
    p._save_profiles([profile("existing")])
    p._list_models = lambda *_: (True, "ok", [{"id": "first"}, {"id": "last"}])
    before = p._model_snapshot
    next_job = {"status": "running", "providers": {"new": {}}}
    notifications, writes = [], []
    p._notify_safe = lambda *args: notifications.append(args)

    def save(key, data):
        writes.append(key)
        store.save_data(key, data)

    def interrupt_last_model(provider, base_url, api_key, model, **kwargs):
        result = before(provider, base_url, api_key, model, **kwargs)
        if model["id"] == "last":
            if interrupt == "stop":
                p._stop_event.set()
            else:
                # 单独验证代次校验，即使旧事件未置位也不能提交旧目录。
                p._generation += 1
                p._stop_event = threading.Event()
                p._save_discovery(next_job)
        return result

    p.save_data = save
    p._model_snapshot = interrupt_last_model
    p._discovery_worker(p._discover_base_url, "test-key", p._generation, p._stop_event)
    assert "profiles" not in writes and "runtime" not in writes
    assert p._load_profiles() == [profile("existing")]
    assert p._runtime["log"] == [] and not notifications
    result = p._load_discovery()
    if interrupt == "reload":
        assert result == next_job
    else:
        assert result["status"] == "error" and result["message"] == "任务已停止"


def test_discovery_stopped_after_final_write_keeps_results_without_notification(plugin):
    p, _, _ = plugin
    p._list_models = lambda *_: (True, "ok", [{"id": "gpt-a"}])
    notifications = []
    p._notify_safe = lambda *args: notifications.append(args)
    save = p._save_discovery

    def stop_when_done(result):
        save(result)
        if result["status"] == "done":
            p._stop_event.set()

    p._save_discovery = stop_when_done
    p._discovery_worker(p._discover_base_url, "test-key", p._generation, p._stop_event)
    result = p._load_discovery()
    assert result["status"] == "done" and result["finished_at"]
    assert result["providers"]["openai"]["models"] == [{"id": "gpt-a"}]
    assert not notifications
