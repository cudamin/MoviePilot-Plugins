"""
验证 CC Switch 式模式分离、模型永久身份和代理进入退出的配置边界。
"""

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from . import test_plugin as regression
from .test_plugin import PLUGIN_ID, profile


class FakeGateway:
    """
    只模拟监听就绪和关闭，不创建真实网络服务。
    """

    def __init__(self):
        self.stopped = False

    def start(self):
        return {"base_url": "http://127.0.0.1:21999/v1", "api_key": "gateway-test-token"}

    def stop(self):
        self.stopped = True


@pytest.fixture(name="plugin")
def mode_plugin(monkeypatch):
    """
    复用内存配置，为模式管理提供两个具有独立密钥的供应商。
    """
    p, store, settings = regression.plugin.__wrapped__(monkeypatch)
    store.data[(PLUGIN_ID, "profiles")] = [
        profile("one", name="Alpha", model="model-a", key="key-a"),
        profile("two", name="Beta", model="model-b", base_url="https://b.example/v1", key="key-b"),
    ]
    gateway = FakeGateway()
    p._gateway_factory = lambda: gateway
    return p, store, settings, gateway


def test_mode_tabs_only_change_view(plugin):
    p, _store, settings, _gateway = plugin
    p._set_mode_view("stack")
    assert p._mode_view() == "stack"
    assert p._mode_active() == "direct"
    assert not settings.writes


def test_invalid_mode_is_rejected_before_settings_write(plugin):
    p, _store, settings, _gateway = plugin
    with pytest.raises(ValueError):
        p._activate_mode("bogus")
    assert not settings.writes


def test_route_switch_preserves_direct_config_and_keeps_gateway_contract(plugin):
    p, _store, settings, gateway = plugin
    original = deepcopy(p._current_llm_config())
    p._activate_mode("route")
    contract = {key: getattr(settings, key) for key in original}
    assert settings.LLM_BASE_URL == "http://127.0.0.1:21999/v1"
    assert settings.LLM_API_KEY == "gateway-test-token"
    assert settings.LLM_USE_PROXY is False
    assert settings.LLM_BASE_URL_PRESET == ""
    p._select_route("two")
    assert p._mode_status()["route_id"] == "two"
    assert {key: getattr(settings, key) for key in original} == contract
    assert p.gateway_candidates("model-from-client")[0]["llm"]["LLM_MODEL"] == "model-b"
    p._activate_mode("direct")
    assert p._current_llm_config() == original
    assert gateway.stopped


def test_route_failure_does_not_publish_mode(plugin):
    p, _store, settings, gateway = plugin
    original = deepcopy(p._current_llm_config())
    settings.locked.add("LLM_BASE_URL")
    with pytest.raises(RuntimeError):
        p._activate_mode("route")
    assert p._mode_active() == "direct"
    assert p._current_llm_config() == original
    assert gateway.stopped


def test_stack_models_route_to_fixed_provider_without_failover(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("stack")
    p._toggle_stack("two")
    catalog = p._gateway_catalog()
    second = next(item for item in catalog if item["provider_id"] == "two")
    assert second["id"].startswith("ccs-")
    p._auto_failover = True
    candidates = p.gateway_candidates(second["id"])
    assert [item["id"] for item in candidates] == ["two"]
    assert candidates[0]["llm"]["LLM_MODEL"] == "model-b"
    assert len(p.gateway_candidates("ordinary-model")) == 1


def test_stack_removed_member_old_id_is_rejected_and_key_is_reserved(plugin):
    p, store, _settings, _gateway = plugin
    p._activate_mode("stack")
    p._toggle_stack("two")
    original = next(item for item in p._gateway_catalog() if item["provider_id"] == "two")["id"]
    p._toggle_stack("two")
    with pytest.raises(ValueError):
        p.gateway_candidates(original)
    stored_keys = dict(p._mode_status()["stack_keys"])
    p._toggle_stack("two")
    assert original in {item["id"] for item in p._gateway_catalog()}
    assert p._mode_status()["stack_keys"] == stored_keys
    store.data[(PLUGIN_ID, "profiles")] = [profile("new", name="Beta", model="new-model", key="new-key")]
    with pytest.raises(ValueError):
        p.gateway_candidates(original)


def test_stack_default_cannot_be_removed(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("stack")
    default = p._mode_status()["route_id"]
    with pytest.raises(ValueError):
        p._toggle_stack(default)


def test_stack_unknown_reserved_model_does_not_fall_back(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("stack")
    with pytest.raises(ValueError):
        p.gateway_candidates("ccs-unknown/model")


def test_stack_model_selection_changes_alias_only(plugin):
    p, _store, settings, _gateway = plugin
    p._activate_mode("stack")
    p._toggle_stack("two")
    item = next(item for item in p._gateway_catalog() if item["provider_id"] == "two")
    p._select_stack_model(item["id"])
    assert settings.LLM_MODEL == item["id"]
    assert settings.LLM_API_KEY == "gateway-test-token"
    assert p.gateway_candidates(settings.LLM_MODEL)[0]["llm"]["LLM_API_KEY"] == "key-b"


def test_stop_restores_owned_gateway_settings(plugin):
    p, _store, settings, gateway = plugin
    original_url = settings.LLM_BASE_URL
    p._activate_mode("route")
    p._stop_mode_gateway()
    assert settings.LLM_BASE_URL == original_url
    assert gateway.stopped
    assert p._mode_active() == "route"
    assert not p._mode_ready()


def test_stop_does_not_overwrite_manually_replaced_settings(plugin):
    p, _store, settings, gateway = plugin
    p._activate_mode("route")
    settings.LLM_BASE_URL = "https://manual.example/v1"
    p._stop_mode_gateway()
    assert settings.LLM_BASE_URL == "https://manual.example/v1"
    assert gateway.stopped


def test_stack_late_result_cannot_change_default_route(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("route")
    late = p.gateway_candidates("plain")[0]
    late["_gateway_revision"] = p.gateway_mode_revision()
    p._activate_mode("stack")
    before = p._mode_status()["route_id"]
    p.gateway_record(late, True)
    assert p._mode_status()["route_id"] == before


def test_route_apply_uses_pointer_without_replacing_gateway_settings(plugin):
    p, _store, settings, _gateway = plugin
    p._activate_mode("route")
    before = deepcopy(p._raw_llm_config())
    p._do_apply("two")
    assert p._mode_status()["route_id"] == "two"
    assert p._raw_llm_config() == before
    assert settings.LLM_API_KEY == "gateway-test-token"


def test_proxy_snapshot_saves_real_route_not_gateway_credentials(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("route")
    p._select_route("two")
    snapshot = p._capture_snapshot()["snapshot"]["llm"]
    assert snapshot["LLM_API_KEY"] == "key-b"
    assert snapshot["LLM_BASE_URL"] == "https://b.example/v1"


def test_halfopen_request_permit_is_released_when_mode_changes(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("route")
    p._auto_failover = True
    request = p.gateway_candidates("model")[0]
    circuit = p._circuit_for(request["llm"])
    from agentconfigprofile.circuit_breaker import CircuitBreakerConfig
    circuit.update_config(CircuitBreakerConfig(failure_threshold=1, timeout_seconds=0))
    circuit.record_failure()
    request["_gateway_revision"] = p.gateway_mode_revision()
    assert p.gateway_permit(request)
    assert circuit.get_stats().half_open_requests == 1
    p._activate_mode("stack")
    p.gateway_record(request, True)
    assert circuit.get_stats().half_open_requests == 0


def test_reload_restores_direct_before_restarting_gateway(plugin):
    p, _store, settings, gateway = plugin
    p._activate_mode("route")
    p._stop_mode_gateway()
    assert settings.LLM_BASE_URL == "https://current.example/v1"
    p._init_modes()
    assert p._mode_active() == "route"
    assert p._mode_ready()
    assert settings.LLM_BASE_URL == "http://127.0.0.1:21999/v1"


def test_unregistered_pending_mode_does_not_keep_dead_gateway_config(plugin):
    p, store, settings, _gateway = plugin
    p._activate_mode("route")
    state = deepcopy(p._mode_state())
    state["active"] = "direct"
    state["pending"] = {"mode": "route"}
    store.data[(PLUGIN_ID, "switch_mode")] = state
    p._gateway = None
    p._init_modes()
    assert p._mode_active() == "direct"
    assert settings.LLM_BASE_URL == "https://current.example/v1"


def test_global_options_in_route_keep_host_on_local_gateway(plugin):
    p, _store, settings, _gateway = plugin
    p._activate_mode("route")
    p._g_use_proxy = True
    p._g_api_protocol = "responses"
    p._g_web_search_mode = "builtin"
    p._apply_global_options()
    assert settings.LLM_USE_PROXY is False
    assert settings.LLM_API_PROTOCOL == "chat_completions"
    assert settings.LLM_WEB_SEARCH_MODE == "local"


@pytest.mark.parametrize("mode", ["route", "stack"])
def test_disable_with_global_options_keeps_restored_connection(plugin, mode):
    p, _store, settings, gateway = plugin
    original = settings.LLM_BASE_URL, settings.LLM_API_KEY, settings.LLM_MODEL
    p._activate_mode(mode)
    p.init_plugin({"enabled": False, "apply_global": True, "g_user_agent": "global-agent"})

    assert gateway.stopped and not p._mode_ready()
    assert (settings.LLM_BASE_URL, settings.LLM_API_KEY, settings.LLM_MODEL) == original
    assert settings.LLM_USER_AGENT == "global-agent"
    assert p._current_llm_config() == p._raw_llm_config()


@pytest.mark.parametrize("mode", ["route", "stack"])
def test_prune_keeps_active_route_and_selected_stack_member_across_reload(plugin, mode):
    p, store, settings, _gateway = plugin
    profiles = store.data[(PLUGIN_ID, "profiles")]
    profiles.append(profile("unused", model="unused"))
    for item in profiles:
        item["source"] = "discover"
    p._whitelist = ["another-model"]
    p._activate_mode(mode)
    if mode == "stack":
        p._toggle_stack("two")
        p._select_stack_model(next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "two"))

    p._prune_offlist()
    expected = ["one", "two"] if mode == "stack" else ["one"]
    assert [item["id"] for item in p._load_profiles()] == expected
    p._stop_mode_gateway()
    p._init_modes()
    assert p.gateway_candidates(settings.LLM_MODEL)[0]["id"] == expected[-1]


@pytest.mark.parametrize("operation", ["prune", "delete"])
def test_late_success_cannot_restore_deleted_route(plugin, operation):
    p, store, _settings, _gateway = plugin
    store.data[(PLUGIN_ID, "profiles")][1]["source"] = "discover"
    p._whitelist = ["model-a"]
    p._activate_mode("route")
    p._auto_failover = True
    backup = p.gateway_candidates("model")[1]
    backup["_gateway_revision"] = p.gateway_mode_revision()
    assert p.gateway_permit(backup)
    if operation == "prune":
        p._prune_offlist()
    else:
        p._do_delete("two")
    p.gateway_record(backup, True)

    assert p._mode_status()["route_id"] == "one"
    assert p._current_llm_config()["LLM_MODEL"] == "model-a"


def test_prune_removes_inactive_route_reference_but_reserves_stack_key(plugin):
    p, store, _settings, _gateway = plugin
    store.data[(PLUGIN_ID, "profiles")][0]["source"] = "discover"
    p._whitelist = ["model-b"]
    p._activate_mode("stack")
    old_alias = p._gateway_catalog()[0]["id"]
    p._select_stack_model(old_alias)
    p._activate_mode("direct")
    p._prune_offlist()
    p._activate_mode("stack")

    assert p._mode_status()["stack_members"] == ["two"]
    assert p._mode_status()["stack_keys"]["alpha"] == "one"
    assert p.gateway_candidates("ordinary")[0]["id"] == "two"
    with pytest.raises(ValueError):
        p.gateway_candidates(old_alias)


@pytest.mark.parametrize("mode, missing", [("route", "one"), ("stack", "one"), ("stack", "two")])
def test_reload_after_legacy_prune_restores_direct_without_choosing_another_provider(plugin, mode, missing):
    p, store, _settings, _gateway = plugin
    original = p._raw_llm_config()
    p._activate_mode(mode)
    if mode == "stack":
        p._toggle_stack("two")
        p._select_stack_model(next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == missing))
    # 旧版清理后直接退出进程，宿主仍指向旧的网关，名单中只剩未选择的另一家。
    store.data[(PLUGIN_ID, "profiles")] = [item for item in p._load_profiles() if item["id"] != missing]
    p._gateway = None
    p.init_plugin({"enabled": True, "auto_failover": True})

    assert p._mode_active() == "direct"
    assert p._raw_llm_config() == original
    assert not p._gateway and not p.get_service()
    assert p._mode_status()["route_id"] != missing
    assert missing not in p._mode_status()["stack_members"]
    assert not p._mode_status()["selected_model"]
    assert p.get_page()
    p._init_modes()
    assert p._mode_active() == "direct"


@pytest.mark.parametrize("operation", ["probe", "overwrite"])
def test_stack_probe_and_overwrite_follow_selected_model(plugin, monkeypatch, operation):
    p, _store, settings, _gateway = plugin
    p._activate_mode("stack")
    p._toggle_stack("two")
    p._select_stack_model(next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "two"))
    selected = p.gateway_candidates(settings.LLM_MODEL)[0]["llm"]
    if operation == "probe":
        probe = Mock(return_value=(True, "ok", 1))
        monkeypatch.setattr(p, "_probe", probe)
        assert p._probe_current()[0]
        probe.assert_called_once_with(selected)
    else:
        p._do_save("Beta")
        assert p._profile_llm(p._load_profiles()[1]) == selected
    assert p._mode_status()["route_id"] == "one"


def test_stack_alias_expires_when_member_model_changes(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("stack")
    p._toggle_stack("two")
    alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "two")
    p._do_save("Beta")
    assert alias not in {item["id"] for item in p._gateway_catalog()}
    with pytest.raises(ValueError):
        p.gateway_candidates(alias)


@pytest.mark.parametrize("operation", ["direct", "stop"])
@pytest.mark.parametrize("same_model", [False, True])
def test_exit_restores_initially_unconfigured_direct_settings(plugin, operation, same_model):
    p, store, settings, gateway = plugin
    settings.LLM_PROVIDER = "deepseek"
    settings.LLM_MODEL = "deepseek-v4-flash"
    settings.LLM_BASE_URL = "https://api.deepseek.com"
    settings.LLM_API_KEY = "" if same_model else None
    if same_model:
        store.data[(PLUGIN_ID, "profiles")][0] = profile(
            "one", provider="deepseek", model=settings.LLM_MODEL, base_url=settings.LLM_BASE_URL, key="imported-key")
    original = p._raw_llm_config()
    p._activate_mode("route")
    if operation == "direct":
        p._activate_mode("direct")
    else:
        p.stop_service()
    assert gateway.stopped
    assert p._raw_llm_config() == original


@pytest.mark.parametrize("change", ["direct", "disable_failover"])
def test_old_scheduled_recovery_respects_manual_choice(plugin, monkeypatch, change):
    p, _store, settings, _gateway = plugin
    p.init_plugin({"enabled": True, "auto_failover": True, "auto_recover": True})
    p._activate_mode("route")
    job = p.get_service()[0]["func"]
    if change == "direct":
        p._activate_mode("direct")
        p._do_apply("two")
    else:
        p._toggle_route_failover()
        p._select_route("two")
    probe = Mock(return_value=(True, "ok", 1))
    monkeypatch.setattr(p, "_probe", probe)
    monkeypatch.setattr(p, "_notify_safe", Mock())
    job()

    assert p._current_llm_config()["LLM_MODEL"] == "model-b"
    assert settings.LLM_MODEL == ("model-b" if change == "direct" else "mp-switch-route")
    probe.assert_not_called()
    p._notify_safe.assert_not_called()


def test_inflight_primary_recovery_cannot_overwrite_manual_route(plugin, monkeypatch):
    p, _store, _settings, _gateway = plugin
    p.init_plugin({"enabled": True, "auto_failover": True, "auto_recover": True})
    p._activate_mode("route")
    p._select_route("two")

    def probe(config):
        if config["LLM_MODEL"] == "model-a":
            p._select_route("two")
        return True, "ok", 1

    monkeypatch.setattr(p, "_probe", probe)
    monkeypatch.setattr(p, "_notify_safe", Mock())
    p.health_check_job()
    assert p._mode_status()["route_id"] == "two"
    p._notify_safe.assert_not_called()


def test_queued_takeover_cannot_override_later_direct_apply(plugin, monkeypatch):
    import agentconfigprofile as module

    p, store, settings, _gateway = plugin
    p._auto_failover = True
    p._runtime.update(fail_count=2, fail_endpoint=p._fingerprint(p._current_llm_config()))
    store.data[(PLUGIN_ID, "profiles")][0]["health"] = {"status": "ok", "checked_at": p._now()}
    tasks = []

    def defer(*, target, args, daemon):
        return SimpleNamespace(start=lambda: tasks.append(lambda: target(*args)))

    with monkeypatch.context() as context:
        context.setattr(module.threading, "Thread", defer)
        p.select_llm_provider(SimpleNamespace(event_data={"seed": True}))
    assert len(tasks) == 1
    p._do_apply("two")
    monkeypatch.setattr(p, "_probe", Mock(return_value=(True, "ok", 1)))
    tasks[0]()
    assert settings.LLM_MODEL == "model-b"
    assert not p._takeover_pending
    p._probe.assert_not_called()


def test_legacy_queue_edit_keeps_queue_controls_available(plugin):
    from .test_views import actions

    p, _store, settings, _gateway = plugin
    assert actions(p.get_page(), "toggle_queue")
    assert p.api_toggle_queue("two", settings.API_TOKEN).success
    assert actions(p.get_page(), "toggle_queue")
    p._activate_mode("direct")
    assert not actions(p.get_page(), "toggle_queue")


@pytest.mark.parametrize("change", ["direct", "manual_route", "disable_failover", "stop", "dequeue"])
def test_inflight_failover_cannot_overwrite_new_choice(plugin, monkeypatch, change):
    p, _store, settings, _gateway = plugin
    p.init_plugin({"enabled": True, "auto_failover": True})
    p._activate_mode("route")

    def probe(config):
        assert config["LLM_MODEL"] == "model-b"
        if change == "direct":
            p._activate_mode("direct")
        elif change == "manual_route":
            p._select_route("one")
        elif change == "disable_failover":
            p._toggle_route_failover()
        elif change == "stop":
            p.stop_service()
        else:
            p._toggle_queue("two")
        return True, "ok", 1

    attempted = Mock(side_effect=probe)
    monkeypatch.setattr(p, "_probe", attempted)
    monkeypatch.setattr(p, "_notify_safe", Mock())
    p._do_failover("模拟路由故障", p._generation, p._stop_event)
    attempted.assert_called_once()
    assert p._mode_status()["route_id"] == "one"
    if change in {"direct", "stop"}:
        assert settings.LLM_MODEL == "gpt-current"
    assert not p._runtime["failover_block_until"]
    p._notify_safe.assert_not_called()


def test_route_controls_refresh_host_health_schedule(plugin, monkeypatch):
    from app.sdk import scheduler

    p, _store, settings, _gateway = plugin
    p.init_plugin({"enabled": True})
    registrations = {}

    def refresh(pid):
        registrations[pid] = [job["id"] for job in p.get_service()]

    monkeypatch.setattr(scheduler, "update_plugin_job", refresh)
    token = settings.API_TOKEN
    assert p.api_mode_activate("route", token).success
    assert p.api_toggle_failover(token).success
    assert registrations.get(PLUGIN_ID) == ["agentconfigprofile_health_check"]
    assert p.api_mode_activate("stack", token).success
    assert registrations[PLUGIN_ID] == []
    assert p.api_mode_activate("route", token).success
    assert registrations[PLUGIN_ID] == ["agentconfigprofile_health_check"]
    assert p.api_toggle_failover(token).success
    assert registrations[PLUGIN_ID] == []


def test_schedule_refresh_error_reports_that_toggle_already_took_effect(plugin, monkeypatch):
    from app.sdk import scheduler

    p, _store, settings, _gateway = plugin
    p.init_plugin({"enabled": True})
    p._activate_mode("route")
    monkeypatch.setattr(scheduler, "update_plugin_job", Mock(side_effect=RuntimeError("busy")))
    result = p.api_toggle_failover(settings.API_TOKEN)
    assert p._auto_failover and p.get_config()["auto_failover"]
    assert "已开启" in result.message and "定时" in result.message


@pytest.mark.parametrize("mode", ["route", "direct"])
def test_manual_check_still_probes_without_automatic_switching(plugin, monkeypatch, mode):
    p, _store, settings, _gateway = plugin
    p._activate_mode(mode)
    p._do_apply("two")
    p._auto_recover = True
    probe = Mock(return_value=(True, "ok", 1))
    monkeypatch.setattr(p, "_probe", probe)
    result = p.api_failover_now(settings.API_TOKEN)

    assert result.success
    probe.assert_called_once()
    assert probe.call_args.args[0]["LLM_MODEL"] == "model-b"
    assert p._current_llm_config()["LLM_MODEL"] == "model-b"


def test_manual_failover_check_does_not_probe_in_stack_mode(plugin, monkeypatch):
    p, _store, settings, _gateway = plugin
    p._auto_failover = True
    p._activate_mode("stack")
    probe = Mock(return_value=(True, "ok", 1))
    monkeypatch.setattr(p, "_probe", probe)
    result = p.api_failover_now(settings.API_TOKEN)
    probe.assert_not_called()
    assert "聚合模式" in result.message


def test_scheduled_route_can_fail_over_and_recover_when_choice_is_unchanged(plugin, monkeypatch):
    p, _store, settings, _gateway = plugin
    p.init_plugin({"enabled": True, "auto_failover": True, "auto_recover": True, "notify": False})
    p._activate_mode("route")
    primary_up = False

    def probe(config):
        return primary_up or config["LLM_MODEL"] == "model-b", "ok", 1

    monkeypatch.setattr(p, "_probe", probe)
    monkeypatch.setattr(p, "_fail_threshold", 1)
    # 仅将定时检查的切换阈值降至一次，首选本身尚未连续失败到熔断阈值。
    from agentconfigprofile.circuit_breaker import CircuitBreakerConfig
    p._circuit_for(p._current_llm_config()).update_config(CircuitBreakerConfig(failure_threshold=2))
    job = p.get_service()[0]["func"]
    job()
    assert p._mode_status()["route_id"] == "two"
    primary_up = True
    job()
    assert p._mode_status()["route_id"] == "one"
    assert settings.LLM_MODEL == "mp-switch-route"


def test_discovery_keyless_route_uses_real_endpoint_key_not_gateway_token(plugin):
    p, _store, _settings, _gateway = plugin
    p._activate_mode("route")
    assert p._resolve_discovery_key("https://a.example/v1") == "key-a"


def test_exit_keyless_direct_profile_restores_real_credential(plugin):
    p, store, settings, _gateway = plugin
    keyless = profile("current", model=settings.LLM_MODEL, base_url=settings.LLM_BASE_URL, key="")
    store.data[(PLUGIN_ID, "profiles")].insert(0, keyless)
    p._activate_mode("route")
    p._activate_mode("direct")
    assert settings.LLM_API_KEY == "sk-current"
    assert settings.LLM_BASE_URL == "https://current.example/v1"


def test_mode_persistence_failure_restores_previous_system_connection(plugin):
    p, _store, settings, gateway = plugin
    original = deepcopy(p._raw_llm_config())
    save = p.save_data
    failed = []
    def failing_save(key, data, **kwargs):
        if key == "switch_mode" and data.get("active") == "route" and not data.get("pending") and not failed:
            failed.append(True)
            raise RuntimeError("mode data unavailable")
        return save(key, data, **kwargs)
    p.save_data = failing_save
    with pytest.raises(RuntimeError, match="mode data unavailable"):
        p._activate_mode("route")
    assert p._raw_llm_config() == original
    assert p._mode_active() == "direct"
    assert gateway.stopped


def test_removing_selected_stack_member_requires_selecting_another_model(plugin):
    p, _store, settings, _gateway = plugin
    p._activate_mode("stack")
    p._toggle_stack("two")
    alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "two")
    p._select_stack_model(alias)
    with pytest.raises(ValueError, match="模型"):
        p._toggle_stack("two")
    assert settings.LLM_MODEL == alias
    assert p.gateway_candidates(alias)[0]["id"] == "two"


def test_route_contract_uses_minimum_limits_of_supported_candidates(plugin):
    p, store, settings, _gateway = plugin
    items = store.data[(PLUGIN_ID, "profiles")]
    items[0]["snapshot"]["llm"]["LLM_MAX_CONTEXT_TOKENS"] = 16
    items[0]["snapshot"]["llm"]["LLM_SUPPORT_IMAGE_INPUT"] = False
    items[1]["snapshot"]["llm"]["LLM_MAX_CONTEXT_TOKENS"] = 128
    items[1]["snapshot"]["llm"]["LLM_SUPPORT_IMAGE_INPUT"] = True
    p._activate_mode("route")
    assert settings.LLM_MAX_CONTEXT_TOKENS == 16
    assert settings.LLM_SUPPORT_IMAGE_INPUT is False


@pytest.mark.parametrize("operation", ["stop", "direct"])
def test_gateway_shutdown_occurs_after_plugin_locks_are_released(plugin, operation):
    p, _store, _settings, gateway = plugin
    p._activate_mode("route")
    import threading
    acquired = []
    def stop():
        def finish_request():
            with p._apply_lock, p._lock:
                acquired.append(True)
        thread = threading.Thread(target=finish_request)
        thread.start()
        thread.join(timeout=1)
        assert acquired, "gateway cleanup is waiting on plugin state locks"
        gateway.stopped = True
    gateway.stop = stop
    if operation == "stop":
        p._stop_mode_gateway()
    else:
        p._activate_mode("direct")
    assert acquired


def test_edited_direct_endpoint_without_key_does_not_inherit_old_endpoint_secret(plugin):
    p, store, settings, _gateway = plugin
    current = profile("current", model=settings.LLM_MODEL, base_url=settings.LLM_BASE_URL, key=settings.LLM_API_KEY)
    store.data[(PLUGIN_ID, "profiles")].insert(0, current)
    p._activate_mode("route")
    saved = store.data[(PLUGIN_ID, "profiles")][0]
    saved["snapshot"]["llm"]["LLM_BASE_URL"] = "https://changed.example/v1"
    saved["snapshot"]["llm"].pop("LLM_API_KEY")
    with pytest.raises(RuntimeError, match="密钥"):
        p._activate_mode("direct")
    assert settings.LLM_BASE_URL == "http://127.0.0.1:21999/v1"


def test_explicitly_cleared_direct_endpoint_cannot_reuse_custom_secret(plugin):
    p, store, settings, _gateway = plugin
    current = profile("current", model=settings.LLM_MODEL, base_url=settings.LLM_BASE_URL, key=settings.LLM_API_KEY)
    store.data[(PLUGIN_ID, "profiles")].insert(0, current)
    p._activate_mode("route")
    saved = store.data[(PLUGIN_ID, "profiles")][0]
    saved["snapshot"]["llm"]["LLM_BASE_URL"] = ""
    saved["snapshot"]["llm"].pop("LLM_API_KEY")
    with pytest.raises(RuntimeError, match="密钥"):
        p._activate_mode("direct")
    assert settings.LLM_API_KEY == "gateway-test-token"


def test_stack_selection_is_validated_when_reentering_after_member_removal(plugin):
    p, _store, settings, _gateway = plugin
    p._activate_mode("stack")
    p._toggle_stack("two")
    alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "two")
    p._select_stack_model(alias)
    p._activate_mode("route")
    p._toggle_stack("two")
    p._activate_mode("stack")
    assert settings.LLM_MODEL != alias
    assert len(p.gateway_candidates(settings.LLM_MODEL)) == 1


def test_stop_still_closes_listener_if_persistence_fails(plugin):
    p, _store, _settings, gateway = plugin
    p._activate_mode("route")
    def fail_save(*_args, **_kwargs):
        raise RuntimeError("mode data unavailable")
    p.save_data = fail_save
    with pytest.raises(RuntimeError):
        p._stop_mode_gateway()
    assert gateway.stopped


def test_real_gateway_integrates_route_and_stack_model_selection(plugin):
    p, _store, settings, _gateway = plugin
    import httpx
    from agentconfigprofile.gateway import LocalGateway
    from langchain_core.messages import AIMessage

    from .test_gateway import MemoryLLM
    requested = []
    def factory(selected, _options):
        requested.append((selected["id"], selected["llm"]["LLM_MODEL"], selected["llm"]["LLM_API_KEY"]))
        return MemoryLLM(reply=AIMessage(content=selected["id"]))
    local = LocalGateway(p, transport_factory=factory)
    p._gateway_factory = lambda: local
    try:
        p._activate_mode("route")
        with httpx.Client(trust_env=False, timeout=3) as client:
            headers = {"Authorization": f"Bearer {settings.LLM_API_KEY}"}
            def chat(model):
                return client.post(f"{settings.LLM_BASE_URL}/chat/completions", headers=headers,
                                   json={"model": model, "messages": [{"role": "user", "content": "hello"}]})
            assert chat(settings.LLM_MODEL).json()["choices"][0]["message"]["content"] == "one"
            p._select_route("two")
            assert chat(settings.LLM_MODEL).json()["choices"][0]["message"]["content"] == "two"
            p._activate_mode("stack")
            p._toggle_stack("one")
            alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "one")
            p._select_stack_model(alias)
            assert chat(alias).json()["choices"][0]["message"]["content"] == "one"
            assert chat("ccs-missing/model").status_code == 404
        assert requested == [("one", "model-a", "key-a"), ("two", "model-b", "key-b"),
                             ("one", "model-a", "key-a")]
    finally:
        p._stop_mode_gateway()


@pytest.mark.parametrize("fail_primary", [False, True])
def test_runtime_recording_error_does_not_replay_a_successful_reply(plugin, monkeypatch, fail_primary):
    import asyncio

    from langchain_core.messages import AIMessage

    from .test_gateway import (
        MemoryLLM,
        chat_payload,
        factory_for,
        gateway_class,
        request,
    )

    p, _store, _settings, _gateway = plugin
    p._activate_mode("route")
    p._auto_failover = True
    save = Mock(side_effect=[RuntimeError("storage unavailable"), None, None])
    monkeypatch.setattr(p, "_save_runtime", save)
    calls = []
    models = {"one": MemoryLLM(reply=RuntimeError() if fail_primary else AIMessage(content="primary")),
              "two": MemoryLLM(reply=AIMessage(content="backup"))}
    gateway = gateway_class()(p, transport_factory=factory_for(models, calls))
    response = asyncio.run(request(gateway, payload=chat_payload()))
    assert calls == (["one", "two"] if fail_primary else ["one"])
    assert response.status_code == 200
    assert response.json()["choices"][0]["message"]["content"] == ("backup" if fail_primary else "primary")
    assert save.call_count == len(calls)
    assert all(models[pid].closed for pid in calls)


@pytest.mark.parametrize("mode", ["route", "stack"])
@pytest.mark.parametrize("temperature", [0.9, 0, None])
def test_proxy_temperature_uses_template_until_explicitly_overridden(plugin, monkeypatch, mode, temperature):
    import asyncio
    import json

    import httpx
    from app.agent.llm.helper import LLMHelper
    from langchain_openai import ChatOpenAI

    from .test_gateway import chat_payload, gateway_class, request

    p, store, settings, _gateway = plugin
    settings.LLM_TEMPERATURE = 0.1
    store.data[(PLUGIN_ID, "profiles")][0]["snapshot"]["llm"]["LLM_TEMPERATURE"] = temperature
    p._activate_mode(mode)
    outgoing = []

    def send(req):
        outgoing.append(json.loads(req.content).get("temperature"))
        return httpx.Response(200, json={"id": "test", "object": "chat.completion", "created": 1,
            "model": "model-a", "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"},
                                             "finish_reason": "stop"}]})

    async def get_llm(**options):
        transport = httpx.MockTransport(send)
        return ChatOpenAI(model=options["model"], api_key=options["api_key"], base_url=options["base_url"],
                          temperature=options["temperature"], http_socket_options=(),
                          http_client=httpx.Client(transport=transport, trust_env=False),
                          http_async_client=httpx.AsyncClient(transport=transport, trust_env=False))

    monkeypatch.setattr(LLMHelper, "get_llm", get_llm)
    gateway = gateway_class()(p)
    for value in (settings.LLM_TEMPERATURE, 0.2):
        payload = chat_payload(model=settings.LLM_MODEL, temperature=value)
        assert asyncio.run(request(gateway, payload=payload)).status_code == 200
    assert outgoing == [temperature, 0.2]
    assert settings.LLM_TEMPERATURE is None
    assert p._model_snapshot("openai", "https://a.example/v1", "", {"id": "test"})["snapshot"]["llm"]["LLM_TEMPERATURE"] == temperature
    p._activate_mode("direct")
    assert settings.LLM_TEMPERATURE == 0.1


@pytest.mark.parametrize("operation", ["toggle", "default", "select"])
def test_stack_edit_does_not_reclaim_manually_replaced_connection(plugin, operation):
    p, _store, settings, _gateway = plugin
    p._activate_mode("stack")
    settings.LLM_BASE_URL = "https://manual.example/v1"
    before = p._mode_status(), p._raw_llm_config(), len(settings.writes)
    with pytest.raises(RuntimeError, match="连接"):
        if operation == "toggle":
            p._toggle_stack("two")
        elif operation == "default":
            p._select_route("two")
        else:
            p._select_stack_model(p._gateway_catalog()[0]["id"])
    assert (p._mode_status(), p._raw_llm_config(), len(settings.writes)) == before


@pytest.mark.parametrize("failure", ["locked", "storage"])
def test_stack_edit_rolls_back_members_and_capabilities(plugin, monkeypatch, failure):
    p, store, settings, _gateway = plugin
    store.data[(PLUGIN_ID, "profiles")][1]["snapshot"]["llm"]["LLM_MAX_CONTEXT_TOKENS"] = 16
    p._activate_mode("stack")
    before = p._mode_status(), p._raw_llm_config(), p.get_data("switch_mode")
    if failure == "locked":
        settings.locked.add("LLM_MAX_CONTEXT_TOKENS")
    else:
        monkeypatch.setattr(p, "_save_mode", Mock(side_effect=RuntimeError("storage unavailable")))
    with pytest.raises(RuntimeError):
        p._toggle_stack("two")
    assert (p._mode_status(), p._raw_llm_config(), p.get_data("switch_mode")) == before


@pytest.mark.parametrize("join", ["toggle", "default"])
def test_stack_projection_tracks_members_and_selected_model(plugin, join):
    p, store, settings, _gateway = plugin
    profiles = store.data[(PLUGIN_ID, "profiles")]
    profiles[0]["snapshot"]["llm"].update(
        LLM_MAX_CONTEXT_TOKENS=128, LLM_SUPPORT_IMAGE_INPUT=True)
    profiles[1]["snapshot"]["llm"].update(
        LLM_MAX_CONTEXT_TOKENS=16, LLM_SUPPORT_IMAGE_INPUT=False)
    original_direct = deepcopy(p._current_llm_config())

    p._activate_mode("stack")
    if join == "toggle":
        p._toggle_stack("two")
    else:
        p._select_route("two")
        p._select_route("one")
    assert settings.LLM_MAX_CONTEXT_TOKENS == 16
    assert settings.LLM_SUPPORT_IMAGE_INPUT is False
    second_alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "two")
    p._select_stack_model(second_alias)

    assert settings.LLM_MAX_CONTEXT_TOKENS == 16
    assert settings.LLM_SUPPORT_IMAGE_INPUT is False
    assert settings.LLM_MODEL == second_alias
    assert settings.LLM_API_KEY == "gateway-test-token"
    assert settings.LLM_BASE_URL == "http://127.0.0.1:21999/v1"
    assert p._current_llm_config()["LLM_API_KEY"] == "key-b"

    first_alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "one")
    p._select_stack_model(first_alias)
    assert settings.LLM_MAX_CONTEXT_TOKENS == 16
    p._toggle_stack("two")

    assert settings.LLM_MAX_CONTEXT_TOKENS == 128
    assert settings.LLM_SUPPORT_IMAGE_INPUT is True
    assert settings.LLM_MODEL == first_alias
    assert p._current_llm_config()["LLM_MODEL"] == "model-a"
    p._activate_mode("direct")
    assert p._raw_llm_config() == original_direct


@pytest.mark.parametrize("operation", ["delete", "prune"])
def test_removing_last_limited_stack_member_updates_host_capabilities(plugin, operation):
    p, store, settings, _gateway = plugin
    profiles = store.data[(PLUGIN_ID, "profiles")]
    profiles[0]["snapshot"]["llm"].update(
        LLM_MAX_CONTEXT_TOKENS=128, LLM_SUPPORT_IMAGE_INPUT=True)
    profiles[1]["snapshot"]["llm"].update(
        LLM_MAX_CONTEXT_TOKENS=16, LLM_SUPPORT_IMAGE_INPUT=False)
    profiles[1]["source"] = "discover"
    p._activate_mode("stack")
    p._toggle_stack("two")
    alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "one")
    p._select_stack_model(alias)

    if operation == "delete":
        assert p._do_delete("two").startswith("已删除")
    else:
        p._whitelist = ["model-a"]
        assert "已清理 1 个" in p._prune_offlist()

    assert p._mode_status()["stack_members"] == ["one"]
    assert settings.LLM_MODEL == alias
    assert settings.LLM_MAX_CONTEXT_TOKENS == 128
    assert settings.LLM_SUPPORT_IMAGE_INPUT is True


@pytest.mark.parametrize("operation", ["delete", "prune"])
def test_profile_removal_restores_profiles_when_mode_storage_fails(plugin, monkeypatch, operation):
    p, store, settings, _gateway = plugin
    profiles = store.data[(PLUGIN_ID, "profiles")]
    profiles[0]["snapshot"]["llm"].update(LLM_MAX_CONTEXT_TOKENS=128, LLM_SUPPORT_IMAGE_INPUT=True)
    profiles[1]["snapshot"]["llm"].update(LLM_MAX_CONTEXT_TOKENS=16, LLM_SUPPORT_IMAGE_INPUT=False)
    profiles[1]["source"] = "discover"
    p._activate_mode("stack")
    p._toggle_stack("two")
    alias = next(item["id"] for item in p._gateway_catalog() if item["provider_id"] == "one")
    p._select_stack_model(alias)
    before_profiles = deepcopy(p._load_profiles())
    before_mode = deepcopy(p._mode_status())
    before_settings = p._raw_llm_config()
    monkeypatch.setattr(p, "_save_mode", Mock(side_effect=RuntimeError("mode storage unavailable")))

    with pytest.raises(RuntimeError, match="mode storage unavailable"):
        if operation == "delete":
            p._do_delete("two")
        else:
            p._whitelist = ["model-a"]
            p._prune_offlist()

    assert p._load_profiles() == before_profiles
    assert p._mode_status() == before_mode
    assert p._raw_llm_config() == before_settings


def test_cooling_skip_does_not_reuse_failure_count_from_another_endpoint(plugin, monkeypatch):
    from agentconfigprofile.circuit_breaker import CircuitState

    p, _store, settings, _gateway = plugin
    p._fail_threshold = 2
    p._auto_failover = True
    original = p._current_llm_config()
    p._runtime.update(fail_count=2, fail_endpoint=p._fingerprint(original))
    settings.LLM_MODEL = "model-b"
    settings.LLM_BASE_URL = "https://b.example/v1"
    settings.LLM_API_KEY = "sk-b"
    circuit = p._circuit_for(p._current_llm_config())
    for _ in range(p._fail_threshold):
        circuit.record_failure()
    assert circuit.get_state() == CircuitState.OPEN
    failover = Mock(return_value="switched")
    probe = Mock(return_value=(False, "unexpected request", 1))
    monkeypatch.setattr(p, "_do_failover", failover)
    monkeypatch.setattr(p, "_probe", probe)

    result = p.health_check_job()

    assert "已跳过请求" in result
    assert p._runtime["fail_count"] == 0
    assert p._runtime["fail_endpoint"] == ""
    probe.assert_not_called()
    failover.assert_not_called()
