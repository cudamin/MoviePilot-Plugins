"""对 MP Switch 的详情页 API 边界做内存回归检查。"""

from __future__ import annotations

from copy import deepcopy
from inspect import Parameter, signature
from unittest.mock import Mock

import pytest

from . import test_plugin as regression
from .test_forms import EXPECTED_DEFAULTS, ONCE


def test_api_routes_and_unauthorized_calls_remain_read_only(monkeypatch):
    """每个详情页路由继续可用，错误令牌不得触发配置、数据或设置写入。"""
    plugin, store, settings = regression.plugin.__wrapped__(monkeypatch)
    endpoints = plugin.get_api()
    by_path = {item["path"]: item for item in endpoints}
    assert len(by_path) == len(endpoints)
    actions = {
        "(apikey: str)": "probe_all failover_now clear_log noop clear_discovery prune_offlist apply_global toggle_failover benchmark",
        "(mode: str, apikey: str)": "mode_view mode_activate",
        "(pid: str, apikey: str)": "toggle_queue apply delete route_select stack_toggle stack_default favorite",
        "(payload: dict, apikey: str)": "backup",
        "(model: str, apikey: str)": "stack_model",
        "(pid: str, dir: str, apikey: str)": "move",
        "(provider: str, model: str, apikey: str)": "add_model",
        "(apikey: str, pid: str = '')": "probe",
        "(apikey: str, p: str = '1')": "set_page",
        "(apikey: str, name: str = '')": "save_current",
        "(apikey: str, base_url: str = '', api_key: str = '', pid: str = '')": "discover",
        "(apikey: str, provider: str = '')": "import_discovered",
        "(apikey: str, scope: str = 'discover')": "normalize_names",
    }
    expected = {f"/{name}": params for params, names in actions.items() for name in names.split()}
    assert by_path.keys() == expected.keys()

    before_configs = deepcopy(store.configs)
    before_data = deepcopy(store.data)
    for item in endpoints:
        endpoint = item["endpoint"]
        readonly = item["path"] in ("/set_page", "/noop")
        expected_methods = ["POST"] if item["path"] == "/backup" else (["GET"] if readonly else ["GET", "POST"])
        assert item["methods"] == expected_methods
        assert endpoint.__name__ == "api_" + item["path"][1:]
        assert endpoint == getattr(plugin, endpoint.__name__)
        assert str(signature(endpoint)) == expected[item["path"]]
        parameters = signature(endpoint).parameters
        assert parameters["apikey"].default is Parameter.empty
        required = {name: "" for name, param in parameters.items() if param.default is Parameter.empty}
        required["apikey"] = "invalid-token"
        response = endpoint(**required)
        assert response.success is False
        assert response.message == "认证失败"

    assert store.configs == before_configs
    assert store.data == before_data
    assert settings.writes == []


def test_reload_resets_failures_but_keeps_history_and_marks_interrupted_jobs(monkeypatch):
    p, store, _ = regression.plugin.__wrapped__(monkeypatch)
    p._report_install = Mock()
    store.save_data("runtime", dict(fail_count=4, fail_endpoint="previous", takeover_id="old", failover_block_until="later",
                                    page=4, log=[{"text": "保留"}], probe_all={"status": "running", "current": "old"}))
    store.save_data("discovery", {"status": "running", "providers": {"openai": {}}})
    p.init_plugin({"g_job_interval": -1, "g_user_agent": None, "discover_api_key": "  demo  "})
    state, discovery = store.get_data("runtime"), store.get_data("discovery")
    assert state["fail_count"] == 0 and state["fail_endpoint"] == state["takeover_id"] == state["failover_block_until"] == ""
    assert state["page"] == 4 and state["log"] == [{"text": "保留"}]
    assert state["probe_all"]["current"] == "" and discovery["providers"] == {"openai": {}}
    for job in (state["probe_all"], discovery):
        assert job["status"] == "error" and job["finished_at"] and "中断" in job["message"]
    assert p._g_job_interval == 0 and p._g_user_agent == "test-agent" and p._discover_api_key == "demo"
    form, defaults = p.get_form()
    assert defaults == {**EXPECTED_DEFAULTS, **ONCE}
    assert all(name in str(form) for name in ("fail_threshold", "test_timeout", "discover_limit"))


def test_init_persists_only_normalized_config_and_never_replays_action(monkeypatch):
    p, store, settings = regression.plugin.__wrapped__(monkeypatch)
    p._report_install = Mock()
    p._do_save = Mock(return_value="保存成功")
    settings.LLM_SUPPORT_AUDIO_INPUT, settings.AI_AGENT_JOB_INTERVAL = True, 6
    p.init_plugin({"action": "save", "new_profile_name": " abc ", "enabled": 1, "_active_tab": "discover",
                   "whitelist_openai": "a,b", "whitelist_anthropic": "z", "whitelist_deepseek": "c",
                   "discover_providers": "unknown, deepseek ", "discover_filter": "  filter  ",
                   "check_cron": "invalid", "test_timeout": -1, "fail_threshold": 0, "discover_limit": -1,
                   "g_user_agent": "", "g_use_proxy": False, "probe_prompt": " ", "ignored": True})
    saved = store.get_config()
    assert saved == {**EXPECTED_DEFAULTS, "enabled": True, "_active_tab": "discover", "whitelist": "z, a, b, c",
                     "discover_providers": ["deepseek"], "discover_filter": "filter", "test_timeout": 5,
                     "fail_threshold": 1, "discover_limit": 0, "last_action_message": "保存成功",
                     "last_action_at": saved["last_action_at"], "g_use_proxy": False, "g_image_input": False,
                     "g_audio_input": True, "g_job_interval": 6}
    assert saved["last_action_at"] and not settings.writes
    previous, lock = p._stop_event, p._lock
    p.init_plugin(saved)
    assert previous.is_set() and not p._stop_event.is_set() and p._lock is lock
    assert store.get_config() == saved
    p._do_save.assert_called_once_with("abc")


@pytest.mark.parametrize("action, method", [("save", "_do_save"), ("discover", "_start_discovery"),
                                            ("apply_global", "_apply_global_options")])
def test_failed_action_is_sanitized_and_reset(monkeypatch, action, method):
    p, store, settings = regression.plugin.__wrapped__(monkeypatch)
    p._report_install = Mock()
    setattr(p, method, Mock(side_effect=ValueError(settings.LLM_API_KEY)))
    p.init_plugin({"action": action, "apply_global": action == "apply_global"})
    saved = store.get_config()
    assert saved["action"] == "none" and saved["last_action_message"] == "操作失败：***"
    assert saved["g_user_agent"] == settings.LLM_USER_AGENT
    getattr(p, method).assert_called_once()
