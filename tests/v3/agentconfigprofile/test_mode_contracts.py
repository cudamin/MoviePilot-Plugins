"""覆盖模式切换的持久化边界、公开状态和永久别名。"""

from copy import deepcopy
from threading import Thread

import pytest

from .test_modes import mode_plugin  # noqa: F401
from .test_plugin import PLUGIN_ID


@pytest.mark.parametrize("mode", ["route", "stack"])
def test_retry_after_first_gateway_start_failure(plugin, mode):
    p, _, settings, working = plugin
    before = deepcopy(p._mode_state())
    original = p._raw_llm_config()
    stopped = []

    def check_cleanup():
        with p._apply_lock, p._lock:
            stopped.append((p._gateway, p.get_data("switch_mode"), p._raw_llm_config()))

    class FailedGateway:
        def start(self):
            raise RuntimeError("listener failed")

        def stop(self):
            worker = Thread(target=check_cleanup)
            worker.start()
            worker.join(timeout=2)
            assert not worker.is_alive(), "关闭网关时仍然持有插件锁"

    gateways = iter([FailedGateway(), working])
    p._gateway_factory = lambda: next(gateways)
    with pytest.raises(RuntimeError, match="listener failed"):
        p._activate_mode(mode)
    assert p._mode_state() == p.get_data("switch_mode") == before
    assert p._raw_llm_config() == original and not settings.writes

    p._activate_mode(mode)
    assert stopped == [(None, before, original)]
    assert p._gateway is working and p._mode_ready() and p._mode_active() == mode
    assert p.gateway_candidates(settings.LLM_MODEL)[0]["id"] == "one"


@pytest.mark.parametrize("fail_at", ["pending", "commit"])
def test_switch_failure_preserves_running_stack(plugin, monkeypatch, fail_at):
    p, _, _, gateway = plugin
    p._activate_mode("stack")
    p._select_stack_model("ccs-alpha/model-a")
    previous = p.get_data("switch_mode")
    settings = p._raw_llm_config()
    save = p._save_mode

    def fail_switch():
        state = p._mode_state()
        if (fail_at == "pending" and state.get("pending")) or (fail_at == "commit" and state["active"] == "route"):
            raise RuntimeError("write failed")
        save()

    monkeypatch.setattr(p, "_save_mode", fail_switch)
    with pytest.raises(RuntimeError, match="write failed"):
        p._activate_mode("route")
    assert p._mode_state() == p.get_data("switch_mode") == previous
    assert p._raw_llm_config() == settings
    assert p._gateway is gateway and not gateway.stopped and p._mode_ready()


def test_public_status_excludes_private_state_and_does_not_alias_members(plugin):
    p, _, _, _ = plugin
    p._mode_state()["extension"] = {"private": True}
    p._activate_mode("stack")
    before = deepcopy(p._mode_state())
    public = p._mode_status()
    assert public["gateway"] == {"base_url": before["gateway"]["base_url"]}
    assert not {"direct_snapshot", "pending", "extension"}.intersection(public)
    assert public["stack_default_id"] == public["route_id"] == "one"
    public["stack_members"].clear()
    public["stack_keys"].clear()
    assert p._mode_state() == p.get_data("switch_mode") == before


def test_reserved_alias_collision_keeps_original_member_identity(plugin):
    p, store, _, _ = plugin
    profiles = store.data[(PLUGIN_ID, "profiles")]
    profiles[0]["name"] = "一 A!  B/" + "C" * 30
    profiles[1]["name"] = profiles[0]["name"]
    key = "a-b-" + "c" * 20
    assert p._toggle_stack("one") == "已加入聚合"
    assert p._toggle_stack("one") == "已移出聚合"
    assert p._toggle_stack("two") == "已加入聚合"
    assert p._mode_status()["stack_keys"] == {key: "one", f"{key}-2": "two"}
    p._activate_mode("stack")
    assert [m["id"] for m in p.gateway_models()] == ["model-a", f"ccs-{key}-2/model-b", f"ccs-{key}/model-a"]


def test_enabling_failover_seeds_empty_queue_only_with_selected_route(plugin):
    p, store, _, _ = plugin
    p.init_plugin({"enabled": True})
    for item in store.data[(PLUGIN_ID, "profiles")]:
        item["in_failover_queue"] = False
    p._activate_mode("route")
    p._select_route("two")
    assert p._toggle_route_failover() == "已开启故障转移"
    assert [item["id"] for item in p._load_profiles() if p._in_failover_queue(item)] == ["two"]
    assert [item["id"] for item in p.gateway_candidates("ordinary")] == ["two"]
    assert p._toggle_route_failover() == "已关闭故障转移"
    assert p._mode_status()["route_id"] == "two"
