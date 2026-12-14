"""探活线程、熔断统计与故障切换的边界行为。"""

import asyncio
import threading
from unittest.mock import Mock

import pytest
from agentconfigprofile.circuit_breaker import (
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitState,
)

from .test_plugin import plugin as plugin
from .test_plugin import profile


def test_nested_probe_runs_in_daemon_and_propagates_cancellation(plugin):
    p, _, _ = plugin
    caller = threading.current_thread()

    async def probe(cancel=False):
        if cancel:
            raise asyncio.CancelledError("已取消")
        return threading.current_thread()

    async def running_loop():
        thread = p._run_coro(probe)
        assert thread is not caller and thread.daemon and not thread.is_alive()
        with pytest.raises(asyncio.CancelledError, match="已取消"):
            p._run_coro(lambda: probe(True))

    assert p._run_coro(probe) is caller
    asyncio.run(running_loop())


def test_probe_all_persists_current_before_parallel_templates(plugin, monkeypatch):
    p, store, settings = plugin
    store.save_data("profiles", [profile(model, model, model=model) for model in ("a", "b")])
    barrier = threading.Barrier(2, timeout=5)
    snapshots = []

    def save():
        snapshots.append(dict(p._runtime["probe_all"]))

    def probe(llm):
        model = llm["LLM_MODEL"]
        if model != settings.LLM_MODEL:
            assert snapshots[-1]["done"] == 1 and snapshots[-1]["current"] == "当前生效配置"
            barrier.wait()
        return model != "b", model, 7

    monkeypatch.setattr(p, "_save_runtime", save)
    monkeypatch.setattr(p, "_probe", probe)
    p._runtime["probe_all"] = dict(status="running", total=3, done=0, ok=0, fail=0)
    assert p._start_probe_all() == "探活正在进行中（0/3），刷新页面查看进度"
    p._probe_all_worker(p._generation, p._stop_event)

    progress = [s for s in snapshots if s["status"] == "running" and s["done"]]
    assert [s["done"] for s in progress] == [1, 2, 3]
    assert {s["current"] for s in progress[1:]} == {"a", "b"}
    final = snapshots[-1]
    assert (final["status"], final["current"], final["ok"], final["fail"]) == ("done", "", 2, 1)
    assert final["finished_at"]


@pytest.mark.parametrize("reload", [True, False])
def test_cancelled_probe_cannot_finish_a_new_generation(plugin, monkeypatch, reload):
    p, _, _ = plugin
    p._runtime["probe_all"] = {"status": "running", "done": 0}

    def cancel(_llm):
        p._stop_event.set()
        if reload:
            p._generation += 1
            p._stop_event = threading.Event()
        return True, "OK", 9

    monkeypatch.setattr(p, "_probe", cancel)
    p._probe_all_worker(p._generation, p._stop_event)
    progress = p._runtime["probe_all"]
    assert progress["done"] == 0 and "last_check_at" not in p._runtime
    if reload:
        assert progress == {"status": "running", "done": 0}
    else:
        assert progress["status"] == "error" and progress["message"] == "任务已停止"


@pytest.mark.parametrize("reload", [True, False])
def test_probe_exception_only_finishes_its_own_generation(plugin, monkeypatch, reload):
    p, store, settings = plugin
    p._runtime["probe_all"] = dict(status="running", current="当前生效配置", done=0)
    new_job = dict(status="running", current="新任务", done=2)

    def fail(_llm):
        if reload:
            p._stop_event.set()
            p._generation += 1
            p._stop_event = threading.Event()
            p._runtime = {"probe_all": new_job.copy()}
            p._save_runtime()
        raise RuntimeError(f"连接失败 {settings.LLM_API_KEY}")

    monkeypatch.setattr(p, "_probe", fail)
    p._probe_all_worker(p._generation, p._stop_event)
    progress = p._runtime["probe_all"]
    assert store.get_data("runtime")["probe_all"] == progress
    if reload:
        assert progress == new_job
    else:
        assert progress["status"] == "error" and progress["finished_at"]
        assert progress["message"] == "连接失败 ***" and progress["done"] == 0


def test_late_failure_during_cooldown_does_not_delay_half_open():
    now = 0
    breaker = CircuitBreaker(CircuitBreakerConfig(failure_threshold=1), clock=lambda: now)
    breaker.record_failure()
    now = 59
    breaker.record_failure()
    now = 60
    assert breaker.get_state() == CircuitState.OPEN
    assert breaker.get_stats().failed_requests == 2
    assert breaker.allow_request().used_half_open_permit


def test_stopped_batch_skips_even_loading_profiles(plugin, monkeypatch):
    p, _, _ = plugin
    p._runtime["probe_all"] = {"status": "running"}
    p._stop_event.set()
    monkeypatch.setattr(p, "_load_profiles", Mock(return_value=[]))
    p._probe_all_worker(p._generation, p._stop_event)
    p._load_profiles.assert_not_called()
    assert p._runtime["probe_all"]["message"] == "任务已停止"


def test_current_half_open_success_updates_template_before_resetting_runtime(plugin, monkeypatch):
    p, store, settings = plugin
    current = profile(model=settings.LLM_MODEL, base_url=settings.LLM_BASE_URL, key=settings.LLM_API_KEY)
    store.save_data("profiles", [current])
    llm = p._current_llm_config()
    circuit = p._circuit_for(llm)
    circuit.update_config(CircuitBreakerConfig(failure_threshold=1, timeout_seconds=0))
    monkeypatch.setattr(p, "_probe", Mock(side_effect=[(False, "超时", 8), (True, "OK", 2), (True, "OK", 3)]))

    assert p._probe_current() == (False, "超时", 8)
    assert p._probe_current() == (False, "恢复探测成功，等待下一次成功确认", 2)
    assert store.get_data("profiles")[0]["health"]["status"] == "ok"
    assert store.get_data("runtime")["last_check_ok"] is False
    assert p._runtime["fail_count"] == p._fail_threshold
    assert p._runtime["fail_endpoint"] == p._fingerprint(llm)
    assert p._probe_current() == (True, "OK", 3)
    assert p._runtime["fail_count"] == 0 and p._runtime["fail_endpoint"] == ""


@pytest.mark.parametrize("available", [True, False])
def test_failover_limit_and_empty_queue_have_distinct_notifications(plugin, monkeypatch, available):
    p, store, _ = plugin
    if available:
        store.save_data("profiles", [profile("a"), profile("b")])
    monkeypatch.setattr(p, "_FAILOVER_MAX_TRY", 1)
    monkeypatch.setattr(p, "_probe", Mock(return_value=(False, "拒绝", 2)))
    monkeypatch.setattr(p, "_notify_safe", Mock())
    with p._failover_lock:
        assert p._do_failover("测试") == "自动切换正在进行中"
    text = p._do_failover("测试")
    if available:
        assert text == "自动切换失败：已尝试 1 个备用模板，探活或写入均失败"
        p._notify_safe.assert_called_once_with("智能助手配置自动切换失败", f"原因：测试\n{text}，请检查网络或密钥。")
    else:
        assert text == "自动切换失败：没有可用的备用模板"
        p._notify_safe.assert_not_called()
    assert p._do_failover("测试") == "自动切换失败后处于冷却期，稍后再试"
    assert p._probe.call_count == int(available)
