"""路由均衡、测速和恢复均使用内存模板，不连接真实供应商。"""

from threading import Barrier, Event, Thread
from unittest.mock import Mock

import pytest

from .test_modes import mode_plugin  # noqa: F401
from .test_plugin import profile


@pytest.fixture()
def router(plugin):
    p, _, _, _ = plugin
    p._activate_mode('route')
    p._auto_failover = True
    return p


def picks(p, count=1):
    return [p.gateway_candidates('mp-switch-route')[0]['id'] for _ in range(count)]


@pytest.mark.parametrize(('strategy', 'expected'), [
    ('priority', ['one'] * 4), ('unknown', ['one'] * 4),
    ('round_robin', ['one', 'two'] * 2), ('least_conn', ['one', 'two'] * 2),
])
def test_strategy_preserves_fixed_route_and_pinned_stack(router, strategy, expected):
    p = router
    p._route_strategy = strategy
    assert picks(p, 4) == expected
    p._select_route('two')
    p._auto_failover = False
    assert picks(p, 2) == ['two', 'two']
    p._activate_mode('stack')
    p._auto_failover = True
    p._toggle_stack('one')
    model = next(item['id'] for item in p._gateway_catalog() if item['provider_id'] == 'one')
    assert [c['id'] for c in p.gateway_candidates(model)] == ['one']
    assert [c['id'] for c in p.gateway_candidates('ordinary')] == ['two']


def test_weights_are_smooth_and_invalid_entries_have_safe_defaults(router):
    p = router
    p._route_strategy = 'weighted'
    p._route_weights = 'Alpha=2\none=3\nBeta=bad\nBeta=0\ntwo=101\ninvalid'
    assert picks(p, 40).count('one') == 30
    rows = p._route_overview()['rows']
    assert [r['weight'] for r in rows] == [3, 1]
    p._route_weights = 'Beta=4'
    assert picks(p, 10).count('two') == 8
    p._toggle_queue('two')
    assert picks(p, 3) == ['one'] * 3


def test_round_robin_reaches_every_candidate_before_attempt_limit(router):
    p = router
    p._route_strategy = 'round_robin'
    p._save_profiles([profile(str(i), model=f'm-{i}') for i in range(12)])
    assert picks(p, 12) == [str(i) for i in range(12)]
    assert len(p.gateway_candidates('mp-switch-route')) == p._FAILOVER_MAX_TRY


def test_least_connections_cancelled_attempts_and_stale_results(router):
    p = router
    p._route_strategy = 'least_conn'
    first = p.gateway_candidates('mp-switch-route')[0]
    assert p.gateway_permit(first)
    p._route_begin(first)
    assert picks(p, 3) == ['two'] * 3
    assert p._route_overview()['rows'][0]['inflight'] == 1
    p._route_end(first)
    p._route_end(first)
    p._route_sample(first, None, 100)
    p._select_route('two')
    p._route_sample(first, False, 0)
    row = p._route_overview()['rows'][0]
    assert row['inflight'] == row['samples'] == 0


def test_latency_prefers_first_token_and_expires_without_disclosing_secrets(router, monkeypatch):
    from agentconfigprofile import routing
    p = router
    p._route_strategy = 'latency'
    a, b = p.gateway_candidates('mp-switch-route')
    p._route_sample(a, True, 300, 150)
    p._route_sample(b, True, 500, 120)
    assert picks(p) == ['two']
    for _ in range(20):
        p._route_sample(a, True, 400, 80)
    p._route_sample(a, False, 1)
    row = p._route_overview()['rows'][0]
    assert (row['elapsed_ms'], row['first_token_ms'], row['samples'], row['failures']) == (400, 80, 20, 1)
    assert 'key-a' not in str(row) and 'https://' not in str(row)
    assert picks(p) == ['two']
    p._route_sample(a, True, 400, 80)
    assert picks(p) == ['one']
    later = routing.monotonic() + p._HEALTH_TTL_SECONDS + 1
    monkeypatch.setattr(routing, 'monotonic', lambda: later)
    assert [r['samples'] for r in p._route_overview()['rows']] == [0, 0]


def test_cost_and_smart_consider_price_latency_and_load(router):
    p = router
    a, b = p.gateway_candidates('mp-switch-route')
    p._route_strategy = 'cost'
    prices = {'one': None, 'two': (2.0, 0.0)}
    p._usage_price = lambda c: prices[c['id']]
    assert picks(p) == ['two']
    prices['one'] = (0.0, 0.0)
    assert picks(p) == ['one']
    p._route_strategy = 'smart'
    p._route_sample(a, True, 100)
    p._route_sample(b, True, 100)
    assert picks(p) == ['one']
    p._route_begin(a)
    assert picks(p) == ['two']
    p._route_end(a)
    p._route_sample(a, False, 1)
    assert picks(p) == ['two']


def test_cooldown_half_open_and_recovery_even_for_expensive_provider(router):
    from agentconfigprofile.circuit_breaker import CircuitBreakerConfig, CircuitState
    p = router
    p._route_strategy = 'cost'
    p._usage_price = lambda c: (20, 20) if c['id'] == 'one' else (1, 1)
    circuit = p._circuit_for(p._route_candidate('one')['llm'])
    circuit.update_config(CircuitBreakerConfig(failure_threshold=1, timeout_seconds=60))
    circuit.record_failure()
    assert [c['id'] for c in p.gateway_candidates('ordinary')] == ['two']
    assert p._route_overview()['rows'][0]['state'] == 'open'
    circuit.update_config(CircuitBreakerConfig(failure_threshold=1, timeout_seconds=0))
    for _ in range(2):
        trial = p.gateway_candidates('ordinary')[0]
        assert trial['id'] == 'one' and p.gateway_permit(trial)
        assert not p.gateway_permit(p._route_candidate('one'))
        p.gateway_record(trial, True)
    assert circuit.get_state() == CircuitState.CLOSED and picks(p) == ['two']


def test_busy_half_open_attempts_leave_room_for_a_healthy_route(router):
    from agentconfigprofile.circuit_breaker import CircuitBreakerConfig
    p = router
    p._route_strategy = 'latency'
    limit = p._FAILOVER_MAX_TRY
    p._save_profiles([profile(str(i), model=f'm-{i}') for i in range(limit + 1)])
    for i in range(limit):
        circuit = p._circuit_for(p._route_candidate(str(i))['llm'])
        circuit.update_config(CircuitBreakerConfig(failure_threshold=1, timeout_seconds=0))
        circuit.record_failure()
        assert circuit.allow_request().used_half_open_permit
    assert picks(p) == [str(limit)]


@pytest.mark.parametrize('provider', ['google', 'anthropic-compatible'])
def test_native_provider_uses_own_configuration(router, provider):
    p = router
    p._save_profiles([profile(provider=provider, key='fixture')])
    assert p.gateway_candidates('ordinary')[0]['llm']['LLM_PROVIDER'] == provider


def test_probe_uses_gateway_protocol_mapping_and_rejects_wrong_google_host(router, monkeypatch):
    from app.agent.llm.helper import LLMHelper
    p = router
    calls = []

    async def check(**kwargs):
        calls.append(kwargs)
        return {'duration_ms': 11, 'reply_preview': 'OK'}

    monkeypatch.setattr(LLMHelper, 'test_current_settings', check)
    llm = p._route_candidate('one')['llm']
    assert not p._probe(dict(llm, LLM_PROVIDER='google'))[0]
    assert not calls
    assert p._probe(dict(llm, LLM_PROVIDER='anthropic')) == (True, 'OK', 11)
    assert calls[0]['provider'] == 'anthropic-compatible'
    assert calls[0]['base_url'] == 'https://a.example'
    assert p._probe(dict(llm, LLM_BASE_URL='https://a.example/v1/responses'))[0]
    assert calls[1]['base_url'] == 'https://a.example/v1'
    assert calls[1]['api_protocol'] == 'responses'


def test_probe_ignores_stale_selection_before_contacting_supplier(router):
    p = router
    p._probe = Mock(side_effect=AssertionError('过期的模板不应发起调用'))
    assert p._probe_profile('one', expected_fingerprint='stale') == (False, '模板已变更，已跳过探活')
    assert not p._probe.called


def test_regular_probe_provides_timing_for_latency_routing(router):
    p = router
    p._route_strategy = 'latency'
    p._probe = lambda llm: (True, 'OK', 220 if llm['LLM_MODEL'] == 'model-a' else 120)
    assert p._probe_profile('one')[0] and p._probe_profile('two')[0]
    assert [r['elapsed_ms'] for r in p._route_overview()['rows']] == [220, 120]
    assert picks(p) == ['two']


def test_scheduled_probes_cover_each_route_once_and_preserve_its_timing(router, monkeypatch):
    from agentconfigprofile import routing
    p = router
    p._route_benchmark = True
    seen = []

    def probe(llm):
        seen.append(llm['LLM_MODEL'])
        return True, 'OK', 90 if seen[-1] == 'model-a' else 140

    monkeypatch.setattr(routing, 'Thread', lambda target, args, **kw: Mock(start=lambda: target(*args)))
    p._probe = probe
    p._scheduled_check()
    assert seen == ['model-a', 'model-b']
    assert [r['elapsed_ms'] for r in p._route_overview()['rows']] == [90, 140]


@pytest.mark.parametrize('target', ['profile', 'current'])
def test_manual_probe_cannot_write_after_reload(router, target):
    p = router

    def reload(_):
        p._stop_event.set()
        p._generation += 1
        p._stop_event = Event()
        return True, 'OK', 20

    p._probe = reload
    result = p._probe_profile('one') if target == 'profile' else p._probe_current()
    assert not result[0] and '停止' in result[1]
    assert p._load_profiles()[0]['health']['status'] == 'unknown'
    assert p._route_overview()['rows'][0]['samples'] == 0
    assert 'last_check_at' not in p._runtime


def test_routing_callbacks_and_probe_dont_take_application_lock_under_state_lock(router):
    p = router
    p._route_strategy = 'smart'
    done = Event()

    def serve():
        candidate = p.gateway_candidates('ordinary')[0]
        assert p.gateway_permit(candidate)
        p._route_begin(candidate)
        p._route_end(candidate)
        p.gateway_record(candidate, True)
        p._record_usage(candidate, True, 25, {})
        assert p._probe_profile(candidate['id'])[0]
        assert p._route_overview()['rows'][0]['samples'] == 2
        done.set()

    p._probe = lambda _: (True, 'OK', 15)
    worker = Thread(target=serve, daemon=True)
    with p._apply_lock:
        worker.start()
        completed = done.wait(3)
    worker.join(3)
    assert completed and not worker.is_alive(), '网关或测速回调等待应用锁，可能与配置保存互锁'


def test_benchmark_probes_concurrently_reports_failures_and_does_not_move_pointer(router, monkeypatch):
    from agentconfigprofile import routing
    p = router
    p._route_strategy = 'latency'
    p._save_profiles(p._load_profiles() + [dict(profile('excluded'), in_failover_queue=False)])
    threads, seen = [], []
    sync = Barrier(2, timeout=3)
    release = Event()

    def spawn(**kwargs):
        threads.append(Thread(**kwargs))
        return threads[-1]

    def probe(llm):
        seen.append(llm['LLM_MODEL'])
        sync.wait()
        assert release.wait(3)
        return (True, 'OK', 60) if llm['LLM_MODEL'] == 'model-b' else (False, 'fixture', 2)

    monkeypatch.setattr(routing, 'Thread', spawn)
    p._probe = probe
    assert '已开始' in p._start_route_benchmark()
    assert '进行中' in p._start_route_benchmark()
    release.set()
    threads[0].join(5)
    assert not threads[0].is_alive() and len(threads) == 1
    assert sorted(seen) == ['model-a', 'model-b']
    summary = p._route_overview()
    assert not summary['running'] and '失败 1' in summary['message']
    assert [r['elapsed_ms'] for r in summary['rows']] == [None, 60]
    assert p._mode_state()['route_id'] == 'one' and picks(p) == ['two']


def test_benchmark_ignores_overwritten_profile_and_stopped_generation(router, monkeypatch):
    from agentconfigprofile import routing
    p = router
    p._toggle_queue('two')
    monkeypatch.setattr(routing, 'Thread', lambda target, args, **kw: Mock(start=lambda: target(*args)))

    def replace(_):
        p._save_profiles([profile('one', model='updated')])
        return True, 'OK', 17

    p._probe = replace
    p._start_route_benchmark()
    assert p._route_overview()['rows'][0]['samples'] == 0
    assert '跳过 1' in p._route_overview()['message']

    def cancel(_):
        p._stop_event.set()
        return True, 'OK', 1

    p._probe = cancel
    p._start_route_benchmark()
    assert p._route_overview()['rows'][0]['samples'] == 0
    assert not p._route_overview()['running']
