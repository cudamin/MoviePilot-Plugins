"""网关用量采样、定价、持久化和脱敏。"""

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from agentconfigprofile import usage
from agentconfigprofile.profiles import ProfileMixin
from agentconfigprofile.views import ViewMixin

from .test_plugin import FakeSettings, FakeStore, llm


@pytest.fixture
def meter():
    class Meter(usage.UsageMixin, ProfileMixin, ViewMixin, FakeStore):
        DATA_KEY_PROFILES = 'profiles'

    plugin = Meter()
    plugin._lock = threading.RLock()
    plugin._settings = FakeSettings()
    plugin._usage_prices = 'openai:gpt-a=2,10\nUSD/CNY=7.2\nbudget=0.001'
    plugin._route_sample = Mock()
    return plugin


def _candidate(pid='fixture', model='gpt-a', key='sk-a'):
    return {'id': pid, 'llm': llm(model=model, key=key), 'name': 'private name'}


@pytest.mark.parametrize('raw,expected', [
    ({'input_tokens': 90, 'output_tokens': 20, 'cache_read_input_tokens': 8, 'cache_creation_input_tokens': 2},
     (100, 20, 120, 8, 0)),
    ({'usageMetadata': {'promptTokenCount': 100, 'candidatesTokenCount': 15, 'thoughtsTokenCount': 5,
                        'cachedContentTokenCount': 10}}, (100, 20, 120, 10, 5)),
    ({'usage': {'prompt_tokens': 100, 'completion_tokens': 20, 'prompt_tokens_details': {'cached_tokens': 10},
                'completion_tokens_details': {'reasoning_tokens': 8}}}, (100, 20, 120, 10, 8)),
    (SimpleNamespace(usage=SimpleNamespace(prompt_tokens=100, completion_tokens=20)), (100, 20, 120, 0, 0)),
    (SimpleNamespace(usage_metadata={'input_tokens': 100, 'output_tokens': 20, 'input_token_details': {'cache_read': 10}},
                     response_metadata={'token_usage': {'prompt_tokens': 123}}), (100, 20, 120, 10, 0)),
    (SimpleNamespace(response_metadata={'token_usage': {'prompt_tokens': 5, 'total_tokens': 13}}), (5, None, 13, 0, 0)),
    ({'total_tokens': 0}, (None, None, 0, 0, 0)),
    ({'prompt_tokens': True, 'completion_tokens': -20, 'total_tokens': 'free'}, (None, None, None, 0, 0)),
    (None, (None, None, None, 0, 0)),
])
def test_usage_sources_do_not_double_count(raw, expected):
    assert usage._token_counts(raw) == expected


def test_prices_prioritize_provider_specific_model_and_reject_invalid(meter):
    meter._usage_prices = ('# sample\n*=2,3\nopenai:*=4,5\ngpt-a=6，7\nopenai:gpt-a=0,1\n'
                           'broken\ninvalid=nan,1\nwrong=1,inf\nnegative=0,-1\nbudget=-2\nUSD/CNY=0')
    assert meter._usage_price(_candidate()) == (0, 1)
    assert meter._usage_price(_candidate(model='gpt-b')) == (4, 5)
    assert meter._usage_price({'llm': llm('other', 'gpt-a')}) == (6, 7)
    assert meter._usage_price({'llm': llm('other', 'gpt-b')}) == (2, 3)
    assert '6、7、8、9、10、11' in str(meter._usage_panel())


def test_success_fail_cancel_and_missing_usage_are_independent(meter):
    candidate = _candidate()
    meter._record_usage(candidate, None, 30, None)
    assert not meter.data and not meter._route_sample.called
    assert '近 30 天暂无网关调用' in str(meter._usage_panel())
    meter._record_usage(candidate, True, 100, {'prompt_tokens': 1000, 'completion_tokens': 520}, 7)
    meter._route_sample.assert_called_once_with(candidate, True, 100, first_token_ms=7)
    meter._record_usage(candidate, False, 300, None, error='timeout')
    meter._record_usage(candidate, False, 200, {'total_tokens': 10}, error='429 private message')
    meter._record_usage(candidate, True, 200, None)
    assert meter._route_sample.call_count == 4
    total, models = meter._usage_summary()[1]
    assert len(models) == 1
    assert (total['attempts'], total['failed'], total['priced'], total['first_n']) == (4, 2, 1, 1)
    assert total['tokens'] == 1530 and total['cost'] == pytest.approx(.0072)
    panel = str(meter._usage_panel())
    for label in ('¥0.007200 / $0.001000（1/4 次）', '达到预算', '超时 1 · 限流 1', '成功率 50.0%',
                  '平均耗时 200 ms · 平均首字 7 ms', 'Token 1,530（2/4）'):
        assert label in panel
    assert 'private' not in str(meter.data)


def test_rate_change_never_reprices_old_requests(meter):
    payload = {'input_tokens': 1000, 'output_tokens': 0}
    meter._record_usage(_candidate(), True, 10, payload)
    meter._usage_prices = 'gpt-a=1,0'
    meter._record_usage(_candidate(), True, 10, payload)
    meter._usage_prices = ''
    meter._record_usage(_candidate(), True, 10, payload)
    total, _ = meter._usage_summary()[7]
    assert total['cost'] == pytest.approx(.003)
    assert total['priced'] == 2


def test_concurrent_requests_persist_and_redact(meter):
    secret = 'sk-sensitive'
    candidate = _candidate('fixture', 'model-' + secret, secret)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda i: meter._record_usage(candidate, True, i, {'total_tokens': 2, 'content': 'sensitive'}),
                      range(80)))
    serialized = json.dumps(list(meter.data.values()))
    assert 'sensitive' not in serialized and 'example' not in serialized
    snapshot = type(meter)()
    snapshot.data = meter.data
    snapshot._lock = threading.RLock()
    total, _ = snapshot._usage_summary()[30]
    assert (total['attempts'], total['tokens']) == (80, 160)


def test_daily_limits_and_rolling_window(meter, monkeypatch):
    clock = SimpleNamespace(today=lambda: day)
    monkeypatch.setattr(usage, 'date', clock)
    meter._USAGE_LIMIT = 2
    day = date(2025, 12, 10)
    for _ in range(35):
        for pid in ('a', 'b', 'c', 'd'):
            meter._record_usage(_candidate(pid), True, 2, None)
        day += timedelta(days=1)
    day -= timedelta(days=1)
    assert len(meter.get_data('usage_history')) == 29
    for length, (total, models) in meter._usage_summary().items():
        assert total['attempts'] == 4 * length and len(models) == 3
        assert models['other']['attempts'] == length * 2
    day += timedelta(days=31)
    assert meter._usage_summary()[30][0]['attempts'] == 0


def test_missing_usage_and_storage_failure_do_not_break_routing(meter):
    meter._record_usage(_candidate(), True, float('nan'), None)
    panel = str(meter._usage_panel())
    assert '未估算' in panel and 'Token —' in panel and '平均耗时 —' in panel
    meter.save_data = Mock(side_effect=RuntimeError('failed'))
    meter._record_usage(_candidate(), False, 100, None)
    assert meter._route_sample.call_count == 2
    assert meter._usage_summary()[1][0]['attempts'] == 1


def test_bad_row_or_storage_outage_keeps_page_usable(meter):
    meter._record_usage(_candidate(), True, 100, {'total_tokens': 2})
    data = meter.get_data('usage_day')
    data['rows'].update(bad={'attempts': 'oops'}, extra=None, invalid={'cost': float('inf')})
    meter.save_data('usage_day', data)
    assert 'Token 2' in str(meter._usage_panel())
    meter.get_data = Mock(side_effect=RuntimeError('temporary outage'))
    assert '暂时不可用' in str(meter._usage_panel())


def test_failed_day_rollover_does_not_duplicate_history(meter, monkeypatch):
    day = date(2025, 12, 31)
    monkeypatch.setattr(usage, 'date', SimpleNamespace(today=lambda: day))
    meter._record_usage(_candidate(), True, 12, {'input_tokens': 100, 'output_tokens': 80})
    day += timedelta(days=1)
    save = meter.save_data

    def fail_current(key, data):
        if key == 'usage_day':
            raise RuntimeError('interrupted')
        save(key, data)

    meter.save_data = fail_current
    meter._record_usage(_candidate(), True, 0, None)
    assert meter._usage_summary()[7][0]['attempts'] == 1
    meter.save_data = save
    meter._record_usage(_candidate(), True, 10, {'input_tokens': 100, 'output_tokens': 80})
    assert meter._usage_summary()[1][0]['tokens'] == 180
    assert meter._usage_summary()[7][0]['tokens'] == 360
