"""4.0 表单生命周期、自动识别、网关分配和备份的跨模块回归。"""

import asyncio
import json
from copy import deepcopy
from unittest.mock import Mock

import pytest
from agentconfigprofile.onboarding import OnboardingMixin
from langchain_core.messages import AIMessage, AIMessageChunk

from .test_forms import ONCE
from .test_gateway import MemoryLLM, events, gateway_class, request
from .test_plugin import plugin as plugin
from .test_plugin import profile
from .test_views import actions, nodes, visible_text


@pytest.fixture
def instance(plugin):
    p, store, settings = plugin
    p._report_install = Mock()
    p.init_plugin({'enabled': True, 'notify': False})
    return p, store, settings


def test_reset_before_side_effect_and_reject_combined_save(instance):
    p, store, settings = instance
    p._catalog_batch = Mock()
    p._onboard = Mock()
    submitted = dict(store.get_config(), **ONCE)
    submitted.update(action='onboard', onboard_key='private-value', batch_action='delete',
                     batch_selection=['not-used'], batch_confirm=True)
    store.update_config(submitted)
    p.init_plugin(submitted)
    assert not p._catalog_batch.called and not p._onboard.called and not settings.writes
    assert '一次只能' in store.get_config()['last_action_message']
    assert not store.get_config().keys() & ONCE.keys()
    assert 'private-value' not in str(store.configs)

    def interrupted(*args, **kwargs):
        assert not store.get_config().keys() & ONCE.keys()
        raise RuntimeError('模拟中断')

    p._catalog_batch.side_effect = interrupted
    submitted.update(action='none')
    store.update_config(submitted)
    p.init_plugin(submitted)
    assert '模拟中断' in store.get_config()['last_action_message']
    p.init_plugin(store.get_config())
    p._catalog_batch.assert_called_once_with('delete', ['not-used'], confirmed=True)


def test_failed_reset_aborts_batch(instance):
    p, _, settings = instance
    p.update_config = Mock(return_value=False)
    p._catalog_batch = Mock()
    with pytest.raises(RuntimeError, match='写入'):
        p.init_plugin({'batch_selection': ['p1'], 'batch_action': 'apply'})
    assert not p._catalog_batch.called and not settings.writes


def test_reposting_stale_discovery_form_never_rebinds_previous_key(instance):
    p, store, _ = instance
    p.init_plugin(dict(discover_base_url='https://old.example', discover_api_key='old-secret'))
    stale = dict(store.get_config(), discover_base_url='https://new.example')
    for _ in range(2):
        p.init_plugin(stale.copy())
        assert not p._discover_api_key and not p._resolve_discovery_key('https://new.example')


def test_limit_error_is_classified_from_sdk_type_without_error_text(instance):
    p, store, _ = instance
    p._record_usage({'id': 'a', 'llm': {}}, False, 42, None, error='RateLimitError')
    assert p._usage_summary()[1][0]['limited'] == 1
    assert 'RateLimitError' not in str(store.data)


def test_scheduled_benchmark_is_opt_in_and_follows_current_mode(instance):
    p, _, _ = instance
    p.init_plugin({'enabled': True, 'route_benchmark': 'false'})
    assert not p._route_benchmark
    p._gateway = object()
    p._auto_failover = True
    p._mode_state().update(active='route', attached=True, route_id='a')
    p.health_check_job = Mock(return_value='ok')
    p._start_route_benchmark = Mock()
    check = p.get_service()[0]['func']
    assert check() == 'ok' and not p._start_route_benchmark.called
    p._route_benchmark = True
    check()
    p._start_route_benchmark.assert_called_once_with(exclude='a', revision=p.gateway_mode_revision(), generation=p._generation)
    p.health_check_job.side_effect = lambda: p._mode_state().update(active='stack')
    check()
    assert p._start_route_benchmark.call_count == 1 and not p.get_service()


def test_preview_confirm_and_history_are_scoped_to_templates(instance):
    p, store, settings = instance
    doc = json.dumps([profile('external', name='imported', key='untrusted')])
    p.init_plugin({'backup_action': 'import', 'backup_input': doc, 'backup_confirm': 'false'})
    assert '预览' in store.get_config()['last_action_message'] and not p._load_profiles()
    p.init_plugin({'backup_action': 'import', 'backup_input': doc, 'backup_confirm': True})
    made, = p._load_profiles()
    assert made['id'] != 'external' and not p._in_failover_queue(made)
    assert 'untrusted' not in str(store.configs) + str(store.data)
    first, = p._backup_versions()
    p.init_plugin({'backup_action': 'restore', 'backup_version': first['id']})
    assert '回滚预览' in store.get_config()['last_action_message'] and len(p._load_profiles()) == 1
    p.init_plugin({'backup_action': 'restore', 'backup_version': first['id'], 'backup_confirm': True})
    assert '已回滚' in store.get_config()['last_action_message'] and not p._load_profiles()
    assert not settings.writes


def test_backup_post_scoped_export_and_invalid_payload(instance):
    p, store, settings = instance
    p._save_profiles([profile('a', name='first'), profile('b', name='second')])
    state = deepcopy(store.data)
    data = p.api_backup({'action': 'export', 'ids': ['b']}, settings.API_TOKEN)
    assert data.success and 'LLM_API_KEY' not in data.data['json']
    assert [r['name'] for r in json.loads(data.data['json'])['profiles']] == ['second']
    for bad in ({}, {'action': 'import', 'json': 'invalid'}, {'action': 'export', 'password': 1},
                {'action': 'export', 'password': 'short'}, {'action': 'export', 'ids': ['absent']}):
        assert not p.api_backup(bad, settings.API_TOKEN).success
    assert store.data == state and not settings.writes


def test_favorite_listing_and_form_remain_read_only(instance):
    p, store, settings = instance
    p._save_profiles([profile('a', name='first'), profile('b', name='second')])
    assert p.api_favorite('b', settings.API_TOKEN).success
    state = deepcopy(store.data)
    fields, defaults = p.get_form()
    field, = [n for n in nodes(fields) if n.get('props', {}).get('model') == 'batch_selection']
    assert field['component'] == 'VAutocomplete' and field['props']['multiple']
    assert field['props']['items'][0]['title'].startswith('★ 模板') and defaults['batch_selection'] == []
    page = p.get_page()
    assert '★ 收藏' in visible_text(page) and len(actions(page, 'benchmark')) == 1
    assert [n['text'] for n, _ in actions(page, 'favorite')] == ['收藏', '取消收藏']
    assert state == store.data and not settings.writes


@pytest.mark.parametrize('preset_id', list(OnboardingMixin._PRESETS))
def test_every_preset_applies_only_the_selected_endpoints_credentials(instance, preset_id):
    p, store, settings = instance
    preset = p._PRESETS[preset_id]
    initial = store.get_config()
    initial.update(action='onboard', onboard_preset=preset_id, onboard_key='fixture-for-' + preset_id,
                   onboard_model='agent-sample')
    p.init_plugin(initial)
    made, = p._load_profiles()
    assert settings.LLM_BASE_URL == preset.url and settings.LLM_PROVIDER == preset.provider
    assert settings.LLM_MODEL == 'agent-sample' and settings.LLM_API_KEY == initial['onboard_key']
    assert p._profile_llm(made)['LLM_API_KEY'] == initial['onboard_key']
    assert initial['onboard_key'] not in p._export_profiles()
    assert p._resolve_discovery_key('https://another.example/v1') == ''
    assert 'onboard_key' not in store.get_config() and store.get_config()['action'] == 'none'


@pytest.mark.parametrize('style', ['chat/completions', 'responses'])
@pytest.mark.parametrize('stream', [False, True])
def test_meter_records_real_gateway_attempts_once_and_never_replays_output(instance, style, stream):
    p, _, _ = instance
    p._usage_prices = '*=2,4'
    p._auto_failover = True
    p._save_profiles([profile('a', name='slow'), profile('b', name='ready')])
    p._mode_state().update(active='route', attached=True, route_id='a')
    calls = []

    def factory(selected, _options):
        calls.append(selected['id'])
        if selected['id'] == 'a':
            return MemoryLLM(reply=TimeoutError(), chunks=[TimeoutError()])
        usage = dict(input_tokens=5, output_tokens=3, total_tokens=8)
        return MemoryLLM(reply=AIMessage(content='OK', usage_metadata=usage),
                         chunks=[AIMessageChunk(content='OK'), AIMessageChunk(content='', usage_metadata=usage)])

    gateway = gateway_class()(p, transport_factory=factory)
    body = {'input': 'hi'} if style == 'responses' else {'messages': [{'role': 'user', 'content': 'hi'}]}
    body.update(model='mp-switch-route', stream=stream)
    result = asyncio.run(request(gateway, path='/v1/' + style, payload=body))
    assert result.status_code == 200 and 'OK' in result.text and calls == ['a', 'b']
    if stream:
        assert events(result)
    total = p._usage_summary()[1][0]
    assert (total['attempts'], total['failed'], total['tokens'], total['first_n']) == (2, 1, 8, int(stream))
    assert total['cost'] == pytest.approx(.000022) and p._mode_state()['route_id'] == 'b'
    assert all(r['inflight'] == 0 and r['samples'] == 1 for r in p._route_overview()['rows'])
