"""模型地址与大目录回归。"""

import pytest

from .test_plugin import plugin as plugin


@pytest.mark.parametrize('suffix,expected', [
    ('/v1/chat/completions/', '/v1'), ('/v4/models', '/v4'), ('/v1/responses', '/v1'),
    ('/v1/messages', '/v1'), ('/v4', '/v4'), ('/models/custom', '/models/custom'),
    ('/v1/models?version=1', '/v1/models?version=1'),
])
def test_pasted_endpoint_used_for_catalog_and_profile(plugin, suffix, expected):
    p, _, _ = plugin
    root = 'https://example.org/tenant'
    calls = []
    def catalog(provider, url, key):
        calls.append(url)
        return True, 'ok', [{'id': 'demo'}]

    p._list_models = catalog
    p._discover_auto_import = True
    p._discovery_worker(root + suffix, 'fixture', p._generation, p._stop_event)
    assert calls == [root + expected]
    assert p._load_discovery()['base_url'] == root + suffix
    assert p._profile_llm(p._load_profiles()[0])['LLM_BASE_URL'] == root + expected


def test_catalog_beyond_200_and_filtered_preview(plugin, monkeypatch):
    from app.agent.llm.helper import LLMHelper
    p, _, _ = plugin

    async def catalog(*args, **kwargs):
        return [{'id': f'x-{i}'} for i in range(220)] + [{'id': 'target'}, {'id': 'target', 'context_tokens_k': 42}]

    monkeypatch.setattr(LLMHelper, 'get_models', catalog)
    p._whitelist = ['TARGET']
    p._discover_auto_import = True
    p._discovery_worker(p._discover_base_url, 'fixture', p._generation, p._stop_event)
    data = p._load_discovery()
    assert data['providers']['openai']['count'] == 221
    assert p._profile_llm(p._load_profiles()[0])['LLM_MAX_CONTEXT_TOKENS'] == 42
    assert '添加模型 target' in str(p._discovery_card(data, str))
    p._whitelist, p._discover_filter = [], '^target$'
    assert '添加模型 target' in str(p._discovery_card(data, str))
    assert '已导入 0 个模板，跳过 1 个已存在' in p._import_discovered(api_key='fixture')


def test_invalid_filter_never_imports_unfiltered(plugin):
    p, _, _ = plugin
    p._discover_filter = '['
    data = {'providers': {'openai': {'ok': True, 'models': [{'id': 'a'}]}}}
    assert '正则' in p._import_discovered(api_key='fixture', discovery=data)
    assert not p._load_profiles()
    p._whitelist = ['A']
    assert '已导入 1 个' in p._import_discovered(api_key='fixture', discovery=data)
