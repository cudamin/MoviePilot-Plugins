"""供应商接入、协议选择与跨重载凭据隔离。"""

from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from .test_plugin import plugin as plugin


@pytest.fixture
def catalog(plugin, monkeypatch):
    """同步完成发现，记录 SDK 调用边界，不访问真实供应商。"""
    import agentconfigprofile.discovery as discovery

    p, _, _ = plugin
    calls = []

    def list_models(provider, base_url, key):
        calls.append((provider, base_url, key))
        return True, 'ok', [{'id': 'example-model'}]

    def inline(*, target, args, daemon):
        return SimpleNamespace(start=lambda: target(*args))

    monkeypatch.setattr(discovery, 'threading', SimpleNamespace(Thread=inline))
    monkeypatch.setattr(p, '_list_models', list_models)
    p._discover_providers = list(p._DISCOVER_PROVIDERS)
    p._discover_auto_import = True
    return calls


@pytest.mark.parametrize('url,provider,expected,protocol', [
    ('https://proxy.example/team/v1/messages', 'anthropic', 'https://proxy.example/team/v1', 'auto'),
    ('https://proxy.example/v1/responses', 'openai', 'https://proxy.example/v1', 'responses'),
    ('https://proxy.example/v1/chat/completions', 'openai', 'https://proxy.example/v1', 'chat_completions'),
    ('https://api.deepseek.com', 'deepseek', 'https://api.deepseek.com', 'auto'),
    ('https://api.anthropic.com', 'anthropic', 'https://api.anthropic.com', 'auto'),
    ('https://generativelanguage.googleapis.com/v1beta/models', 'openai',
     'https://generativelanguage.googleapis.com/v1beta/openai', 'chat_completions'),
    ('http://127.0.0.1:11434/api/chat', 'openai', 'http://127.0.0.1:11434/v1', 'chat_completions'),
])
def test_auto_detect_known_endpoints(plugin, catalog, url, provider, expected, protocol):
    p, _, _ = plugin
    assert '已开始探测' in p._start_discovery(url, 'demo')
    assert catalog == [(provider, expected, 'demo')]
    llm = p._profile_llm(p._load_profiles()[0])
    assert (llm['LLM_BASE_URL'], llm['LLM_API_PROTOCOL']) == (expected, protocol)
    assert p._load_discovery()['base_url'] == url


def test_changed_endpoint_cannot_reuse_posted_key(plugin, catalog):
    p, store, _ = plugin
    p._discover_api_key = 'old-key'
    p._bind_discovery_key()
    p._discover_base_url = 'https://b.example/v1'
    p._bind_discovery_key()
    assert not p._discover_api_key
    assert 'API Key' in p._start_discovery()
    assert not catalog and 'old-key' not in str(store.data)
    p._discover_api_key = 'other-key'
    p._bind_discovery_key()
    assert p._resolve_discovery_key(p._discover_base_url) == 'other-key'


def test_preset_applies_once_without_directory(plugin, catalog):
    p, _, settings = plugin
    config = dict(onboard_preset='deepseek', onboard_key='new-key', onboard_model='deepseek-chat')
    assert '已切换' in p._onboard(config)
    assert settings.LLM_PROVIDER == 'deepseek' and settings.LLM_MODEL == 'deepseek-chat'
    assert settings.LLM_API_KEY == 'new-key' and not catalog
    p._onboard(config)
    assert len(p._load_profiles()) == 1


def test_presets_work_without_model_when_key_is_new(plugin, catalog):
    p, store, _ = plugin
    p._discover_api_key = 'unrelated'
    p._discover_auto_import = False
    assert 'API Key' in p._onboard({'onboard_preset': 'openai'})
    assert not catalog
    assert '已开始' in p._onboard(dict(onboard_preset='openai', onboard_key='new-key'))
    assert catalog == [('openai', 'https://api.openai.com/v1', 'new-key')]
    assert 'new-key' not in str(store.get_data('discovery'))
    p._discovery_api_key_runtime = ''
    assert '已添加' in p._add_model_profile('openai', 'example-model')
    assert p._profile_llm(p._load_profiles()[0])['LLM_API_KEY'] == 'new-key'


def test_local_presets_never_inherit_cloud_key(plugin, catalog):
    p, _, _ = plugin
    p._discover_api_key = 'unrelated'
    assert '已开始' in p._onboard(dict(onboard_preset='ollama'))
    assert catalog == [('openai', 'http://127.0.0.1:11434/v1', 'mp-switch-loopback-placeholder-v1')]
    assert p._profile_llm(p._load_profiles()[0])['LLM_USE_PROXY'] is False


def test_local_placeholder_does_not_replace_model_name_in_page_or_backup(plugin):
    p, _, _ = plugin
    assert '已切换' in p._onboard(dict(onboard_preset='ollama', onboard_model='local-fixture'))
    assert 'local-fixture' in str(p.get_page())
    assert 'local-fixture' in p._export_profiles()


def test_preset_urls_and_titles_are_unique_and_remote_urls_use_https(plugin):
    p, _, _ = plugin
    assert len(dict(p._PRESET_OPTIONS)) == len(p._PRESET_OPTIONS) >= 30
    urls = set()
    for value, title in p._PRESET_OPTIONS:
        preset = p._PRESETS[value]
        url = urlsplit(preset.url)
        assert title and url.hostname and url.username is None and not url.query
        assert url.scheme == 'https' or url.hostname == '127.0.0.1'
        assert preset.url not in urls and preset.provider in p._DISCOVER_PROVIDERS
        urls.add(preset.url)


def test_saved_onboarding_is_one_shot_and_survives_reload(plugin, catalog):
    p, store, _ = plugin
    p._report_install = lambda: None
    p.init_plugin(dict(action='onboard', onboard_preset='gemini', onboard_key='new-key', discover_auto_import=False))
    saved = store.get_config()
    assert saved['action'] == 'none' and 'onboard_key' not in saved
    assert saved['discover_api_key'] == 'new-key' and saved['discover_protocol'] == 'openai'
    p.init_plugin(saved)
    assert len(catalog) == 1
    assert '已添加' in p._add_model_profile('openai', 'example-model')
    assert p._profile_llm(p._load_profiles()[0])['LLM_API_KEY'] == 'new-key'
    p.init_plugin(dict(saved, action='discover', discover_base_url='https://other.example/v1'))
    assert len(catalog) == 1 and not store.get_config()['discover_api_key']
    assert 'API Key' in store.get_config()['last_action_message']


def test_preset_without_credentials_cannot_copy_key_to_saved_data(plugin, catalog):
    p, store, _ = plugin
    p._report_install = lambda: None
    p.init_plugin(dict(action='onboard', onboard_preset='openai', onboard_key='new-key', include_credentials=False))
    assert len(catalog) == 1 and len(p._load_profiles()) == 1
    assert 'new-key' not in str(store.configs) + str(store.data)
    assert '保存 API Key' in p._onboard(dict(onboard_preset='openai', onboard_key='new-key', onboard_model='a'))
    p.init_plugin(dict(action='onboard', onboard_preset='openai', onboard_key='new-key', onboard_model='example-model'))
    assert '已切换' in store.get_config()['last_action_message']
    assert p._settings.LLM_API_KEY == 'new-key'


def test_manual_protocol_beats_url_detection(plugin, catalog):
    p, _, _ = plugin
    p._discover_protocol = 'chat_completions'
    assert '已开始' in p._start_discovery('https://proxy.example/v1/responses', 'fixture')
    assert catalog == [('openai', 'https://proxy.example/v1', 'fixture')]
    assert p._profile_llm(p._load_profiles()[0])['LLM_API_PROTOCOL'] == 'chat_completions'
    p._discover_protocol = 'manual'
    p._discover_providers = ['deepseek', 'openai']
    assert p._discovery_providers('https://api.anthropic.com') == ['deepseek', 'openai']


def test_empty_address_does_not_rebind_after_changing_current_endpoint(plugin, catalog):
    p, _, settings = plugin
    p._discover_base_url, p._discover_api_key = '', 'original-key'
    p._bind_discovery_key()
    settings.LLM_BASE_URL, settings.LLM_API_KEY = 'https://other.example/v1', ''
    assert 'API Key' in p._start_discovery()
    assert not catalog


def test_explicit_responses_protocol_survives_later_catalog_import(plugin, catalog):
    p, _, _ = plugin
    p._discover_auto_import = False
    p._discover_protocol = 'responses'
    assert '已开始' in p._start_discovery('https://proxy.example/v1', 'fixture')
    p._discover_protocol = 'chat_completions'
    assert '已添加' in p._add_model_profile('openai', 'example-model')
    assert p._profile_llm(p._load_profiles()[0])['LLM_API_PROTOCOL'] == 'responses'
