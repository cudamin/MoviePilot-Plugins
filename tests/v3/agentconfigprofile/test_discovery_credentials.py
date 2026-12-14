"""
验证模型发现和结果导入不会把其他端点的密钥用于当前地址。
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

import pytest

from . import test_plugin as regression
from .test_plugin import PLUGIN_ID, profile


@pytest.fixture(name="plugin")
def discovery_plugin(monkeypatch):
    """
    使用内存配置和数据存储，避免实际网络与持久化副作用。
    """
    return regression.plugin.__wrapped__(monkeypatch)


@pytest.fixture
def assembled_provider_runtime():
    """为目录集成用例注册宿主同款 provider runtime，并恢复原注册状态。"""
    from app.agent.llm.gateway import register_llm_provider_runtime
    from app.agent.llm.provider import LLMProviderManager

    previous = register_llm_provider_runtime(lambda: LLMProviderManager())
    try:
        yield
    finally:
        register_llm_provider_runtime(previous)


@pytest.fixture
def recording_endpoint():
    """启动一个只在回环地址响应的模型目录端点。"""
    requests = []

    class Handler(BaseHTTPRequestHandler):
        """记录请求头并返回端点独有的测试模型。"""

        def do_GET(self):
            requests.append({
                "path": self.path,
                "authorization": self.headers.get("Authorization"),
                "x_api_key": self.headers.get("x-api-key"),
            })
            body = json.dumps({"data": [{
                "id": "private-endpoint-model", "object": "model", "display_name": "Private Model",
            }], "has_more": False}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/v1", requests
    finally:
        server.shutdown()
        thread.join(timeout=2)
        server.server_close()


@pytest.mark.parametrize("key_source", ["runtime", "configured"])
def test_discovery_rejects_key_bound_to_another_endpoint(plugin, key_source):
    """
    地址改变后不得复用之前的发现密钥或配置中的发现密钥。
    """
    p, _store, _settings = plugin
    if key_source == "runtime":
        p._discovery_api_key_runtime = "key-for-a"
        p._discovery_base_url_runtime = "https://a.example/v1"
    else:
        p._discover_api_key = "key-for-a"
        p._discover_base_url = "https://a.example/v1"

    assert p._resolve_discovery_key("https://b.example/v1") == ""


@pytest.mark.parametrize("key_source", ["runtime", "configured"])
def test_discovery_keeps_key_for_its_own_endpoint(plugin, key_source):
    """
    同一端点仍可复用所属密钥，避免阻断正常的重复发现和导入。
    """
    p, _store, _settings = plugin
    if key_source == "runtime":
        p._discovery_api_key_runtime = "key-for-a"
        p._discovery_base_url_runtime = "https://a.example/v1"
    else:
        p._discover_api_key = "key-for-a"
        p._discover_base_url = "https://a.example/v1"

    assert p._resolve_discovery_key("https://a.example/v1") == "key-for-a"


def test_explicit_key_and_current_endpoint_keep_working(plugin):
    """
    用户显式传入的密钥优先，同一当前系统端点仍可继承系统密钥。
    """
    p, _store, settings = plugin
    p._discovery_api_key_runtime = "key-for-a"
    p._discovery_base_url_runtime = "https://a.example/v1"

    assert p._resolve_discovery_key("https://b.example/v1", "key-for-b") == "key-for-b"
    assert p._resolve_discovery_key(settings.LLM_BASE_URL) == settings.LLM_API_KEY


def test_discovered_models_cannot_inherit_previous_endpoint_key(plugin):
    """
    B 的模型结果不能因残留 A 的发现密钥而生成带 A 凭据的配置。
    """
    p, store, _settings = plugin
    p._discovery_api_key_runtime = "key-for-a"
    p._discovery_base_url_runtime = "https://a.example/v1"
    store.data[(PLUGIN_ID, "discovery")] = {
        "status": "done", "base_url": "https://b.example/v1",
        "providers": {"openai": {"ok": True, "models": [{"id": "model-b"}]}},
    }

    result = p._import_discovered()

    assert "导入失败" in result
    assert not store.data.get((PLUGIN_ID, "profiles"))


def test_template_without_endpoint_key_is_not_sent_to_discovery_fallback(plugin, monkeypatch):
    p, store, _settings = plugin
    store.data[(PLUGIN_ID, "profiles")] = [profile("key-owner", base_url="", key="sk-template-a")]
    p._discover_base_url = "https://other.example/v1"
    threads = []

    class CapturedThread:
        """记录是否尝试启动模板探测，避免访问网络。"""

        def __init__(self, *, target, args, daemon=None, **_options):
            self.target, self.args, self.daemon = target, args, daemon

        def start(self):
            """仅记录任务，不执行外部请求。"""
            threads.append((self.target, self.args))

    import agentconfigprofile.discovery as discovery_module

    monkeypatch.setattr(discovery_module, "threading", SimpleNamespace(Thread=CapturedThread))

    result = p._start_discovery(pid="key-owner")

    assert "API Key" in result or "地址" in result
    assert threads == []


def test_auto_import_uses_its_discovery_snapshot_until_task_finishes(plugin, monkeypatch):
    p, store, _settings = plugin
    p._discover_auto_import = True
    p._discover_providers = ["openai"]
    p._discover_limit = 0
    p._discover_smart_match = False
    p._list_models = lambda _provider, _url, _key: (
        True, "ok", [{"id": "model-a", "context_tokens_k": 32}])
    original_import = p._import_discovered
    attempted_start = []
    provider_b = {"status": "done", "base_url": "https://endpoint-b.example/v1", "providers": {
        "openai": {"ok": True, "models": [{"id": "model-b"}]}}}

    class InterleavingThread:
        """模拟另一发现任务完成并写共享状态。"""

        def __init__(self, *, target, args, daemon=None, **_options):
            self.target, self.args, self.daemon = target, args, daemon

        def start(self):
            """把并发任务的完成目录放入内存存储，不发起请求。"""
            attempted_start.append(True)
            store.data[(PLUGIN_ID, "discovery")] = provider_b

    import agentconfigprofile.discovery as discovery_module

    monkeypatch.setattr(discovery_module, "threading", SimpleNamespace(Thread=InterleavingThread))

    def interleaved_import(provider_filter="", api_key="", discovery=None):
        result = p._start_discovery("https://endpoint-b.example/v1", "sk-endpoint-b")
        attempted_start.append(result)
        if discovery is None:
            return original_import(provider_filter, api_key)
        return original_import(provider_filter, api_key, discovery=discovery)

    monkeypatch.setattr(p, "_import_discovered", interleaved_import)
    p._discovery_worker("https://endpoint-a.example/v1", "sk-endpoint-a",
                        p._generation, p._stop_event)

    profiles = store.data[(PLUGIN_ID, "profiles")]
    assert [p["snapshot"]["llm"]["LLM_MODEL"] for p in profiles] == ["model-a"]
    assert profiles[0]["snapshot"]["llm"]["LLM_BASE_URL"] == "https://endpoint-a.example/v1"
    assert profiles[0]["snapshot"]["llm"]["LLM_API_KEY"] == "sk-endpoint-a"
    assert attempted_start == ["探测正在进行中，请稍后刷新查看结果"]
    assert store.data[(PLUGIN_ID, "discovery")]["base_url"] == "https://endpoint-a.example/v1"


def test_anthropic_discovery_uses_the_custom_endpoint_and_keeps_profile_provider(
        plugin, recording_endpoint, assembled_provider_runtime):
    p, _store, settings = plugin
    base_url, requests = recording_endpoint
    settings.LLM_USE_PROXY = False
    ok, _message, models = p._list_models("anthropic", base_url, "sk-private-endpoint")

    assert ok
    assert [model["id"] for model in models] == ["private-endpoint-model"]
    assert requests == [{"path": "/v1/models", "authorization": None,
                         "x_api_key": "sk-private-endpoint"}]
    snapshot = p._model_snapshot("anthropic", base_url, "sk-private-endpoint", models[0])
    assert snapshot["snapshot"]["llm"]["LLM_PROVIDER"] == "anthropic"


@pytest.mark.parametrize("temperature", [0, None])
def test_discovery_snapshot_preserves_zero_and_unset_temperature(plugin, temperature):
    p, _store, settings = plugin
    settings.LLM_TEMPERATURE = temperature

    snapshot = p._model_snapshot("openai", "https://a.example/v1", "sk-a", {"id": "model-a"})

    assert snapshot["snapshot"]["llm"]["LLM_TEMPERATURE"] == temperature


def test_proxy_discovery_defaults_to_the_real_route_and_does_not_leak_its_key(
        plugin, monkeypatch, recording_endpoint, assembled_provider_runtime):
    p, store, settings = plugin
    base_url, requests = recording_endpoint
    settings.LLM_USE_PROXY = False
    store.data[(PLUGIN_ID, "profiles")] = [profile(
        "route", provider="openai", model="route-model", base_url=base_url, key="sk-route-private")]
    p._discover_base_url = ""
    p._discover_api_key = ""
    p._discover_providers = ["openai"]

    class FakeGateway:
        """为路由测试提供固定的本机代理连接。"""

        def start(self):
            """返回可被代理模式发布的连接资料。"""
            return {"base_url": "http://127.0.0.1:21999/v1", "api_key": "gateway-token"}

        def stop(self):
            """满足模式切换的网关关闭接口。"""

    class InlineThread:
        """同步运行发现任务，确保测试读取到完成状态。"""

        def __init__(self, *, target, args=(), daemon=None, **_options):
            self.target, self.args, self.daemon = target, args, daemon

        def start(self):
            """在当前测试线程执行目标任务。"""
            self.target(*self.args)

    import agentconfigprofile.discovery as discovery_module

    p._gateway_factory = FakeGateway
    monkeypatch.setattr(discovery_module, "threading", SimpleNamespace(Thread=InlineThread))
    p._activate_mode("route")

    result = p._start_discovery()
    assert "已开始探测" in result
    discovery = store.data[(PLUGIN_ID, "discovery")]
    assert discovery["status"] == "done"
    assert discovery["base_url"] == base_url
    assert [item["id"] for item in discovery["providers"]["openai"]["models"]] == [
        "private-endpoint-model"]
    assert requests == [{"path": "/v1/models", "authorization": "Bearer sk-route-private",
                         "x_api_key": None}]

    rejected = p._start_discovery("https://other.example/v1")
    assert "API Key" in rejected
    assert len(requests) == 1
