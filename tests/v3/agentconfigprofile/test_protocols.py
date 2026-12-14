"""网关跨协议请求和上下游结算，不访问真实供应商。"""

import asyncio
from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage, AIMessageChunk

from .test_gateway import (
    MemoryLLM,
    PluginPort,
    candidate,
    chat_payload,
    events,
    gateway_class,
    request,
)


def monitored(*routes):
    plugin = PluginPort(list(routes) or None)
    plugin.activity, plugin.usage = [], []
    plugin._route_begin = lambda item: plugin.activity.append(('start', item['id']))
    plugin._route_end = lambda item: plugin.activity.append(('end', item['id']))

    def record(item, success, elapsed_ms, usage, first_token_ms=None, error=''):
        plugin.usage.append((item['id'], success, elapsed_ms, usage, first_token_ms, error))

    plugin._record_usage = record
    return plugin


def run(plugin, *models, response_api=False, **payload):
    models = iter(models)
    gateway = gateway_class()(plugin, transport_factory=lambda *_: next(models))
    if response_api:
        return asyncio.run(request(gateway, payload={'model': 'public', **payload}, path='/v1/responses'))
    return asyncio.run(request(gateway, payload=chat_payload(**payload)))


def test_meter_per_attempt_and_failover():
    plugin = monitored(candidate(), candidate('backup'))
    usage = {'input_tokens': 5, 'output_tokens': 3, 'total_tokens': 8}
    reply = AIMessage(content='ok', usage_metadata=usage)
    result = run(plugin, MemoryLLM(reply=TimeoutError('api_key detail')), MemoryLLM(reply=reply))
    assert result.status_code == 200
    assert plugin.activity == [('start', 'primary'), ('end', 'primary'), ('start', 'backup'), ('end', 'backup')]
    failed, success = plugin.usage
    assert failed[:2] == ('primary', False) and failed[-1] == 'TimeoutError'
    assert success[:2] == ('backup', True) and success[3] == result.json()['usage'] and success[2] >= 0


@pytest.mark.parametrize('broken', [True, False])
def test_stream_partial_usage_and_disconnect(broken):
    plugin = monitored(candidate(LLM_PROVIDER='anthropic'))
    parts = [AIMessageChunk(content='', usage_metadata={'input_tokens': 9, 'output_tokens': 0, 'total_tokens': 9}),
             AIMessageChunk(content='ok'),
             AIMessageChunk(content='', usage_metadata={'input_tokens': 0, 'output_tokens': 3, 'total_tokens': 3})]
    if broken:
        parts.append(ValueError('api_key detail'))
    result = run(plugin, MemoryLLM(chunks=parts), stream=True)
    assert ('upstream_stream_error' in result.text) is broken
    assert plugin.activity == [('start', 'primary'), ('end', 'primary')]
    usage, = plugin.usage
    assert usage[1] is (not broken) and 0 <= usage[4] <= usage[2]
    assert usage[3] == {'prompt_tokens': 9, 'completion_tokens': 3, 'total_tokens': 12}
    assert usage[5] == ('ValueError' if broken else '')


def test_responses_input_and_output_tools_and_image():
    plugin = monitored()
    model = MemoryLLM(reply=AIMessage(content='answer', tool_calls=[{'name': 'find', 'id': 'c2', 'args': {'n': 1}}]))
    result = run(plugin, model, response_api=True, instructions='system', max_output_tokens=20, input=[
        {'role': 'user', 'content': [{'type': 'input_text', 'text': 'hi'},
                                     {'type': 'input_image', 'image_url': 'data:image/jpeg;base64,QQ=='}]},
        {'type': 'function_call', 'name': 'find', 'arguments': '{}', 'call_id': 'c1'},
        {'type': 'function_call_output', 'call_id': 'c1', 'output': 'done'}],
        tools=[{'type': 'function', 'name': 'find', 'parameters': {'type': 'object'}}])
    assert result.status_code == 200
    assert model.messages[0].content == 'system' and model.messages[1].content[1]['type'] == 'image_url'
    assert model.messages[2].tool_calls[0]['id'] == model.messages[3].tool_call_id == 'c1'
    assert model.options['max_tokens'] == 20 and model.tools[0]['function']['name'] == 'find'
    message, tool = result.json()['output']
    assert message['content'][0]['text'] == 'answer' and tool['arguments'] == '{"n":1}' and tool['call_id'] == 'c2'


def test_responses_stream_events():
    plugin = monitored()
    model = MemoryLLM(chunks=[AIMessageChunk(content='A'), AIMessageChunk(content='B'), AIMessageChunk(
        content='', usage_metadata={'input_tokens': 8, 'output_tokens': 3, 'total_tokens': 11})])
    result = run(plugin, model, response_api=True, input='hello', stream=True)
    assert result.status_code == 200 and result.headers['content-type'].startswith('text/event-stream')
    items = events(result)
    assert items[0]['type'] == 'response.created' and items[-1]['type'] == 'response.completed'
    assert [i['sequence_number'] for i in items] == list(range(len(items)))
    assert [i['delta'] for i in items if i['type'] == 'response.output_text.delta'] == ['A', 'B']
    assert items[-1]['response']['output'][0]['content'][0]['text'] == 'AB'
    assert items[-1]['response']['usage']['input_tokens'] == 8
    assert plugin.usage[0][3]['total_tokens'] == 11


@pytest.mark.parametrize('payload', [{'input': 'hi', 'previous_response_id': 'expired'},
                                     {'input': [{'type': 'file_search_call'}]},
                                     {'input': 'hello', 'tools': [{'type': 'web_search'}]},
                                     {'input': [{'role': 'user', 'content': [42]}]}])
def test_unsupported_state_and_tools_rejected_before_candidate(payload):
    plugin = monitored()
    result = run(plugin, response_api=True, **payload)
    assert result.status_code == 400 and not plugin.activity


def test_native_anthropic_adapter_owns_base_and_tool_options(monkeypatch):
    from app.agent.llm.helper import LLMHelper

    model = MemoryLLM()
    model.max_retries, model.request_timeout = 3, None
    captured = {}

    async def create(**options):
        captured.update(options)
        return model

    monkeypatch.setattr(LLMHelper, 'get_llm', create)
    plugin = monitored(candidate(LLM_PROVIDER='anthropic', LLM_BASE_URL='https://demo.example/org/v1/messages'))
    gateway = gateway_class()(plugin)
    result = asyncio.run(request(gateway, payload=chat_payload(
        tools=[{'type': 'function', 'function': {'name': 'find', 'parameters': {'type': 'object'}}}],
        tool_choice={'type': 'function', 'function': {'name': 'find'}}, stop='end', presence_penalty=0.1, max_tokens=9)))
    assert result.status_code == 200
    assert captured['provider'] == 'anthropic-compatible' and captured['base_url'] == 'https://demo.example/org'
    assert model.tool_choice == {'type': 'tool', 'name': 'find'}
    assert model.options == {'stop': ['end'], 'max_tokens': 9}


def test_google_timeout_and_resource_ownership(monkeypatch):
    from app.agent.llm.helper import LLMHelper

    model, profile = MemoryLLM(), candidate(LLM_PROVIDER='google', LLM_BASE_URL='', LLM_MODEL='gemini-2.5-pro')
    model.max_retries, model.timeout = 3, None
    closed = []

    async def release():
        closed.append('async')

    model.client = SimpleNamespace(aio=SimpleNamespace(aclose=release), close=lambda: closed.append('sync'))

    async def create(**options):
        return model

    monkeypatch.setattr(LLMHelper, 'get_llm', create)
    gateway = gateway_class()(monitored(profile))
    result = asyncio.run(request(gateway, payload=chat_payload(max_tokens=25, response_format={'type': 'json_object'})))
    assert result.status_code == 200 and model.max_retries == 1 and model.timeout == gateway.timeout
    assert model.options['max_output_tokens'] == 25 and model.options['response_mime_type'] == 'application/json'
    assert closed == ['async', 'sync']
