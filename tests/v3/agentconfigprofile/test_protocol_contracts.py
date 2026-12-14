"""固定请求、工具分片、流式回退和资源释放的边界行为。"""

import asyncio
from types import SimpleNamespace

import pytest
from agentconfigprofile.gateway import LocalGateway
from agentconfigprofile.protocol import (
    ProtocolError,
    parse_request,
    tool_calls,
    usage_payload,
)
from langchain_core.messages import AIMessageChunk

from .test_gateway import (
    MemoryLLM,
    PluginPort,
    candidate,
    chat_payload,
    events,
    factory_for,
    request,
)


@pytest.mark.parametrize(("field", "value"), [
    ("stream", 1), ("temperature", True), ("top_p", float("nan")), ("presence_penalty", float("inf")),
    ("max_tokens", False), ("max_completion_tokens", 0), ("stop", [1]), ("tools", ["lookup"]),
    ("tool_choice", "auto"), ("stream_options", "yes"), ("messages", [{"role": "unknown"}]),
])
def test_invalid_request_fields_preserve_client_error(field, value):
    with pytest.raises(ProtocolError) as caught:
        parse_request(chat_payload(**{field: value}))
    assert (caught.value.status, caught.value.code) == (400, "invalid_request")


def test_options_preserve_precedence_and_mutable_metadata_isolation():
    body = chat_payload(max_tokens=2, max_completion_tokens=5, temperature=None, stop=None,
                        response_format={"type": "json_object"}, tools=[{"type": "function"}], extra=42)
    parsed = parse_request(body)
    body["response_format"].clear()
    body["tools"].clear()
    assert parsed.options == {"max_tokens": 5, "stop": None, "response_format": {"type": "json_object"}}
    assert parsed.tools == [{"type": "function"}]


def test_raw_tool_calls_take_precedence_without_mutating_upstream_indexes():
    raw = [{"id": "first", "index": 4}, {"id": "second"}]
    message = SimpleNamespace(additional_kwargs={"tool_calls": raw}, tool_call_chunks=[{"args": "ignored"}])
    assert tool_calls(message, streaming=True) == [{"id": "first", "index": 4}, {"id": "second", "index": 1}]
    assert "index" not in raw[1]
    message.additional_kwargs.clear()
    message.tool_call_chunks = [{"index": 0, "args": ""}, {"index": 0, "args": "}"}, {"index": None}]
    assert tool_calls(message, streaming=True) == [
        {"index": 0, "function": {"arguments": ""}}, {"index": 0, "function": {"arguments": "}"}}, {"index": 2}]


def test_usage_keeps_provider_details_and_prefers_raw_openai_fields():
    message = SimpleNamespace(usage_metadata={"input_tokens": 6, "input_token_details": {
        "cache_read": 3, "cache_creation": 2, "audio": 1, "vendor": 5}})
    assert usage_payload(message)["prompt_tokens_details"] == {
        "cached_tokens": 3, "cache_creation_tokens": 2, "audio_tokens": 1, "vendor": 5}
    message.response_metadata = {"token_usage": {"prompt_tokens": 0, "extra": {"vendor": 1}, "omit": None}}
    assert usage_payload(message) == {"prompt_tokens": 0, "extra": {"vendor": 1}}


def test_unserializable_first_delta_retries_before_sending_headers():
    plugin, calls = PluginPort([candidate(), candidate("backup")]), []
    primary = MemoryLLM(chunks=[AIMessageChunk(content="bad", additional_kwargs={"audio": object()})])
    backup = MemoryLLM(chunks=[AIMessageChunk(content="ok", response_metadata={"stop_reason": "end_turn"}),
                               AIMessageChunk(content="", response_metadata={"stop_reason": "max_tokens"})])
    gateway = LocalGateway(plugin, transport_factory=factory_for({"primary": primary, "backup": backup}, calls))
    response = asyncio.run(request(gateway, payload=chat_payload(stream=True)))
    choices = [event["choices"][0] for event in events(response)]
    assert calls == ["primary", "backup"] and plugin.records == [("primary", False, 4), ("backup", True, 4)]
    assert choices[0]["delta"] == {"role": "assistant", "content": "ok"}
    assert [item["finish_reason"] for item in choices] == ["stop", None]
    assert primary.closed and primary.iterator_closed and backup.closed and backup.iterator_closed


@pytest.mark.parametrize("failure", [RuntimeError, asyncio.CancelledError])
def test_iterator_cleanup_failure_still_closes_model_and_owned_client(failure):
    model, client = MemoryLLM(), MemoryLLM()
    model._mp_switch_owned_anthropic_client = SimpleNamespace(is_closed=lambda: client.closed, close=client.aclose)

    async def fail_close():
        raise failure

    asyncio.run(LocalGateway(PluginPort())._close(model, SimpleNamespace(aclose=fail_close)))
    assert model.closed and client.closed


def test_record_failure_does_not_leak_model_or_prevent_the_next_request():
    plugin = PluginPort()
    models = [MemoryLLM(chunks=[AIMessageChunk(content="first")]), MemoryLLM()]
    pending = iter(models)

    def fail_record(selected, result):
        assert result is True
        plugin.records.append(selected["id"])
        raise RuntimeError("upstream details")

    plugin.gateway_record = fail_record
    gateway = LocalGateway(plugin, transport_factory=lambda *_: next(pending), max_requests=1)
    for stream in (True, False):
        response = asyncio.run(request(gateway, payload=chat_payload(stream=stream)))
        assert response.status_code == 200 and "upstream details" not in response.text
    assert plugin.records == ["primary", "primary"]
    assert models[0].iterator_closed and all(model.closed for model in models)


def test_chunked_body_limit_and_mid_upload_disconnect_release_capacity():
    plugin = PluginPort()
    gateway = LocalGateway(plugin, max_body_bytes=4, max_requests=1)
    scope = {"type": "http", "method": "POST", "path": "/v1/chat/completions", "query_string": b"",
             "headers": [(b"authorization", f"Bearer {gateway.api_key}".encode())]}

    async def submit(last):
        parts = iter([{"type": "http.request", "body": b"1234", "more_body": True}, last])
        sent = []

        async def receive():
            return next(parts)

        async def send(message):
            sent.append(message)

        await gateway.app(scope.copy(), receive, send)
        return sent

    assert asyncio.run(submit({"type": "http.disconnect"})) == []
    oversized = asyncio.run(submit({"type": "http.request", "body": b"5", "more_body": True}))
    assert oversized[0]["status"] == 413 and b'"body_limit"' in oversized[1]["body"]
    exact = asyncio.run(submit({"type": "http.request", "body": b""}))
    assert exact[0]["status"] == 400 and b'"invalid_request"' in exact[1]["body"]
    assert not plugin.requested_models
