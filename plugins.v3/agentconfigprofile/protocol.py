"""OpenAI Chat Completions 与宿主 LangChain 消息之间的无损边界。"""

from __future__ import annotations

import json
import math
from copy import deepcopy
from dataclasses import dataclass
from typing import Any


class ProtocolError(ValueError):
    """面向客户端的协议错误，不包含原始请求或凭据。"""

    def __init__(self, message: str, *, code="invalid_request", status=400):
        super().__init__(message)
        self.code, self.status = code, status


@dataclass
class ChatRequest:
    """已验证的单选请求，工具仅交给上游绑定。"""
    model: str
    messages: list[Any]
    stream: bool
    tools: list[dict] | None
    tool_choice: Any
    options: dict[str, Any]
    include_usage: bool


def _require(valid, message):
    if not valid:
        raise ProtocolError(message)


def _fields(source, names):
    return {name: deepcopy(source[name]) for name in names if name in source}


def _list_of(value, item_type):
    return isinstance(value, list) and all(isinstance(item, item_type) for item in value)


def parse_request(body: Any) -> ChatRequest:
    _require(isinstance(body, dict), "请求必须是 JSON 对象")
    model, messages, stream = body.get("model"), body.get("messages"), body.get("stream", False)
    _require(isinstance(model, str) and model.strip(), "缺少 model")
    _require(isinstance(messages, list) and messages, "messages 必须是非空数组")
    _require(body.get("n", 1) == 1, "本地网关仅支持 n=1")
    _require(isinstance(stream, bool), "stream 必须是布尔值")
    options = {}
    for name in ("temperature", "top_p", "presence_penalty", "frequency_penalty"):
        if (value := body.get(name)) is not None:
            _require(isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value),
                     f"{name} 必须是有限数值")
            options[name] = value
    for name in ("max_tokens", "max_completion_tokens"):
        if name in body:
            value = body[name]
            _require(isinstance(value, int) and not isinstance(value, bool) and value > 0, f"{name} 必须是正整数")
            options["max_tokens"] = value
    if "stop" in body:
        stop = body["stop"]
        _require(stop is None or isinstance(stop, str) or _list_of(stop, str), "stop 必须是文本或文本数组")
        options["stop"] = stop
    options.update(_fields(body, ("response_format", "seed", "logprobs", "top_logprobs", "parallel_tool_calls")))
    tools, choice = body.get("tools"), body.get("tool_choice")
    _require(tools is None or _list_of(tools, dict), "tools 必须是对象数组")
    _require(choice is None or tools, "tool_choice 必须同时提供 tools")
    stream_options = body.get("stream_options") or {}
    _require(isinstance(stream_options, dict), "stream_options 必须是对象")
    return ChatRequest(model.strip(), convert_messages(messages), stream, deepcopy(tools), deepcopy(choice),
                       options, bool(stream_options.get("include_usage")))


def convert_messages(messages: list[dict]) -> list[Any]:
    """保留转换器遗漏的推理、工具原始参数和供应商签名。"""
    from langchain_openai.chat_models.base import _convert_dict_to_message

    roles = {"system", "developer", "user", "assistant", "tool", "function"}
    result = []
    for raw in messages:
        _require(isinstance(raw, dict) and raw.get("role") in roles, "messages 中存在无效 role")
        _require(isinstance(raw.get("content"), (str, list, type(None))), "message content 必须是文本、数组或 null")
        try:
            message = _convert_dict_to_message(deepcopy(raw))
        except (TypeError, ValueError, KeyError) as error:
            raise ProtocolError("message 格式无效") from error
        message.additional_kwargs.update({key: deepcopy(value) for key, value in raw.items()
                                          if key not in {"role", "content", "name", "id", "tool_call_id"}})
        result.append(message)
    return result


def compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _tool_fragment(call, index):
    entry = {"index": index if call.get("index") is None else call["index"]}
    if call.get("id") is not None:
        entry.update(id=call["id"], type="function")
    fields = {"name": call.get("name"), "arguments": call.get("args")}
    if function := {key: value for key, value in fields.items() if value is not None}:
        entry["function"] = function
    return entry


def tool_calls(message: Any, *, streaming=False) -> list[dict]:
    extra = getattr(message, "additional_kwargs", {}) or {}
    calls = deepcopy(extra.get("tool_calls") or [])
    if not calls:
        chunks = getattr(message, "tool_call_chunks", None) or extra.get("tool_call_chunks")
        if streaming and chunks:
            return [_tool_fragment(call, index) for index, call in enumerate(chunks)]
        for call in getattr(message, "tool_calls", None) or []:
            args = call.get("args", {})
            function = {"name": call.get("name", ""), "arguments": args if isinstance(args, str) else compact_json(args)}
            calls.append({"id": call.get("id"), "type": "function", "function": function})
    if streaming:
        for index, call in enumerate(calls):
            call.setdefault("index", index)
    return calls


def message_payload(message: Any, *, streaming=False) -> dict:
    """保留带 thinking/signature 的内容块。"""
    from langchain_core.messages import AIMessage, AIMessageChunk

    if not isinstance(message, (AIMessage, AIMessageChunk)):
        raise ProtocolError("上游 SDK 返回了不支持的消息类型", code="adapter_error", status=502)
    result = {} if streaming else {"role": "assistant"}
    if message.content or not streaming:
        result["content"] = deepcopy(message.content)
    fields = ("reasoning_content", "reasoning", "thinking", "refusal", "audio", "function_call")
    result.update(_fields(message.additional_kwargs or {}, fields))
    if calls := tool_calls(message, streaming=streaming):
        result["tool_calls"] = calls
        if not streaming and not message.content:
            result["content"] = None
    return result


def finish_reason(message: Any) -> str | None:
    metadata = getattr(message, "response_metadata", {}) or {}
    reason = metadata.get("finish_reason") or metadata.get("stop_reason")
    return {"end_turn": "stop", "stop_sequence": "stop", "tool_use": "tool_calls",
            "max_tokens": "length"}.get(reason, reason)


def usage_payload(message: Any) -> dict | None:
    metadata = getattr(message, "response_metadata", {}) or {}
    raw = metadata.get("token_usage") or metadata.get("usage")
    if isinstance(raw, dict) and "prompt_tokens" in raw:
        return {key: deepcopy(value) for key, value in raw.items() if value is not None}
    usage = getattr(message, "usage_metadata", None)
    if not usage:
        return None
    result = {"prompt_tokens": usage.get("input_tokens", 0), "completion_tokens": usage.get("output_tokens", 0),
              "total_tokens": usage.get("total_tokens", 0)}
    aliases = {"cache_read": "cached_tokens", "cache_creation": "cache_creation_tokens",
               "reasoning": "reasoning_tokens", "audio": "audio_tokens"}
    for source, target in (("input_token_details", "prompt_tokens_details"),
                           ("output_token_details", "completion_tokens_details")):
        if details := usage.get(source):
            result[target] = {aliases.get(name, name): value for name, value in details.items()}
    return result


def completion(message: Any, *, identifier: str, model: str, created: int) -> dict:
    payload = message_payload(message)
    reason = finish_reason(message) or ("tool_calls" if payload.get("tool_calls") else "stop")
    result = {"id": identifier, "object": "chat.completion", "created": created, "model": model,
              "choices": [{"index": 0, "message": payload, "finish_reason": reason}]}
    if (usage := usage_payload(message)) is not None:
        result["usage"] = usage
    return result


def stream_event(delta: dict, *, identifier: str, model: str, created: int,
                 reason: str | None = None, usage: dict | None = None) -> str:
    body = {"id": identifier, "object": "chat.completion.chunk", "created": created, "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
    if usage is not None:
        body.update(choices=[], usage=usage)
    return f"data: {compact_json(body)}\n\n"


def error_payload(message: str, code: str) -> dict:
    return {"error": {"message": message, "type": "mp_switch_error", "param": None, "code": code}}
