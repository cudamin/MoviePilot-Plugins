"""插件持有的仅 loopback Chat Completions / Responses 网关。"""

from __future__ import annotations

import asyncio
import inspect
import ipaddress
import logging
import secrets
import socket
import threading
import time
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass
from functools import partial
from urllib.parse import urlsplit
from uuid import uuid4

import anyio
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect

from .protocol import (
    ProtocolError,
    compact_json,
    completion,
    error_payload,
    finish_reason,
    message_payload,
    parse_request,
    stream_event,
    usage_payload,
)
from .protocols import (
    ResponsesOutput,
    invocation,
    merge_usage,
    normalize_upstream,
    parse_responses,
)

_logger = logging.getLogger(__name__)


@dataclass
class _Attempt:
    """在响应转交给 ASGI 之后，仍由同一对象持有本次尝试的计量数据。"""
    started: float
    success: bool | None = None
    first_token_ms: float | None = None
    usage: dict | None = None
    error: str = ''

    def observe(self, delta, usage):
        if self.first_token_ms is None and any(value for key, value in delta.items() if key != 'role'):
            self.first_token_ms = self.elapsed()
        self.usage = merge_usage(self.usage, usage)

    def elapsed(self):
        return (time.monotonic() - self.started) * 1000


async def _before(operation, deadline):
    return await asyncio.wait_for(operation, max(0.001, deadline - time.monotonic()))


class _RequestBoundary:
    """在解析请求和建立上游前统一鉴权、限制正文与并发。"""

    def __init__(self, app, *, gateway):
        self.app, self.gateway = app, gateway

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        gateway = self.gateway

        async def reject(status, message, code, headers=None):
            await JSONResponse(error_payload(message, code), status, headers)(scope, receive, send)

        header = next((value for name, value in scope.get("headers", []) if name == b"authorization"), b"")
        prefix, separator, token = header.partition(b" ")
        if prefix.lower() != b"bearer" or not separator or not secrets.compare_digest(
                token, gateway.api_key.encode("ascii")):
            return await reject(401, "需要本地网关访问令牌", "invalid_api_key", {"WWW-Authenticate": "Bearer"})
        if not gateway._requests.acquire(blocking=False):
            return await reject(429, "本地网关并发请求已达上限", "request_limit")
        try:
            if scope.get("method") != "POST":
                return await self.app(scope, receive, send)
            body = bytearray()
            try:
                async for chunk in Request(scope, receive).stream():
                    if len(body) + len(chunk) > gateway.max_body_bytes:
                        return await reject(413, "请求正文过大", "body_limit")
                    body.extend(chunk)
            except ClientDisconnect:
                return

            async def buffered_receive():
                nonlocal body
                if body is None:
                    return await receive()
                data, body = bytes(body), None
                return {"type": "http.request", "body": data, "more_body": False}

            await self.app(scope, buffered_receive, send)
        finally:
            gateway._requests.release()


class _OwnedStreamingResponse(StreamingResponse):
    """在响应头或正文发送失败时也按逆序关闭流、结算许可、释放上游。"""

    def __init__(self, content, *, gateway, selected, model, iterator, outcome):
        super().__init__(content, media_type="text/event-stream",
                         headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
        self._cleanup = AsyncExitStack()
        self._cleanup.push_async_callback(gateway._close, model, iterator)
        self._cleanup.push_async_callback(gateway._record, selected, outcome)
        self._cleanup.push_async_callback(self.body_iterator.aclose)

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                await self._cleanup.aclose()


class LocalGateway:
    """仅使用服务内部的真实供应商快照，不从宿主代理投影继承配置。"""

    # 宿主请求超时为 180 秒。首段前为备用供应商留出时间，首段后只限制空闲时间。
    _FAILOVER_TIMEOUT = 150.0
    _STREAM_IDLE_TIMEOUT = 90.0

    def __init__(self, plugin, *, transport_factory=None, max_requests=16,
                 max_body_bytes=4 * 1024 * 1024, timeout=60):
        self.plugin = plugin
        self.transport_factory = transport_factory or self._create_model
        self.max_body_bytes = max(1, int(max_body_bytes))
        self._requests = threading.BoundedSemaphore(max(1, int(max_requests)))
        self.timeout = self._timeout(timeout)
        self.api_key = secrets.token_urlsafe(36)
        self.base_url = "http://127.0.0.1:0/v1"
        self._server = self._thread = self._socket = None
        self._lock = threading.RLock()
        self._ports = {0}
        self.app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
        self.app.add_middleware(_RequestBoundary, gateway=self)
        self.app.add_api_route("/v1/models", self._models, methods=["GET"])
        self.app.add_api_route("/v1/chat/completions", self._chat, methods=["POST"])
        self.app.add_api_route("/v1/responses", self._chat, methods=["POST"])

    @staticmethod
    def _timeout(value):
        try:
            return min(120.0, max(20.0, float(value)))
        except (TypeError, ValueError):
            return 60.0

    def start(self) -> dict:
        """先完成监听和 ASGI 启动，再把地址交给宿主投影。"""
        import uvicorn

        with self._lock:
            if self._thread and self._thread.is_alive() and self._server.started:
                return {"base_url": self.base_url, "api_key": self.api_key}
            self.stop()
            listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                listener.bind(("127.0.0.1", 0))
                listener.listen(128)
                listener.setblocking(False)
                port = listener.getsockname()[1]
                self.api_key = secrets.token_urlsafe(36)
                self.base_url = f"http://127.0.0.1:{port}/v1"
                self._ports.add(port)
                config = uvicorn.Config(self.app, host="127.0.0.1", port=port, access_log=False,
                                        log_level="critical", proxy_headers=False, server_header=False,
                                        timeout_graceful_shutdown=2)
                server = uvicorn.Server(config)
                def run():
                    try:
                        server.run(sockets=[listener])
                    except Exception as error:
                        _logger.warning("本地网关监听失败（%s）", type(error).__name__)
                thread = threading.Thread(target=run, name="MP-Switch-Gateway", daemon=True)
                self._socket, self._server, self._thread = listener, server, thread
                thread.start()
                deadline = time.monotonic() + 5
                while not server.started:
                    if not thread.is_alive() or time.monotonic() >= deadline:
                        raise RuntimeError("本地网关未能就绪")
                    time.sleep(0.01)
                return {"base_url": self.base_url, "api_key": self.api_key}
            except BaseException:
                self.stop()
                listener.close()
                raise

    def stop(self):
        """等待 uvicorn 取消未完成请求并释放监听套接字。"""
        with self._lock:
            if self._server is not None:
                self._server.should_exit = True
            thread = self._thread
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=5)
                if thread.is_alive():
                    self._server.force_exit = True
                    thread.join(timeout=2)
                if thread.is_alive():
                    raise RuntimeError("本地网关关闭超时")
            if self._socket is not None:
                self._socket.close()
            self._socket = self._server = self._thread = None

    async def _models(self):
        return {"object": "list", "data": self.plugin.gateway_models()}

    def _validate_target(self, selected):
        llm = selected.get("llm") or {}
        if not str(llm.get("LLM_API_KEY") or "").strip():
            raise ProtocolError("供应商快照缺少 API Key", code="missing_upstream_key", status=502)
        if llm["LLM_API_KEY"] == self.api_key:
            raise ProtocolError("拒绝将本地网关作为上游", code="recursive_upstream", status=502)
        self._validate_url(str(llm.get("LLM_BASE_URL") or ""))

    def _validate_url(self, value):
        try:
            parsed = urlsplit(value)
            host, port = parsed.hostname or "", parsed.port
        except ValueError as error:
            raise ProtocolError("上游地址无效", code="invalid_upstream_url", status=502) from error
        local = host.lower() in {"localhost", "localhost.localdomain"}
        with suppress(ValueError):
            address = ipaddress.ip_address(host)
            local = address.is_loopback or address.is_unspecified
        if local and port in self._ports:
            raise ProtocolError("拒绝将本地网关作为上游", code="recursive_upstream", status=502)

    async def _create_model(self, selected, options):
        from app.agent.llm.helper import LLMHelper

        llm = selected["llm"]
        if not llm.get("LLM_PROVIDER") or not llm.get("LLM_MODEL"):
            raise ProtocolError("供应商快照缺少供应商或模型", code="invalid_upstream", status=502)
        use_proxy = bool(llm.get("LLM_USE_PROXY"))
        defaults = {"base_url": "", "base_url_preset": "", "user_agent": "", "thinking_level": "off",
                    "api_protocol": "auto", "web_search_mode": "local"}
        model = await LLMHelper.get_llm(
            streaming=options["streaming"], provider=llm["LLM_PROVIDER"], model=llm["LLM_MODEL"],
            api_key=llm["LLM_API_KEY"], use_proxy=use_proxy, prompt_cache_key="", provider_runtime=None,
            temperature=options.get("temperature", llm.get("LLM_TEMPERATURE")),
            **{name: llm.get(f"LLM_{name.upper()}") or default for name, default in defaults.items()})
        try:
            if not hasattr(model, "max_retries"):
                raise ProtocolError("上游 SDK 不支持关闭重试", code="adapter_error", status=502)
            if llm['LLM_PROVIDER'] == 'google':
                # Google SDK 使用总尝试次数，且其同步和异步客户端均由当前请求独占。
                model.max_retries, model.timeout = 1, options['timeout']
                model.__dict__['_mp_switch_owned_google_client'] = model.client
                return model
            model.max_retries = 0
            timeout_field = "request_timeout" if hasattr(model, "request_timeout") else "default_request_timeout"
            if not hasattr(model, timeout_field):
                raise ProtocolError("上游 SDK 不支持请求超时设置", code="adapter_error", status=502)
            timeout = options["timeout"]
            setattr(model, timeout_field, timeout)
            # OpenAI/DeepSeek SDK 在构造时复制重试参数，必须同步修改根客户端。
            for name in ("root_client", "root_async_client"):
                client = getattr(model, name, None)
                if client is not None:
                    client.max_retries, client.timeout = 0, timeout
                    self._validate_url(str(getattr(client, "base_url", "") or ""))
            from langchain_anthropic import ChatAnthropic
            if isinstance(model, ChatAnthropic):
                # 独占本请求的 SDK 和 transport，不能关闭 LangChain 的缓存客户端。
                import anthropic
                from app.agent.llm.helper import _build_httpx_client, _resolve_llm_proxy

                parameters = dict(model._client_params, max_retries=0, timeout=timeout)
                self._validate_url(str(parameters.get("base_url") or ""))
                transport = _build_httpx_client(_resolve_llm_proxy(use_proxy), async_client=True, timeout=timeout)
                try:
                    client = anthropic.AsyncAnthropic(**parameters, http_client=transport)
                except BaseException:
                    await transport.aclose()
                    raise
                model.__dict__.update(_async_client=client, _mp_switch_owned_anthropic_client=client)
            return model
        except BaseException:
            await self._close(model)
            raise

    def _hook(self, name, *args):
        try:
            if operation := getattr(self.plugin, name, None):
                operation(*args)
        except Exception as error:  # noqa: BLE001
            _logger.warning("网关回调 %s 失败（%s）", name, type(error).__name__)

    async def _record(self, selected, outcome):
        elapsed = outcome.elapsed()
        self._hook('_route_end', selected)
        self._hook('gateway_record', selected, outcome.success)
        if getattr(self.plugin, '_record_usage', None):
            with anyio.CancelScope(shield=True):
                await asyncio.to_thread(self._hook, '_record_usage', selected, outcome.success, elapsed,
                                        outcome.usage, outcome.first_token_ms, outcome.error)

    async def _close(self, model, iterator=None):
        from app.agent.llm.helper import LLMHelper

        async def close(name, operation):
            try:
                await asyncio.wait_for(operation(), 3)
            except (Exception, asyncio.CancelledError):
                _logger.warning("本地网关关闭%s失败", name)

        # Starlette 的 disconnect 取消作用域不能截断资源收尾。
        with anyio.CancelScope(shield=True):
            if hasattr(iterator, "aclose"):
                await close("上游流", lambda: iterator.aclose())
            if model is not None:
                await close("上游 transport ", lambda: LLMHelper.close_llm(model))
                client = getattr(model, "__dict__", {}).get("_mp_switch_owned_anthropic_client")
                if client is not None and not client.is_closed():
                    await close(" Anthropic 客户端", lambda: client.close())
                google = getattr(model, '__dict__', {}).get('_mp_switch_owned_google_client')
                if google is not None:
                    await close(' Google 异步客户端', lambda: google.aio.aclose())
                    await close(' Google 同步客户端', lambda: asyncio.to_thread(google.close))

    async def _chat(self, request: Request):
        try:
            try:
                responses = request.url.path.endswith('/responses')
                body = await request.json()
                payload = parse_responses(body) if responses else parse_request(body)
            except ProtocolError:
                raise
            except ValueError as error:
                raise ProtocolError("请求正文不是有效 JSON") from error
            revision = self.plugin.gateway_mode_revision()
            try:
                candidates = self.plugin.gateway_candidates(payload.model)
            except ValueError as error:
                raise ProtocolError("模型不存在或当前代理模式不可用", code="model_not_found", status=404) from error
            if not candidates:
                raise ProtocolError("模型不存在或无可用供应商", code="model_not_found", status=404)
            identifier = ('resp_' if responses else 'chatcmpl-') + uuid4().hex
            created = int(time.time())
            failover_deadline = time.monotonic() + self._FAILOVER_TIMEOUT
            last_error = None
            for source in candidates[:8]:
                now = time.monotonic()
                if now >= failover_deadline:
                    break
                deadline = min(now + self.timeout, failover_deadline)
                selected = {**source, "llm": dict(source.get("llm") or {}), "_gateway_revision": revision}
                permit = getattr(self.plugin, "gateway_permit", None)
                if permit is not None and not permit(selected):
                    continue
                model = iterator = None
                transferred = False
                outcome = _Attempt(now)
                self._hook('_route_begin', selected)
                try:
                    output = ResponsesOutput(identifier, payload.model, created) if responses else None
                    self._validate_target(selected)
                    upstream = {**selected, 'llm': normalize_upstream(selected['llm'])}
                    sdk_timeout = max(self.timeout, self._STREAM_IDLE_TIMEOUT) if payload.stream else self.timeout
                    options = {**payload.options, "streaming": payload.stream, "timeout": sdk_timeout}
                    result = self.transport_factory(upstream, options)
                    model = await _before(result, deadline) if inspect.isawaitable(result) else result
                    if model is None:
                        raise ProtocolError("上游 SDK 未创建模型", code="adapter_error", status=502)
                    runnable, invocation_options = invocation(payload, upstream['llm'], model)
                    if not payload.stream:
                        reply = await _before(runnable.ainvoke(payload.messages, **invocation_options), deadline)
                        body = completion(reply, identifier=identifier, model=payload.model, created=created)
                        outcome.usage = body.get('usage')
                        response = JSONResponse(output.complete(body) if output else body)
                        outcome.success = True
                        return response
                    # HTTP 200 前预读并验证首段，此后由响应负责结算和关闭。
                    iterator = runnable.astream(payload.messages, **invocation_options).__aiter__()
                    first = await _before(anext(iterator), deadline)
                    delta = message_payload(first, streaming=True)
                    compact_json(delta)
                    outcome.observe(delta, usage_payload(first))
                    stream = self._stream(first, delta, iterator, payload, identifier, created, outcome, output)
                    response = _OwnedStreamingResponse(stream, gateway=self, selected=selected, model=model,
                                                       iterator=iterator, outcome=outcome)
                    transferred = True
                    return response
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    outcome.success, outcome.error = False, type(error).__name__
                    last_error = error
                finally:
                    if not transferred:
                        try:
                            await self._record(selected, outcome)
                        finally:
                            await self._close(model, iterator)
            if isinstance(last_error, ProtocolError):
                raise last_error
            raise ProtocolError("上游调用失败或超时", code="upstream_error", status=502)
        except ProtocolError as error:
            return JSONResponse(error_payload(str(error), error.code), error.status)
        except Exception:
            return JSONResponse(error_payload("网关无法解析供应商或适配请求", "gateway_error"), 502)

    async def _stream(self, first, first_delta, iterator, payload, identifier, created, outcome, output):
        finished = None
        try:
            event = partial(stream_event, identifier=identifier, model=payload.model, created=created)
            if output:
                yield output.event('created', response=output.response)
                yield output.event('in_progress', response=output.response)
            chunk, delta = first, {"role": "assistant", **first_delta}
            while True:
                reason = finish_reason(chunk)
                if output:
                    for data in output.add(delta):
                        yield data
                elif delta or reason:
                    yield event(delta, reason=None if finished else reason)
                finished = finished or reason
                try:
                    chunk = await asyncio.wait_for(anext(iterator), self._STREAM_IDLE_TIMEOUT)
                except StopAsyncIteration:
                    break
                delta = message_payload(chunk, streaming=True)
                outcome.observe(delta, usage_payload(chunk))
            if output:
                for data in output.finish(outcome.usage, finished):
                    yield data
            else:
                if not finished:
                    yield event({}, reason="stop")
                if payload.include_usage and outcome.usage is not None:
                    yield event({}, usage=outcome.usage)
                yield "data: [DONE]\n\n"
            outcome.success = True
        except (asyncio.CancelledError, GeneratorExit):
            raise
        except Exception as error:
            outcome.success, outcome.error = False, type(error).__name__
            failure = error_payload('上游流在输出后中断', 'upstream_stream_error')
            if output:
                output.response.update(status='failed', error=failure['error'])
                yield output.event('failed', response=output.response)
            else:
                yield f'data: {compact_json(failure)}\n\n'
                yield 'data: [DONE]\n\n'
