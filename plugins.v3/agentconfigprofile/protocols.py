"""多协议入口与上游参数映射。依赖宿主 Chat 消息转换器和各厂商 SDK。"""

from __future__ import annotations

from copy import deepcopy
from urllib.parse import urlsplit
from uuid import uuid4

from .protocol import ProtocolError, compact_json, parse_request


def normalize_upstream(llm: dict) -> dict:
    """只转换协议明确的地址，不对其他域名探测或回退。"""
    result = dict(llm)
    provider = llm.get('LLM_PROVIDER')
    base = str(llm.get('LLM_BASE_URL') or '').strip()
    if not base:
        return result
    try:
        parsed = urlsplit(base)
        valid = parsed.scheme in ('https', 'http') and parsed.hostname and parsed.username is None
    except ValueError:
        valid = False
    if not valid:
        raise ProtocolError('上游地址无效', code='invalid_upstream_url', status=502)
    if provider == 'google':
        # 宿主的原生 Google SDK 不会应用自定义地址，拒绝被静默改发往官方。
        if (parsed.scheme != 'https' or parsed.netloc.lower() != 'generativelanguage.googleapis.com'
                or parsed.path.rstrip('/') not in ('', '/v1', '/v1beta') or parsed.query or parsed.fragment):
            raise ProtocolError('Google 自定义端点请使用 OpenAI 兼容协议', code='invalid_upstream_url', status=502)
    if provider in ('anthropic', 'anthropic-compatible'):
        result['LLM_PROVIDER'] = 'anthropic-compatible'
        if not parsed.query and not parsed.fragment:
            result['LLM_BASE_URL'] = base.rstrip('/').removesuffix('/v1/messages').removesuffix('/v1')
    elif provider in ('openai', 'deepseek') and not parsed.query and not parsed.fragment:
        for suffix, protocol in (('/responses', 'responses'), ('/chat/completions', 'chat_completions')):
            if parsed.path.rstrip('/').endswith(suffix):
                result['LLM_BASE_URL'] = base.rstrip('/')[:-len(suffix)]
                if not llm.get('LLM_API_PROTOCOL') or llm['LLM_API_PROTOCOL'] == 'auto':
                    result['LLM_API_PROTOCOL'] = protocol
                break
    return result


def invocation(payload, llm, model):
    """派生本次尝试的独立选项，避免某个供应商的转换污染后备调用。"""
    options = deepcopy(payload.options)
    provider = llm.get('LLM_PROVIDER')
    anthropic = provider in ('anthropic', 'anthropic-compatible')
    google = provider == 'google'
    choice = deepcopy(payload.tool_choice)
    binding = {}
    if anthropic or google:
        if isinstance(options.get('stop'), str):
            options['stop'] = [options['stop']]
        for unsupported in ('logprobs', 'top_logprobs', 'presence_penalty', 'frequency_penalty', 'seed'):
            options.pop(unsupported, None)
        parallel = options.pop('parallel_tool_calls', None)
        if anthropic and parallel is not None:
            binding['parallel_tool_calls'] = parallel
        if isinstance(choice, dict) and choice.get('type') == 'function':
            name = (choice.get('function') or {}).get('name')
            if not name:
                raise ProtocolError('工具选择缺少函数名')
            choice = {'type': 'tool', 'name': name} if anthropic else name
        elif choice == 'required':
            choice = 'any'
        if anthropic:
            if choice == 'none':
                choice = {'type': 'none'}
            if options.get('response_format', {}).get('type') in ('text', 'json_object'):
                options.pop('response_format')
            if llm.get('LLM_THINKING_LEVEL') not in ('off', None, ''):
                options.pop('temperature', None)
                options.pop('top_p', None)
        else:
            if 'max_tokens' in options:
                options['max_output_tokens'] = options.pop('max_tokens')
            form = options.pop('response_format', None) or {}
            if form.get('type') in ('json_object', 'json_schema'):
                options['response_mime_type'] = 'application/json'
                if schema := (form.get('json_schema') or {}).get('schema'):
                    options['response_json_schema'] = schema
    elif llm.get('LLM_API_PROTOCOL') == 'responses' or getattr(model, 'use_responses_api', False):
        for unsupported in ('stop', 'seed', 'presence_penalty', 'frequency_penalty', 'logprobs'):
            options.pop(unsupported, None)
    if payload.tools:
        bind = getattr(model, 'bind_tools', None)
        if not callable(bind):
            raise ProtocolError('上游 SDK 不支持工具调用', code='adapter_error', status=502)
        if choice is not None:
            binding['tool_choice'] = choice
        model = bind(deepcopy(payload.tools), **binding)
    return model, options


def merge_usage(previous, current):
    """兼容单次累计值及首段输入、尾段输出分开发送的 SDK。"""
    if not current or not previous:
        return current or previous
    result = {**previous, **current}
    for key in ('prompt_tokens', 'completion_tokens'):
        result[key] = current.get(key) or previous.get(key) or 0
    result['total_tokens'] = max(result.get('total_tokens') or 0, result['prompt_tokens'] + result['completion_tokens'])
    return result


def _content(value):
    if isinstance(value, str):
        return value
    if not isinstance(value, list) or not value:
        raise ProtocolError('Responses 消息内容必须是文本或内容块数组')
    parts = []
    for block in value:
        if not isinstance(block, dict):
            raise ProtocolError('无效的 Responses 消息块')
        kind = block.get('type')
        if kind in ('input_text', 'output_text', 'text') and isinstance(block.get('text'), str):
            parts.append({'type': 'text', 'text': block['text']})
        elif kind == 'input_image' and isinstance(block.get('image_url'), str):
            parts.append({'type': 'image_url', 'image_url': {'url': block['image_url'],
                                                             'detail': block.get('detail', 'auto')}})
        else:
            raise ProtocolError('仅支持文本和 image_url 图片块')
    return parts


def _response_messages(items):
    if isinstance(items, str):
        return [{'role': 'user', 'content': items}]
    if not isinstance(items, list) or not items:
        raise ProtocolError('input 必须为文本或非空数组')
    messages = []
    for item in items:
        if not isinstance(item, dict):
            raise ProtocolError('input 中存在无效对象')
        kind = item.get('type', 'message')
        if kind == 'message':
            messages.append({'role': item.get('role'), 'content': _content(item.get('content'))})
        elif kind == 'function_call' and item.get('name') and item.get('call_id'):
            call = {'id': item['call_id'], 'type': 'function', 'function': {
                'name': item['name'], 'arguments': item.get('arguments', '{}')}}
            if messages and messages[-1].get('tool_calls'):
                messages[-1]['tool_calls'].append(call)
            else:
                messages.append({'role': 'assistant', 'content': None, 'tool_calls': [call]})
        elif kind == 'function_call_output' and item.get('call_id'):
            messages.append({'role': 'tool', 'tool_call_id': item['call_id'], 'content': _content(item.get('output'))})
        else:
            raise ProtocolError('仅支持 message、function_call 和 function_call_output 输入')
    return messages


def parse_responses(body):
    """无状态 Responses 子集，校验后复用 Chat 的消息和工具边界。"""
    if not isinstance(body, dict):
        raise ProtocolError('请求必须是 JSON 对象')
    if any(body.get(k) for k in ('previous_response_id', 'conversation', 'background', 'store')):
        raise ProtocolError('本地网关不保存对话，请传完整 input 并关闭存储和后台任务')
    messages = _response_messages(body.get('input'))
    if body.get('instructions'):
        messages.insert(0, {'role': 'system', 'content': _content(body['instructions'])})
    request = {k: body[k] for k in ('model', 'stream', 'temperature', 'top_p', 'parallel_tool_calls') if k in body}
    request['messages'] = messages
    if body.get('max_output_tokens') is not None:
        request['max_tokens'] = body['max_output_tokens']
    tools = body.get('tools') or []
    if not isinstance(tools, list) or not all(isinstance(t, dict) and t.get('type') == 'function'
                                              and t.get('name') for t in tools):
        raise ProtocolError('仅支持函数工具，请移除托管工具')
    if tools:
        request['tools'] = [{'type': 'function', 'function': {k: v for k, v in tool.items() if k != 'type'}}
                            for tool in tools]
        choice = body.get('tool_choice')
        if isinstance(choice, dict):
            if choice.get('type') != 'function' or not choice.get('name'):
                raise ProtocolError('无效的 tool_choice')
            choice = {'type': 'function', 'function': {'name': choice['name']}}
        request['tool_choice'] = choice
    text = body.get('text') or {}
    if not isinstance(text, dict) or not isinstance(text.get('format', {}), dict):
        raise ProtocolError('无效的文本格式')
    if form := text.get('format'):
        if form.get('type') == 'json_schema':
            form = {'type': 'json_schema', 'json_schema': {k: v for k, v in form.items() if k != 'type'}}
        request['response_format'] = form
    return parse_request(request)


def _usage(usage):
    if not usage:
        return None
    return {'input_tokens': usage.get('prompt_tokens', 0), 'output_tokens': usage.get('completion_tokens', 0),
            'total_tokens': usage.get('total_tokens', 0),
            'input_tokens_details': {'cached_tokens': (usage.get('prompt_tokens_details') or {}).get('cached_tokens', 0)},
            'output_tokens_details': {'reasoning_tokens': (usage.get('completion_tokens_details') or {}).get('reasoning_tokens', 0)}}


def _text(value):
    if isinstance(value, str):
        return value
    return ''.join(block if isinstance(block, str) else block.get('text', '') for block in value or []
                   if isinstance(block, (str, dict)))


class ResponsesOutput:
    """构造 Responses 事件和最终结果，工具按流内索引拼接参数。"""

    def __init__(self, identifier, model, created):
        self.response = {'id': identifier, 'object': 'response', 'model': model, 'created_at': created,
                         'status': 'in_progress', 'output': [], 'usage': None, 'error': None,
                         'incomplete_details': None, 'store': False, 'parallel_tool_calls': True,
                         'tools': [], 'tool_choice': 'auto'}
        self.sequence = 0
        self.indices = {}

    def event(self, kind, **fields):
        body = {'type': 'response.' + kind, 'sequence_number': self.sequence, **fields}
        self.sequence += 1
        return f"event: {body['type']}\ndata: {compact_json(body)}\n\n"

    def add(self, delta, *, stream=True):
        output = self.response['output']
        text = _text(delta.get('content'))
        if text:
            if 'message' not in self.indices:
                self.indices['message'] = len(output)
                item = {'type': 'message', 'id': 'msg_' + uuid4().hex, 'status': 'in_progress',
                        'role': 'assistant', 'content': []}
                output.append(item)
                if stream:
                    yield self.event('output_item.added', output_index=len(output) - 1, item=item)
                part = {'type': 'output_text', 'text': '', 'annotations': [], 'logprobs': []}
                item['content'].append(part)
                if stream:
                    yield self.event('content_part.added', output_index=len(output) - 1, item_id=item['id'],
                                     content_index=0, part=part)
            index = self.indices['message']
            item = output[index]
            item['content'][0]['text'] += text
            if stream:
                yield self.event('output_text.delta', output_index=index, item_id=item['id'], content_index=0,
                                 delta=text, logprobs=[])
        for position, call in enumerate(delta.get('tool_calls') or []):
            key, function = call.get('index', position), call.get('function') or {}
            if key not in self.indices:
                self.indices[key] = len(output)
                item = {'type': 'function_call', 'id': 'fc_' + uuid4().hex, 'status': 'in_progress',
                        'name': function.get('name', ''), 'call_id': call.get('id') or 'call_' + uuid4().hex,
                        'arguments': ''}
                output.append(item)
                if stream:
                    yield self.event('output_item.added', output_index=len(output) - 1, item=item)
            index = self.indices[key]
            item = output[index]
            if arguments := function.get('arguments'):
                item['arguments'] += arguments
                if stream:
                    yield self.event('function_call_arguments.delta', output_index=index, item_id=item['id'],
                                     delta=arguments)

    def finish(self, usage, reason, *, stream=True):
        interrupted = reason in ('length', 'content_filter')
        status = 'incomplete' if interrupted else 'completed'
        for index, item in enumerate(self.response['output']):
            item['status'] = status
            if not stream:
                continue
            ref = {'output_index': index, 'item_id': item['id']}
            if item['type'] == 'message':
                part = item['content'][0]
                yield self.event('output_text.done', **ref, content_index=0, text=part['text'], logprobs=[])
                yield self.event('content_part.done', **ref, content_index=0, part=part)
            else:
                yield self.event('function_call_arguments.done', **ref, arguments=item['arguments'], name=item['name'])
            yield self.event('output_item.done', output_index=index, item=item)
        self.response.update(status=status, usage=_usage(usage))
        if interrupted:
            self.response['incomplete_details'] = {'reason': 'max_output_tokens' if reason == 'length' else reason}
        if stream:
            yield self.event(status, response=self.response)

    def complete(self, body):
        choice = body['choices'][0]
        list(self.add(choice['message'], stream=False))
        list(self.finish(body.get('usage'), choice.get('finish_reason'), stream=False))
        return self.response
