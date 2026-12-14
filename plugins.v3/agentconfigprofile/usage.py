"""网关按天、模板和模型汇总用量。只持久化计数与估算结果，不保存请求、密钥或响应。"""

from __future__ import annotations

import hashlib
import math
from collections import Counter
from datetime import date, timedelta
from functools import lru_cache

from app.sdk.logging import logger

from .forms import WRAP, group, node


@lru_cache(maxsize=4)
def _price_table(text: str):
    """以元/百万 Token 指定输入、输出单价。展示汇率和预算独立于费率。"""
    prices, options, invalid = {}, {}, []
    for index, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        name, sep, value = line.partition('=')
        name = name.strip()
        try:
            if not sep or not name:
                raise ValueError
            if name in ('budget', 'USD/CNY'):
                number = float(value)
                if not 0.000001 <= number <= 1e12:
                    raise ValueError
                options[name] = number
            else:
                prompt, output = map(float, value.replace('，', ',').split(','))
                if not (0 <= prompt <= 1e12 and 0 <= output <= 1e12):
                    raise ValueError
                prices[name] = (prompt, output)
        except ValueError:
            invalid.append(index)
    return prices, options, invalid


def _field(data, key):
    return data.get(key) if isinstance(data, dict) else getattr(data, key, None)


def _tokens(data, *keys):
    for key in keys:
        count = _field(data, key)
        if type(count) is int and 0 <= count <= 10**12:
            return count
    return None


def _token_counts(usage):
    """LangChain 消息、OpenAI、Anthropic、Gemini 原始用量，只取一个来源避免重复累计。"""
    meta = _field(usage, 'response_metadata') or usage
    data = (_field(usage, 'usage_metadata') or _field(meta, 'token_usage') or _field(meta, 'usage')
            or _field(usage, 'usageMetadata') or usage)
    prompt = _tokens(data, 'prompt_tokens', 'input_tokens', 'promptTokenCount')
    output = _tokens(data, 'completion_tokens', 'output_tokens', 'candidatesTokenCount')
    inputs = (_field(data, 'prompt_tokens_details') or _field(data, 'input_tokens_details')
              or _field(data, 'input_token_details'))
    outputs = (_field(data, 'completion_tokens_details') or _field(data, 'output_tokens_details')
               or _field(data, 'output_token_details'))
    cached = (_tokens(inputs, 'cached_tokens', 'cache_read')
              or _tokens(data, 'cache_read_input_tokens', 'prompt_cache_hit_tokens', 'cachedContentTokenCount') or 0)
    reasoning = _tokens(outputs, 'reasoning_tokens', 'reasoning') or _tokens(data, 'thoughtsTokenCount') or 0
    # 原生 Anthropic 输入和 Gemini 输出分别单列缓存和推理，其他协议已包含子项。
    if prompt is not None and _tokens(data, 'input_tokens') is not None:
        prompt += (_tokens(data, 'cache_read_input_tokens') or 0) + (_tokens(data, 'cache_creation_input_tokens') or 0)
    if output is not None and _tokens(data, 'candidatesTokenCount') is not None:
        output += _tokens(data, 'thoughtsTokenCount') or 0
    total = _tokens(data, 'total_tokens', 'totalTokenCount')
    if total is None and prompt is not None and output is not None:
        total = prompt + output
    return prompt, output, total, cached, reasoning


def _sample(success, elapsed_ms, first_token_ms, usage, prices, error):
    row = Counter(attempts=1, failed=int(not success))
    if not success:
        category = str(error).lower()
        if 'timeout' in category or '超时' in category:
            row['timeouts'] = 1
        elif '429' in category or 'ratelimit' in category.replace('_', ''):
            row['limited'] = 1
    for key, value in (('elapsed', elapsed_ms), ('first', first_token_ms)):
        if isinstance(value, (int, float)) and 0 <= value <= 86_400_000:
            row[key] = round(value)
            row[key + '_n'] = 1
    prompt, output, total, cached, reasoning = _token_counts(usage)
    for key, count in (('input', prompt), ('output', output), ('tokens', total)):
        if count is not None:
            row[key] = count
            row[key + '_n'] = 1
    row.update(cached=cached, reasoning=reasoning)
    if prices and prompt is not None and output is not None:
        row.update(priced=1, cost=(prompt * prices[0] + output * prices[1]) / 1_000_000)
    return row


def _profile_key(pid):
    return hashlib.sha256(str(pid or '').encode()).hexdigest()[:12]


def _aggregate(rows):
    total = Counter()
    for row in rows:
        total.update(row)
    return total


def _valid_row(row):
    return (isinstance(row, dict) and all(type(n) in (int, float) and 0 <= n <= 1e40 and math.isfinite(n)
                                          for n in row.values()) and row.get('attempts', 0) > 0)


class UsageMixin:
    """当天与历史分开写，常规调用只读写当天至多 128 个明细和一个溢出汇总。"""

    _USAGE_LIMIT = 128
    _USAGE_DAY = 'usage_day'
    _USAGE_HISTORY = 'usage_history'

    def _usage_price(self, candidate) -> tuple[float, float] | None:
        prices, _, _ = _price_table(getattr(self, '_usage_prices', '') or '')
        llm = candidate.get('llm') or {}
        provider, model = llm.get('LLM_PROVIDER'), llm.get('LLM_MODEL')
        return next((prices[key] for key in (f'{provider}:{model}', model, f'{provider}:*', '*') if key in prices), None)

    def _usage_key(self, candidate):
        llm = candidate.get('llm') or {}
        secret = llm.get('LLM_API_KEY')

        def label(field):
            value = str(llm.get(field) or '未知')
            if (secret and secret in value) or '://' in value:
                return '已隐藏'
            return self._sanitize(value)[:120]

        return f"{_profile_key(candidate.get('id'))} {label('LLM_PROVIDER')} / {label('LLM_MODEL')}"

    def _usage_days(self, today, current):
        """滚动窗口包含今天，归档通过日期覆盖。如果归档后写入当天失败，重试不会重复统计。"""
        start = (today - timedelta(days=29)).isoformat()
        data = self.get_data(self._USAGE_HISTORY) or {}
        days = dict(data) if isinstance(data, dict) else {}
        if isinstance(current, dict) and isinstance(current.get('date'), str):
            days[current['date']] = current.get('rows')
        return {day: rows for day, rows in days.items()
                if isinstance(day, str) and start <= day <= today.isoformat() and isinstance(rows, dict)}

    def _record_usage(self, candidate, success, elapsed_ms, usage, first_token_ms=None, error=''):
        """仅记录终态上游尝试。调用取消不影响健康评分，统计故障不影响已返回的回复。"""
        if success is None:
            return
        sample = getattr(self, '_route_sample', None)
        if sample:
            try:
                sample(candidate, success, elapsed_ms, first_token_ms=first_token_ms)
            except Exception:
                logger.warning('MP Switch：路由采样失败')
        try:
            counts = _sample(success, elapsed_ms, first_token_ms, usage, self._usage_price(candidate), error)
            key = self._usage_key(candidate)
            with self._lock:
                today = date.today()
                current = self.get_data(self._USAGE_DAY)
                if isinstance(current, dict) and current.get('date') == today.isoformat():
                    rows = dict(current['rows']) if isinstance(current.get('rows'), dict) else {}
                else:
                    days = self._usage_days(today, current)
                    rows = days.pop(today.isoformat(), {})
                    self.save_data(self._USAGE_HISTORY, days)
                if key not in rows and len(rows) >= self._USAGE_LIMIT:
                    key = 'other'
                if _valid_row(rows.get(key)):
                    counts.update(rows[key])
                rows[key] = dict(counts)
                self.save_data(self._USAGE_DAY, {'date': today.isoformat(), 'rows': rows})
        except Exception:
            logger.warning('MP Switch：本次网关用量未写入')

    def _usage_summary(self):
        with self._lock:
            today = date.today()
            days = self._usage_days(today, self.get_data(self._USAGE_DAY))
        periods = {}
        for length in (1, 7, 30):
            start = (today - timedelta(days=length - 1)).isoformat()
            models = {}
            for day, rows in days.items():
                if day >= start:
                    for key, row in rows.items():
                        if isinstance(key, str) and _valid_row(row):
                            models.setdefault(key, Counter()).update(row)
            periods[length] = (_aggregate(models.values()), models)
        return periods

    def _usage_panel(self):
        """仅使用文本节点，标注费用和 Token 的计入次数。"""
        prices, options, invalid = _price_table(getattr(self, '_usage_prices', '') or '')
        try:
            period = self._usage_summary()
        except Exception:
            return group('ms-wrap', node('div', '用量统计暂时不可用，请稍后刷新。', classes='ms-muted'))
        profiles = self._load_profiles()
        clean = self._page_cleaner(profiles)
        names = {_profile_key(p.get('id')): p.get('name') for p in profiles}
        children = [node('div', '仅统计路由与聚合的上游尝试，重试另计。费用按调用时的输入、输出单价估算，含缓存和推理，实际以账单为准。',
                         classes='ms-muted', style=WRAP)]
        if not prices:
            children.append(node('div', '尚未配置单价。可在设置中填入 模型=输入单价,输出单价（元/百万 Token）。', style=WRAP))
        if invalid:
            rows = '、'.join(map(str, invalid[:8]))
            children.append(node('div', f'已忽略价格设置中格式无效的行（{rows}）', classes='ms-notice'))
        if options.get('budget') and period[1][0]['cost'] >= options['budget']:
            children.append(node('div', f"今日估算费用已达到预算 ¥{options['budget']:g}，调用仍将继续。", classes='ms-notice'))
        if not period[30][0]['attempts']:
            children.append(node('div', '近 30 天暂无网关调用'))
        else:
            for length, (total, models) in period.items():
                title = '今日' if length == 1 else f'近 {length} 天'
                children.append(group('ms-wrap', node('strong', title), *_metrics(total, options)))
                if not models:
                    continue
                details = [node('summary', f"{title} · 按供应商与模型查看（{len(models)} 组）")]
                for key, row in sorted(models.items(), key=lambda item: -item[1]['attempts'])[:30]:
                    pid, _, model = key.partition(' ')
                    label = '其他模型合计' if key == 'other' else f"{names.get(pid) or pid} · {model}"
                    details.append(group('ms-wrap', node('strong', clean(label), style=WRAP), *_metrics(row, options)))
                if len(models) > 30:
                    details.append(node('div', '明细按尝试次数展示前 30 组，合计包含全部调用。'))
                children.append(group('ms-wrap', *details, tag='details'))
        return group('ms-wrap', *children, style=WRAP)


def _metrics(row, options):
    attempts = row['attempts']
    if not attempts:
        return [node('div', '暂无调用')]

    def average(key):
        n = row[key + '_n']
        return f'{row[key] / n:.0f} ms' if n else '—'

    def amount(key):
        n = row[key + '_n']
        value = f'{row[key]:,}' if n else '—'
        return f'{value}（{n}/{attempts}）' if 0 < n < attempts else value

    cost = '未估算'
    if row['priced']:
        cost = f"¥{row['cost']:.6f}"
        if options.get('USD/CNY'):
            cost += f" / ${row['cost'] / options['USD/CNY']:.6f}"
        cost += f"（{row['priced']}/{attempts} 次）"
    failed = row['failed']
    lines = [f"{attempts} 次 · 成功率 {1 - failed / attempts:.1%} · 错误率 {failed / attempts:.1%}",
             f"平均耗时 {average('elapsed')} · 平均首字 {average('first')}",
             f"Token {amount('tokens')} · 输入 {amount('input')} · 输出 {amount('output')}",
             f"费用 {cost}"]
    if row['cached'] or row['reasoning']:
        lines.insert(-1, f"其中缓存命中 {row['cached']:,} · 推理 {row['reasoning']:,}")
    if failed:
        lines.append(f"失败 {failed} 次 · 超时 {row['timeouts']} · 限流 {row['limited']} · 其他 {failed - row['timeouts'] - row['limited']}")
    return [node('div', line, classes='ms-muted', style=WRAP) for line in lines]
