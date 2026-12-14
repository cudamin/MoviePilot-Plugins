"""路由队列的请求分配与主动测速。运行数据只保存在当前插件代次内。"""

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from math import isfinite
from threading import Thread
from time import monotonic

from .circuit_breaker import CircuitState


@dataclass
class _Pool:
    generation: int
    samples: dict = field(default_factory=dict)
    inflight: Counter = field(default_factory=Counter)
    balances: Counter = field(default_factory=Counter)
    signature: tuple = ()
    cursor: int = 0
    running: bool = False
    message: str = ""


def _duration(value):
    return round(value) if isinstance(value, (float, int)) and isfinite(value) and value >= 0 else None


def _weights(text):
    parsed = {}
    for line in str(text or "").splitlines():
        name, _, value = line.rpartition("=")
        value = value.strip()
        if name.strip() and value.isdecimal() and len(value) <= 3 and 1 <= int(value) <= 100:
            parsed[name.strip()] = int(value)
    return parsed


def _mean(values):
    return round(sum(values) / len(values)) if values else None


class RoutingMixin:
    """仅为已开启故障转移的路由队列排序，实际请求仍由熔断器授权。"""

    def _pool(self):
        pool = getattr(self, "_routing_pool", None)
        if pool is None or pool.generation != self._generation:
            pool = self._routing_pool = _Pool(self._generation)
        return pool

    def _route_key(self, candidate):
        return candidate["id"], self._fingerprint(candidate["llm"])

    def _route_begin(self, candidate):
        with self._lock:
            if "_route_ticket" not in candidate:
                pool = self._pool()
                key = self._route_key(candidate)
                candidate["_route_ticket"] = key
                candidate["_route_generation"] = pool.generation
                pool.inflight[key] += 1

    def _route_end(self, candidate):
        with self._lock:
            key = candidate.pop("_route_ticket", None)
            if key is not None and candidate["_route_generation"] == self._generation:
                loads = self._pool().inflight
                loads[key] -= 1
                if loads[key] <= 0:
                    del loads[key]

    def _route_sample(self, candidate, success, elapsed_ms, first_token_ms=None):
        """取消、旧路由和上次插件启动的统计不能影响下一次选择。"""
        with self._lock:
            if success is None or self._is_cancelled(candidate.get("_route_generation")):
                return
            revision = candidate.get("_gateway_revision")
            if revision is not None and revision != self.gateway_mode_revision():
                return
            samples = self._pool().samples.setdefault(self._route_key(candidate), deque(maxlen=20))
            samples.append((monotonic(), success, _duration(elapsed_ms), _duration(first_token_ms)))

    def _route_summary(self, candidate):
        key = self._route_key(candidate)
        pool = self._pool()
        history = pool.samples.get(key, ())
        cutoff = monotonic() - self._HEALTH_TTL_SECONDS
        while history and history[0][0] < cutoff:
            history.popleft()
        durations = [ms for _, ok, ms, _ in history if ok and ms is not None]
        first = [ms for _, ok, _, ms in history if ok and ms is not None]
        return dict(elapsed_ms=_mean(durations), first_token_ms=_mean(first), inflight=pool.inflight[key],
                    samples=len(history), failures=sum(not item[1] for item in history),
                    last_failed=bool(history and not history[-1][1]))

    def _route_overview(self):
        with self._lock:
            pool = self._pool()
            weights = _weights(getattr(self, "_route_weights", ""))
            rows = []
            for c in self._valid_routes():
                circuit = getattr(self, "_circuits", {}).get(self._fingerprint(c["llm"]))
                state = (circuit.get_state() if circuit else CircuitState.CLOSED).value
                weight = weights.get(c["id"], weights.get(c["name"], 1))
                rows.append(dict(id=c["id"], name=c["name"], weight=weight, state=state, **self._route_summary(c)))
            return dict(running=pool.running, message=pool.message, rows=rows)

    def _weighted_order(self, candidates, pool):
        """平滑加权轮询。成员或权重发生变化时丢弃旧额度。"""
        values = _weights(getattr(self, "_route_weights", ""))
        weights = {c["id"]: values.get(c["id"], values.get(c["name"], 1)) for c in candidates}
        signature = tuple(weights.items())
        if pool.signature != signature:
            pool.balances.clear()
            pool.signature = signature
        pool.balances.update(weights)
        ordered = sorted(candidates, key=lambda c: -pool.balances[c["id"]])
        pool.balances[ordered[0]["id"]] -= sum(weights.values())
        return ordered

    def _route_score(self, candidate, strategy):
        # 按输入、输出各占一半估价。未定价模型排在已定价模型之后。
        price = self._usage_price(candidate) if strategy in ("cost", "smart") else None
        cost = sum(price) / 2 if price is not None else None
        if strategy == "cost":
            return cost is None, cost or 0
        row = self._route_summary(candidate)
        latency = row["first_token_ms"]
        if latency is None:
            latency = row["elapsed_ms"]
        # 未测速的候选通过真实请求取得首个样本，无需额外付费请求。
        score = max(1, latency) if latency is not None else 0
        if strategy == "smart":
            penalty = 1 + 4 * row["failures"] / max(1, row["samples"])
            price_factor = 1 + cost / (1 + cost) if cost is not None else 2
            score = max(1, score) * (1 + row["inflight"]) * penalty * price_factor
        return row["last_failed"], score

    def _route_available(self, candidate):
        # 已被并发恢复探测占用的端点不能挤掉重试预算以外的健康候选。
        circuit = self._circuit_for(candidate["llm"])
        if not circuit.is_available():
            return False
        stats = circuit.get_stats()
        return stats.state != CircuitState.HALF_OPEN or not stats.half_open_requests

    def _rank_routes(self, candidates):
        strategy = getattr(self, "_route_strategy", "priority")
        if strategy not in {"round_robin", "weighted", "least_conn", "cost", "latency", "smart"}:
            return candidates
        pool = self._pool()
        if strategy == "weighted":
            ordered = self._weighted_order(candidates, pool)
        elif strategy in ("round_robin", "least_conn"):
            offset = pool.cursor % len(candidates)
            pool.cursor = offset + 1
            ordered = candidates[offset:] + candidates[:offset]
            if strategy == "least_conn":
                ordered.sort(key=lambda c: pool.inflight[self._route_key(c)])
        else:
            ordered = sorted(candidates, key=lambda c: self._route_score(c, strategy))
        # 冷却结束的端点优先获得一次恢复机会，防止成本、延迟排序让其永久停留在半开状态。
        ordered.sort(key=lambda c: self._circuit_for(c["llm"]).get_state() != CircuitState.HALF_OPEN)
        return ordered

    def _start_route_benchmark(self, *, exclude=None, revision=None, generation=None):
        with self._lock:
            if revision is not None and (self._mode_active() != "route" or not self._route_benchmark
                                         or not self._failover_allowed(generation=generation, revision=revision)):
                return "定时测速已停止"
            pool = self._pool()
            if pool.running:
                return "路由测速进行中，稍后刷新查看结果"
            if not self._enabled or self._is_cancelled():
                return "请先启用 MP Switch"
            targets = [self._route_key(c) for c in self._valid_routes() if c["id"] != exclude]
            if not targets:
                return "队列没有可测速的供应商，请先加入有效模板"
            pool.running = True
            pool.message = f"已开始测速 {len(targets)} 个队列模板，稍后刷新查看结果"
            message = pool.message
            args = (targets, pool, self._stop_event, revision)
        try:
            Thread(target=self._route_benchmark_worker, args=args, daemon=True).start()
        except RuntimeError:
            with self._lock:
                pool.running = False
                pool.message = "测速任务启动失败"
                return pool.message
        return message

    def _route_benchmark_worker(self, targets, pool, stop_event, revision=None):
        task = pool.generation, stop_event

        def current(key):
            if self._is_cancelled(*task) or (revision is not None and not self._failover_allowed(*task, revision)):
                return None
            profiles = self._load_profiles()
            profile = self._find_by_id(profiles, key[0])
            if not profile or not self._in_failover_queue(profile):
                return None
            try:
                candidate = self._profile_candidate(profile, profiles)
            except ValueError:
                return None
            return candidate if self._route_key(candidate) == key else None

        def measure(key):
            with self._lock:
                candidate = current(key)
            if not candidate:
                return None
            with self._probe_permit(candidate["llm"], "模板", *task) as (_, result, outcome):
                ok, _, elapsed = result
                with self._lock:
                    if ok is None or not current(key):
                        return None
                    self._route_sample(candidate, ok, elapsed)
                    outcome.append(ok)
                    return ok

        message = "路由测速中断"
        try:
            with ThreadPoolExecutor(max_workers=min(self._PROBE_WORKERS, len(targets))) as executor:
                results = Counter(executor.map(measure, targets))
            message = f"测速完成：成功 {results[True]}，失败 {results[False]}，跳过 {results[None]}"
        except Exception:
            # 异常可能包含供应商请求、密钥或原始 URL，不向页面和日志传递。
            message = "路由测速中断，请检查队列配置后重试"
        finally:
            with self._lock:
                pool.running = False
                pool.message = "测速任务已停止" if self._is_cancelled(*task) else message
