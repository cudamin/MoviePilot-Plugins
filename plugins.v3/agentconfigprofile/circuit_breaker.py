"""移植 CC Switch 的 src-tauri/src/proxy/circuit_breaker.rs，仅保留内存状态。"""

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(frozen=True)
class CircuitBreakerConfig:
    failure_threshold: int = 4
    success_threshold: int = 2
    timeout_seconds: float = 60
    error_rate_threshold: float = 0.6
    min_requests: int = 10

    def __post_init__(self) -> None:
        if self.failure_threshold < 1 or self.success_threshold < 1 or self.min_requests < 1:
            raise ValueError("熔断次数阈值必须为正数")
        if self.timeout_seconds < 0 or not 0 <= self.error_rate_threshold <= 1:
            raise ValueError("熔断冷却时间或失败比例不在允许范围内")


@dataclass(frozen=True)
class AllowResult:
    allowed: bool
    used_half_open_permit: bool = False


@dataclass(frozen=True)
class CircuitBreakerStats:
    state: CircuitState
    consecutive_failures: int
    consecutive_successes: int
    total_requests: int
    failed_requests: int
    half_open_requests: int


class CircuitBreaker:
    """只有候选检查和请求许可触发冷却转换，读取状态或统计不会改变状态。"""

    def __init__(self, config: CircuitBreakerConfig | None = None, *,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._lock = threading.RLock()
        self._config = config or CircuitBreakerConfig()
        self._clock = clock
        self._half_open_requests = 0
        self._transition_to_closed()

    def update_config(self, config: CircuitBreakerConfig) -> None:
        with self._lock:
            self._config = config

    def _refresh_availability(self) -> None:
        if self._state != CircuitState.OPEN or self._last_opened_at is None:
            return
        if self._clock() - self._last_opened_at >= self._config.timeout_seconds:
            self._state = CircuitState.HALF_OPEN
            self._consecutive_successes = 0

    def is_available(self) -> bool:
        """候选检查不占用半开许可，实际请求仍须调用 allow_request。"""
        with self._lock:
            self._refresh_availability()
            return self._state != CircuitState.OPEN

    def allow_request(self) -> AllowResult:
        with self._lock:
            self._refresh_availability()
            if self._state == CircuitState.HALF_OPEN and not self._half_open_requests:
                self._half_open_requests = 1
                return AllowResult(True, True)
            return AllowResult(self._state == CircuitState.CLOSED)

    def _release_permit(self, used_half_open_permit: bool) -> None:
        if used_half_open_permit:
            self._half_open_requests = 0

    def release_permit_neutral(self, used_half_open_permit: bool = False) -> None:
        with self._lock:
            self._release_permit(used_half_open_permit)

    def record_success(self, used_half_open_permit: bool = False) -> None:
        with self._lock:
            self._release_permit(used_half_open_permit)
            self._total_requests += 1
            self._consecutive_failures = 0
            if self._state == CircuitState.HALF_OPEN:
                self._consecutive_successes += 1
                if self._consecutive_successes >= self._config.success_threshold:
                    self._transition_to_closed()

    def record_failure(self, used_half_open_permit: bool = False) -> None:
        with self._lock:
            self._release_permit(used_half_open_permit)
            config = self._config
            self._total_requests += 1
            self._failed_requests += 1
            self._consecutive_failures += 1
            self._consecutive_successes = 0
            if self._state == CircuitState.OPEN:
                return  # 迟到的失败不延长冷却。
            high_rate = (self._total_requests >= config.min_requests
                         and self._failed_requests / self._total_requests >= config.error_rate_threshold)
            threshold = self._consecutive_failures >= config.failure_threshold
            if self._state == CircuitState.HALF_OPEN or threshold or high_rate:
                self._transition_to_open()

    def _transition_to_open(self) -> None:
        self._state = CircuitState.OPEN
        self._last_opened_at = self._clock()
        self._consecutive_failures = self._consecutive_successes = 0

    def _transition_to_closed(self) -> None:
        # 仍在使用的半开许可只能由持有它的请求归还，手动重置也保留它。
        self._state = CircuitState.CLOSED
        self._last_opened_at = None
        self._consecutive_failures = self._consecutive_successes = 0
        self._total_requests = self._failed_requests = 0

    def reset(self) -> None:
        with self._lock:
            self._transition_to_closed()

    def get_state(self) -> CircuitState:
        with self._lock:
            return self._state

    def get_stats(self) -> CircuitBreakerStats:
        with self._lock:
            return CircuitBreakerStats(
                self._state, self._consecutive_failures, self._consecutive_successes,
                self._total_requests, self._failed_requests, self._half_open_requests,
            )
