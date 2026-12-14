"""配置探活、并发任务进度与过期结果处理。"""

import asyncio
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager

from app.sdk.logging import logger

from .circuit_breaker import CircuitBreaker, CircuitBreakerConfig, CircuitState
from .protocols import normalize_upstream


class HealthMixin:
    def _circuit_for(self, llm: dict) -> CircuitBreaker:
        # 模板未保存密钥时，按实际复用的密钥隔离熔断计数。
        llm = dict(llm)
        if not llm.get("LLM_API_KEY"):
            keys = ("LLM_PROVIDER", "LLM_BASE_URL", "LLM_API_KEY", "LLM_BASE_URL_PRESET")
            current = {key: getattr(self._settings, key, None) for key in keys}
            if self._profile_key_compatible(llm, current):
                llm["LLM_API_KEY"] = current["LLM_API_KEY"]
        fingerprint = self._fingerprint(llm)
        with self._lock:
            if not hasattr(self, "_circuits"):
                self._circuits = {}
            if fingerprint not in self._circuits:
                config = CircuitBreakerConfig(failure_threshold=self._fail_threshold)
                self._circuits[fingerprint] = CircuitBreaker(config)
            return self._circuits[fingerprint]

    @contextmanager
    def _probe_permit(self, llm: dict, target: str, generation, stop_event):
        """统一许可和探活生命周期；调用方确认数据仍有效后才登记结果。"""
        circuit = self._circuit_for(llm)
        permit = circuit.allow_request()
        outcome = []
        result = (None, f"{target}正在熔断冷却或恢复探测中，已跳过请求", 0)
        try:
            if permit.allowed:
                if self._is_cancelled(generation, stop_event):
                    result = (None, "探活任务已停止", 0)
                else:
                    ok, message, duration = self._probe(llm)
                    result = (None, "探活任务已停止", duration) if self._is_cancelled(
                        generation, stop_event) else (ok, message, duration)
            yield circuit, result, outcome
        finally:
            if permit.allowed:
                record = circuit.release_permit_neutral
                if outcome:
                    record = circuit.record_success if outcome[0] else circuit.record_failure
                record(permit.used_half_open_permit)

    @staticmethod
    def _run_coro(factory):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(factory())

        # 不在宿主事件循环嵌套 asyncio.run，独立守护线程还需传回取消异常。
        result = Future()

        def run():
            try:
                result.set_result(asyncio.run(factory()))
            except BaseException as err:
                result.set_exception(err)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        thread.join()
        return result.result()

    def _probe(self, llm: dict) -> tuple[bool, str, int]:
        from app.agent.llm.helper import LLMHelper

        provider = (llm or {}).get("LLM_PROVIDER")
        if not provider or not llm.get("LLM_MODEL"):
            return False, "配置缺少供应商或模型", 0
        api_key = self._identity_text(llm.get("LLM_API_KEY"))
        if not api_key:
            current = self._current_llm_config()
            compatible = self._profile_key_compatible(llm, current)
            if compatible:
                api_key = self._identity_text(current.get("LLM_API_KEY"))
            if not api_key and self._provider_needs_api_key(provider):
                detail = "" if compatible else "（模板端点与当前配置不一致，已拒绝复用当前密钥）"
                return False, f"未配置 API Key{detail}", 0

        # 先按配置原址核对凭据，再与网关共用协议、地址和厂商限制。
        try:
            upstream = normalize_upstream(llm)
        except ValueError as error:
            return False, str(error), 0
        kwargs = {arg: upstream[key] for key, arg in self._PROBE_ARG_MAP.items() if key in upstream}
        kwargs.update(prompt=self._probe_prompt, timeout=self._test_timeout)
        if api_key:
            kwargs["api_key"] = api_key
        if kwargs.get("temperature") is not None:
            try:
                kwargs["temperature"] = float(kwargs["temperature"])
            except (TypeError, ValueError):
                kwargs.pop("temperature")
        try:
            result = self._run_coro(lambda: LLMHelper.test_current_settings(**kwargs)) or {}
        except Exception as err:
            message = str(err) or type(err).__name__
            if api_key:
                message = message.replace(api_key, "***")
            return False, self._sanitize(message)[:180], self._to_int(getattr(err, "duration_ms", 0), 0)
        duration = self._to_int(result.get("duration_ms"), 0)
        ok = bool(result.get("reply_preview"))
        return ok, "OK" if ok else "模型响应为空", duration

    def _record_profile_health(self, profile: dict, ok: bool, message: str, duration: int):
        health = profile.setdefault("health", {})
        health.update(status="ok" if ok else "fail", checked_at=self._now(), message=self._sanitize(message),
                      duration_ms=duration, fail_count=0 if ok else self._to_int(health.get("fail_count"), 0) + 1)

    def _probe_profile(self, profile_id: str, generation=None, stop_event=None, *,
                       expected_fingerprint=None) -> tuple[bool, str]:
        with self._lock:
            if generation is None:
                generation = self._generation
            profile = self._find_by_id(self._load_profiles(), profile_id)
            if not profile:
                return False, "模板不存在"
            llm = self._effective_llm(self._profile_llm(profile))
            fingerprint = self._fingerprint(llm)
            if expected_fingerprint is not None and fingerprint != expected_fingerprint:
                return False, "模板已变更，已跳过探活"
            name = profile.get("name") or profile_id
        with self._probe_permit(llm, "该配置", generation, stop_event) as (_, result, outcome):
            ok, message, duration = result
            if ok is None:
                return False, message
            with self._lock:
                if self._is_cancelled(generation, stop_event):
                    return False, "探活任务已停止"
                profiles = self._load_profiles()
                profile = self._find_by_id(profiles, profile_id)
                if not profile or self._fingerprint(self._effective_llm(self._profile_llm(profile))) != fingerprint:
                    return False, f"模板 [{name}] 在探活期间已变更或删除，本次结果已忽略"
                self._record_profile_health(profile, ok, message, duration)
                self._save_profiles(profiles)
                self._route_sample({"id": profile_id, "llm": llm, "_route_generation": generation}, ok, duration)
                outcome.append(ok)
        text = f"模板 [{name}] 探活{'成功' if ok else '失败'}：{message}"
        logger.info(f"{self.plugin_name}：{text}")
        return ok, text

    def _probe_current(self, generation=None, stop_event=None) -> tuple[bool, str, int]:
        # 手动探活也绑定发起时的代次。读取生效配置会取应用锁，不能持状态锁读取。
        if generation is None:
            generation = self._generation
        llm = self._current_llm_config()
        fingerprint = self._fingerprint(llm)
        with self._lock:
            if self._is_cancelled(generation, stop_event):
                return False, "探活任务已停止", 0
            endpoint = self._runtime.get("fail_endpoint")
            if endpoint != fingerprint and (endpoint or self._to_int(self._runtime.get("fail_count"), 0)):
                self._runtime.update(fail_count=0, fail_endpoint="")
                self._save_runtime()
        with self._probe_permit(llm, "当前配置", generation, stop_event) as (circuit, result, outcome):
            ok, message, duration = result
            if ok is None:
                return False, message, duration
            latest = self._current_llm_config()
            if self._fingerprint(latest) != fingerprint:
                return False, "当前配置已变更，本次探活结果已忽略", duration
            outcome.append(ok)
        # 半开探测成功时同步模板，但熔断器关闭后才清除当前配置的失败记录。
        recovered = ok and circuit.get_state() == CircuitState.CLOSED
        with self._lock:
            if self._is_cancelled(generation, stop_event):
                return False, "探活任务已停止", duration
            runtime = self._runtime
            runtime.update(last_check_at=self._now(), last_check_ok=recovered,
                           last_check_message=message, last_check_duration=duration)
            if recovered:
                runtime.update(fail_count=0, fail_endpoint="")
            elif not ok:
                previous = runtime.get("fail_count") if runtime.get("fail_endpoint") == fingerprint else 0
                count = self._to_int(previous, 0) + 1
                if circuit.get_state() == CircuitState.OPEN:
                    count = max(count, self._fail_threshold)
                runtime.update(fail_count=count, fail_endpoint=fingerprint)
            profiles = self._load_profiles()
            matches = [p for p in profiles if self._profile_is_active(p, latest)]
            for profile in matches:
                self._record_profile_health(profile, ok, message, duration)
                if self._mode_active() == "route" and profile.get("id") == self._mode_state()["route_id"]:
                    self._route_sample({"id": profile["id"], "llm": latest, "_route_generation": generation}, ok, duration)
            if matches:
                self._save_profiles(profiles)
            self._save_runtime()
        if ok and not recovered:
            return False, "恢复探测成功，等待下一次成功确认", duration
        return recovered, message, duration

    def _start_probe_all(self) -> str:
        with self._lock:
            progress = self._runtime.get("probe_all") or {}
            if progress.get("status") == "running":
                done = self._to_int(progress.get("done"), 0)
                total = self._to_int(progress.get("total"), 0)
                return f"探活正在进行中（{done}/{total}），刷新页面查看进度"
            count = len(self._load_profiles())
            self._runtime["probe_all"] = dict(status="running", total=count + 1, done=0, ok=0, fail=0,
                                               current="当前生效配置", started_at=self._now(), finished_at="")
            self._save_runtime()
            task = self._generation, self._stop_event
        threading.Thread(target=self._probe_all_worker, args=task, daemon=True).start()
        return f"已开始探活当前配置与 {count} 个模板（{self._PROBE_WORKERS} 并发），刷新页面查看进度"

    def _probe_all_worker(self, generation: int, stop_event: threading.Event):
        task = generation, stop_event
        progress = self._runtime.get("probe_all")

        def probe_one(profile=None):
            if self._is_cancelled(*task):
                return
            if profile is None:
                name = "当前生效配置"
                ok, _, _ = self._probe_current(*task)
            else:
                name = profile.get("name") or ""
                ok, _ = self._probe_profile(profile["id"], *task)
            with self._lock:
                if (self._is_cancelled(*task) or progress is not self._runtime.get("probe_all")
                        or progress.get("status") != "running"):
                    return
                for key in ("done", "ok" if ok else "fail"):
                    progress[key] = self._to_int(progress.get(key), 0) + 1
                progress["current"] = name
                self._save_runtime()

        error = None
        try:
            probe_one()
            if not self._is_cancelled(*task):
                profiles = [p for p in self._load_profiles() if p.get("id")]
                if profiles and not self._is_cancelled(*task):
                    workers = min(self._PROBE_WORKERS, len(profiles))
                    with ThreadPoolExecutor(max_workers=workers) as executor:
                        list(executor.map(probe_one, profiles))
        except Exception as err:
            error = self._sanitize(err)[:180]
            logger.error(f"{self.plugin_name}：全量探活失败 - {error}")

        # 重载可能发生在任意一个工作线程内，连异常路径也只能结束自己启动时的任务。
        with self._lock:
            if (generation != self._generation or progress is not self._runtime.get("probe_all")
                    or progress.get("status") != "running"):
                return
            if error is None and self._is_cancelled(*task):
                error = "任务已停止"
                progress["current"] = ""
            progress["finished_at"] = self._now()
            if error is None:
                progress.update(status="done", current="")
                self._add_log(f"全量探活完成：正常 {progress.get('ok', 0)} 个，失败 {progress.get('fail', 0)} 个")
                logger.info(f"{self.plugin_name}：全量探活完成 正常 {progress.get('ok')} 失败 {progress.get('fail')}")
            else:
                progress.update(status="error", message=error)
            self._save_runtime()
