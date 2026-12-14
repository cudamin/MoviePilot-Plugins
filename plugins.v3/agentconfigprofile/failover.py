"""故障转移、首选配置恢复与切换通知。"""

from datetime import datetime, timedelta

from app.schemas.types import MessageType
from app.sdk.logging import logger

from .circuit_breaker import CircuitState


class FailoverMixin:
    def _failover_task(self, generation, stop_event, revision=None):
        """固定模式版本并检查入口权限，后续步骤继续使用这份任务信息复核。"""
        if revision is None:
            revision = self.gateway_mode_revision()
        if self._failover_allowed(generation, stop_event, revision):
            return dict(generation=generation, stop_event=stop_event, revision=revision)

    def _failover_allowed(self, generation=None, stop_event=None, revision=None) -> bool:
        """旧版直连保留接管能力，显式选定模式后只允许开启故障转移的路由。"""
        with self._lock:
            if not self._enabled or self._is_cancelled(generation, stop_event):
                return False
            if revision is not None and revision != self.gateway_mode_revision():
                return False
            mode = self._mode_active()
            if mode == "direct":
                return not self._mode_state().get("explicit_mode")
            return mode == "route" and self._auto_failover and self._mode_ready()

    def _backup_candidates(self, current, *, fresh_only=False):
        for profile in self._load_profiles():
            if not self._in_failover_queue(profile):
                continue
            llm = self._effective_llm(self._profile_llm(profile))
            # 只有主动探活才刷新冷却。事件接管只读取当前熔断状态。
            if not fresh_only and not self._circuit_for(llm).is_available():
                continue
            if self._same_endpoint(llm, current) or not self._profile_key_compatible(llm, current):
                continue
            if fresh_only and not self._confirmed_healthy(profile, self._circuit_for(llm)):
                continue
            yield profile

    def _confirmed_healthy(self, profile, circuit):
        return circuit.get_state() == CircuitState.CLOSED and self._health_is_fresh(profile)

    def _healthy_backup(self, current: dict) -> dict | None:
        return next(self._backup_candidates(current, fresh_only=True), None)

    def _notify_safe(self, title: str, text: str) -> None:
        if self._notify:
            try:
                self.post_message(mtype=MessageType.Plugin, title=title, text=self._sanitize(text))
            except Exception as err:
                logger.warning(f"{self.plugin_name}：发送通知失败 - {err}")

    def _do_failover(self, reason: str, generation=None, stop_event=None, revision=None) -> str:
        if not (task := self._failover_task(generation, stop_event, revision)):
            return "自动切换已停止"
        with self._lock:
            until = str(self._runtime.get("failover_block_until") or "")
            try:
                if until and datetime.now() < datetime.strptime(until, "%Y-%m-%d %H:%M:%S"):
                    return "自动切换失败后处于冷却期，稍后再试"
            except ValueError:
                pass
        if not self._failover_lock.acquire(blocking=False):
            return "自动切换正在进行中"
        try:
            return self._do_failover_locked(reason, **task)
        finally:
            self._failover_lock.release()

    def _do_failover_locked(self, reason: str, generation=None, stop_event=None, revision=None) -> str:
        if not (task := self._failover_task(generation, stop_event, revision)):
            return "自动切换已停止"
        candidates = list(self._backup_candidates(self._current_llm_config()))
        attempts = candidates[:self._FAILOVER_MAX_TRY or None]
        for profile in attempts:
            if not self._failover_allowed(**task):
                return "自动切换已停止"
            try:
                pid = profile.get("id")
                ok, _ = self._probe_profile(pid, generation, stop_event)
                if not ok:
                    continue
                llm = self._effective_llm(self._profile_llm(profile))
                if self._circuit_for(llm).get_state() != CircuitState.CLOSED:
                    continue
                message = self._do_apply(pid, reason=reason, background=True, **task)
                if message.startswith(("自动切换已停止", "应用失败")):
                    return message
            except Exception as err:
                logger.warning(f"{self.plugin_name}：模板 [{profile.get('name')}] 切换失败 - {err}")
                continue
            with self._lock:
                self._runtime["failover_block_until"] = ""
                self._save_runtime()
            llm = self._profile_llm(profile)
            self._notify_safe("智能助手已自动切换配置", f"原因：{reason}\n新配置：{llm.get('LLM_PROVIDER')} / "
                              f"{llm.get('LLM_MODEL')}\n模板：{profile.get('name')}")
            return message

        text = (f"自动切换失败：已尝试 {len(attempts)} 个备用模板，探活或写入均失败" if candidates
                else "自动切换失败：没有可用的备用模板")
        with self._lock:
            if not self._failover_allowed(**task):
                return "自动切换已停止"
            if self._FAILOVER_COOLDOWN:
                until = datetime.now() + timedelta(seconds=self._FAILOVER_COOLDOWN)
                self._runtime["failover_block_until"] = until.strftime("%Y-%m-%d %H:%M:%S")
            self._add_log(text, "error")
            self._save_runtime()
        logger.warning(f"{self.plugin_name}：{text}")
        if candidates:
            self._notify_safe("智能助手配置自动切换失败", f"原因：{reason}\n{text}，请检查网络或密钥。")
        return text

    def _try_recover_primary(self, current: dict, generation=None, stop_event=None, revision=None) -> str | None:
        if not (task := self._failover_task(generation, stop_event, revision)):
            return None
        primary = next((p for p in self._load_profiles() if self._in_failover_queue(p)), None)
        if primary is None:
            return None
        llm = self._effective_llm(self._profile_llm(primary))
        if self._same_endpoint(llm, current) or not self._profile_key_compatible(llm, current):
            return None
        try:
            circuit = self._circuit_for(llm)
            if not circuit.is_available():
                return None
            if not self._confirmed_healthy(primary, circuit):
                ok, _ = self._probe_profile(primary.get("id"), generation, stop_event)
                if not ok or circuit.get_state() != CircuitState.CLOSED:
                    return None
            message = self._do_apply(primary.get("id"), reason="首选模板已恢复", background=True, **task)
            if message.startswith("自动切换已停止"):
                return None
        except Exception as err:
            logger.warning(f"{self.plugin_name}：切回首选模板失败 - {err}")
            return None
        self._notify_safe("智能助手已切回首选配置", f"模板：{primary.get('name')}")
        return message

    def health_check_job(self) -> str:
        if not self._enabled:
            return "插件未启用"
        generation, stop_event = self._generation, self._stop_event
        if not self._auto_failover or not (task := self._failover_task(generation, stop_event)):
            return "自动切换已停止"
        ok, message, duration = self._probe_current(generation, stop_event)
        if not self._failover_allowed(**task):
            return "自动切换已停止"
        if message.startswith("当前配置已变更") or "已跳过请求" in message:
            return message
        if ok:
            logger.info(f"{self.plugin_name}：当前配置探活正常（{duration}ms）")
            if self._auto_recover:
                try:
                    recovered = self._try_recover_primary(self._current_llm_config(), **task)
                    if recovered:
                        return recovered
                except Exception as err:
                    logger.warning(f"{self.plugin_name}：自动恢复首选模板失败 - {err}")
            return f"当前配置正常（{duration}ms）"

        fail_count = self._to_int(self._runtime.get("fail_count"), 0)
        text = f"当前配置探活失败（第 {fail_count} 次）：{message}"
        with self._lock:
            self._add_log(text, "warn")
            self._save_runtime()
        logger.warning(f"{self.plugin_name}：{text}")
        if not self._auto_failover or fail_count < self._fail_threshold:
            return text
        return self._do_failover(reason=f"当前模型连续 {fail_count} 次探活失败：{message}", **task)

    def _failover_in_background(self, reason: str, generation=None, stop_event=None, revision=None):
        try:
            if not self._is_cancelled(generation, stop_event):
                self._do_failover(reason=reason, generation=generation, stop_event=stop_event, revision=revision)
        except Exception as err:
            logger.error(f"{self.plugin_name}：后台自动切换失败 - {err}")
        finally:
            if generation is None or generation == getattr(self, "_generation", generation):
                with self._lock:
                    self._takeover_pending = False
