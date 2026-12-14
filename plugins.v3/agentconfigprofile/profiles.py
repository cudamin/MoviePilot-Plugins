"""配置快照、凭据边界、模板保存与系统设置写入。"""

import hashlib
import re
import threading
import uuid
from copy import deepcopy
from datetime import datetime
from typing import Any

from app.sdk.logging import logger

from .backups import BackupMixin


class ProfileMixin(BackupMixin):
    # 表单键、宿主设置和缺省值共用一份定义。只有 LLM 项随供应商快照保存。
    _GLOBAL_FIELDS = {
        "g_thinking_level": ("LLM_THINKING_LEVEL", "off"), "g_use_proxy": ("LLM_USE_PROXY", True),
        "g_api_protocol": ("LLM_API_PROTOCOL", "auto"), "g_web_search_mode": ("LLM_WEB_SEARCH_MODE", "local"),
        "g_user_agent": ("LLM_USER_AGENT", ""), "g_image_input": ("LLM_SUPPORT_IMAGE_INPUT", True),
        "g_audio_input": ("LLM_SUPPORT_AUDIO_INPUT", False), "g_audio_output": ("LLM_SUPPORT_AUDIO_OUTPUT", False),
        "g_retry_transfer": ("AI_AGENT_RETRY_TRANSFER", False), "g_ai_recommend": ("AI_RECOMMEND_ENABLED", False),
        "g_job_interval": ("AI_AGENT_JOB_INTERVAL", 0),
    }

    def _load_profiles(self) -> list[dict]:
        data = self.get_data(self.DATA_KEY_PROFILES)
        return data if isinstance(data, list) else []

    def _save_profiles(self, profiles: list[dict]):
        with self._lock:
            self._write_profiles_with_history(profiles)

    def _update_profiles(self, edit) -> int:
        """批量编辑快照或名称。回调只修改当前模板，不在状态锁内取应用锁。"""
        with self._lock:
            profiles = self._load_profiles()
            changed = 0
            for profile in profiles:
                if edit(profile, profiles):
                    profile["updated_at"] = self._now()
                    changed += 1
            if changed:
                self._save_profiles(profiles)
            return changed

    @staticmethod
    def _find_by_id(profiles: list[dict], profile_id: str) -> dict | None:
        return next((p for p in profiles if p.get("id") == profile_id), None)

    @staticmethod
    def _find_by_name(profiles: list[dict], name: str) -> dict | None:
        return next((p for p in profiles if p.get("name") == name), None)

    def _capture_snapshot(self) -> dict:
        with self._apply_lock:
            current = self._effective_llm(self._current_llm_config())
            llm = {key: current[key] for key in self._LLM_SETTING_KEYS if key in current}
            return {"snapshot": {"llm": llm}}

    def _current_llm_config(self) -> dict:
        with self._apply_lock:
            return self._real_llm_config()

    @staticmethod
    def _profile_llm(profile: dict) -> dict:
        return ((profile or {}).get("snapshot") or {}).get("llm") or {}

    def _effective_llm(self, llm: dict) -> dict:
        """关闭凭据保存时也忽略旧模板密钥。"""
        data = dict(llm or {})
        if not self._include_credentials:
            for key in self._SENSITIVE_SETTING_KEYS:
                data.pop(key, None)
        return data

    def _sanitize(self, text: Any) -> str:
        value = str(text or "")
        value = re.sub(r"(?i)(authorization\s*:\s*bearer\s+)[^\s,;]+", r"\1***", value)
        value = re.sub(r"(?i)([?&](?:api[_-]?key|token)=)[^&\s]+", r"\1***", value)
        for source, fields in ((self._settings, ("LLM_API_KEY", "API_TOKEN")),
                               (self, ("_discover_api_key", "_discovery_api_key_runtime"))):
            for field in fields:
                secret = str(getattr(source, field, "") or "")
                if len(secret) >= 4:
                    value = value.replace(secret, "***")
        return value

    def _update_settings_checked(self, updates: dict, label: str) -> None:
        """部分写入失败时只回滚宿主确认写入的项目。"""
        if not updates:
            return
        previous = {key: getattr(self._settings, key, None) for key in updates}
        results = self._settings.update_settings(env=updates)
        failed = [key for key, (ok, _) in results.items() if ok is False]
        if not failed:
            return
        rollback = {key: previous[key] for key, (ok, _) in results.items() if ok is True}
        if rollback:
            try:
                self._settings.update_settings(env=rollback)
            except Exception as error:  # noqa: BLE001
                logger.error(f"{self.plugin_name}：{label}失败后的回滚异常 - {error}")
        raise RuntimeError(f"{label}失败：{', '.join(failed)}")

    def _apply_llm_config(self, llm: dict) -> bool:
        current = self._current_llm_config()
        updates = self._effective_llm(llm)
        # 调用方已检查端点，空密钥不能覆盖当前可用密钥。
        if updates.get("LLM_API_KEY") in (None, "") and current.get("LLM_API_KEY"):
            updates.pop("LLM_API_KEY", None)
        self._update_settings_checked(updates, "LLM 配置写入")
        return bool(updates)

    @staticmethod
    def _identity_text(value: Any) -> str:
        return str(value or "").strip()

    @classmethod
    def _endpoint_identity(cls, llm: dict) -> tuple:
        """沿用运行指纹的字段顺序，旧模板缺少协议时按 auto 处理。"""
        llm = llm or {}
        text = cls._identity_text
        return (text(llm.get("LLM_PROVIDER")), text(llm.get("LLM_MODEL")), text(llm.get("LLM_BASE_URL")),
                text(llm.get("LLM_API_PROTOCOL")) or "auto", text(llm.get("LLM_BASE_URL_PRESET")))

    @classmethod
    def _same_endpoint(cls, llm_a: dict, llm_b: dict) -> bool:
        """同一端点仅在两边都保存了密钥时比较密钥。"""
        if cls._endpoint_identity(llm_a) != cls._endpoint_identity(llm_b):
            return False
        key_a = cls._identity_text((llm_a or {}).get("LLM_API_KEY"))
        key_b = cls._identity_text((llm_b or {}).get("LLM_API_KEY"))
        return not key_a or not key_b or key_a == key_b

    @classmethod
    def _fingerprint(cls, llm: dict) -> str:
        key = cls._identity_text((llm or {}).get("LLM_API_KEY"))
        digest = hashlib.sha256(key.encode()).hexdigest()[:16] if key else ""
        return "|".join((*cls._endpoint_identity(llm), digest))

    @classmethod
    def _health_is_fresh(cls, profile: dict, max_age: int | None = None) -> bool:
        health = (profile or {}).get("health") or {}
        if health.get("status") != "ok":
            return False
        try:
            checked = datetime.strptime(cls._identity_text(health.get("checked_at")), "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return False
        age = (datetime.now() - checked).total_seconds()
        return 0 <= age <= (max_age if max_age is not None else cls._HEALTH_TTL_SECONDS)

    @classmethod
    def _profile_key_compatible(cls, llm: dict, current: dict) -> bool:
        """无密钥模板必须与当前供应商及显式指定的端点一致。"""
        llm = llm or {}
        current = current or {}
        if cls._identity_text(llm.get("LLM_API_KEY")):
            return True
        provider = cls._identity_text(llm.get("LLM_PROVIDER"))
        if not provider or provider != cls._identity_text(current.get("LLM_PROVIDER")):
            return False
        return all(cls._identity_text(llm.get(key)) == cls._identity_text(current.get(key))
                   for key in ("LLM_BASE_URL", "LLM_BASE_URL_PRESET"))

    def _profile_is_active(self, profile: dict, current: dict) -> bool:
        return self._same_endpoint(self._effective_llm(self._profile_llm(profile)), current)

    def _global_values(self, prefix: str = "") -> dict:
        return {field: getattr(self, f"_{key}") for key, (field, _) in self._GLOBAL_FIELDS.items()
                if field.startswith(prefix)}

    def _overlay_global(self, llm: dict) -> dict:
        return {**(llm or {}), **self._global_values("LLM_")} if self._apply_global else llm

    def _apply_global_options(self, silent: bool = False) -> str:
        env_updates = self._global_values()
        llm_values = {key: value for key, value in env_updates.items() if key.startswith("LLM_")}
        with self._apply_lock:
            mode = self._mode_active()
            if mode != "direct" and self._mode_ready():
                env_updates.update(self._proxy_projection(self._mode_state()["gateway"], mode))
            changed = sum(getattr(self._settings, key, None) != value for key, value in env_updates.items())
            if changed:
                self._update_settings_checked(env_updates, "全局参数写入")

        def apply_options(profile, _profiles):
            llm = self._profile_llm(profile)
            if not llm or all(llm.get(key) == value for key, value in llm_values.items()):
                return False
            llm.update(llm_values)
            return True

        touched = self._update_profiles(apply_options)
        text = f"全局参数已应用：更新 {touched} 个模板，同步 {changed} 项系统设置"
        if not silent:
            self._add_log(text)
            self._save_runtime()
        if touched or changed:
            logger.info(f"{self.plugin_name}：{text}")
        return text

    def _new_profile(self, name: str) -> dict:
        return {
            "id": uuid.uuid4().hex, "name": name,
            "created_at": self._now(), "updated_at": self._now(),
            "health": {"status": "unknown", "fail_count": 0},
        }

    def _profile_result(self, message: str) -> str:
        logger.info(f"{self.plugin_name}：{message}")
        return message

    def _do_save(self, name: str = "") -> str:
        with self._apply_lock:
            llm = self._overlay_global(self._capture_snapshot()["snapshot"]["llm"])
            name = name or f"{llm.get('LLM_PROVIDER') or 'llm'} / {llm.get('LLM_MODEL') or 'model'}"
            with self._lock:
                profiles = self._load_profiles()
                profile = self._find_by_name(profiles, name)
                if profile:
                    old = self._effective_llm(self._profile_llm(profile))
                    if self._fingerprint(old) != self._fingerprint(llm):
                        profile["health"] = {"status": "unknown", "fail_count": 0}
                    profile["updated_at"] = self._now()
                else:
                    profile = self._new_profile(name)
                    profiles.append(profile)
                # 整份替换，关闭凭据保存后同名覆盖必须清掉旧密钥。
                profile["snapshot"] = {"llm": llm}
                self._save_profiles(profiles)
        return self._profile_result(f"已保存模板 [{name}]")

    def _do_apply(self, profile_id: str, reason: str = "", generation: int | None = None,
                  stop_event: threading.Event | None = None, background: bool = False,
                  revision: int | None = None) -> str:
        with self._apply_lock:
            with self._lock:
                if background and not self._failover_allowed(generation, stop_event, revision):
                    return "自动切换已停止"
                profile = self._find_by_id(self._load_profiles(), profile_id)
                if not profile:
                    raise RuntimeError("应用失败：模板不存在")
                llm = self._effective_llm(self._profile_llm(profile))
                name = profile.get("name")
                if background and (not self._in_failover_queue(profile)
                                   or not self._health_is_fresh(profile)
                                   or self._circuit_for(llm).get_state().value != "closed"):
                    raise RuntimeError("应用失败：配置已移出队列、探活已过期或仍在恢复确认中")
                if self._mode_active() != "direct":
                    return self._select_route(profile_id)
            if self._apply_global:
                llm.update(self._global_values())
            if not self._profile_key_compatible(llm, self._current_llm_config()):
                raise RuntimeError(
                    f"应用失败：模板 [{name}] 未包含 API Key，且供应商或端点与当前配置不同，"
                    "已拒绝把当前密钥发往其他端点"
                )
            if not self._apply_llm_config(llm):
                raise RuntimeError(f"应用失败：模板 [{name}] 无可写入配置")
            text = f"已切换到模板 [{name}]"
            with self._lock:
                self._runtime.update(fail_count=0, fail_endpoint="", failover_block_until="",
                                     takeover_id="", applied_at=self._now())
                self._add_log(f"{text}（{reason}）" if reason else text)
                self._save_runtime()
                state = self._mode_state()
                state.update(direct_id=profile_id, direct_snapshot=dict(llm))
                state["revision"] += 1
                self._save_mode()
            logger.info(f"{self.plugin_name}：{text} {reason}")
            return text

    def _deletion_blocker(self, profile_id: str) -> str:
        """单项删除和按白名单清理共用同一组正在使用的供应商保护。"""
        state = self._mode_state()
        if self._mode_active() != "direct" and profile_id == state.get("route_id"):
            return "请先更换当前路由或聚合默认供应商"
        if self._mode_active() == "stack" and profile_id == self._selected_stack_id():
            return "请先选择其他聚合模型"
        return ""

    def _remove_profiles(self, profiles: list, removed: set) -> None:
        """调用方持有状态锁，先撤销对待删供应商的引用，再移除模板。"""
        state = deepcopy(self._mode_state())
        remaining = [item for item in profiles if item.get("id") not in removed]
        try:
            self._discard_profile_references(removed)
            self._save_profiles(remaining)
            self._save_route_change(state)
        except Exception:
            self._mode = state
            rollback_errors = []
            # 两份数据独立保存；任一恢复失败都不能跳过另一份的恢复尝试。
            for label, restore in (("模板", lambda: self._save_profiles(profiles)), ("模式", self._save_mode)):
                try:
                    restore()
                except Exception as error:  # noqa: BLE001
                    rollback_errors.append(f"{label}：{self._sanitize(error)}")
            if rollback_errors:
                logger.error(f"{self.plugin_name}：删除模板失败后的恢复不完整 - {'；'.join(rollback_errors)}")
            raise

    def _do_delete(self, profile_id: str) -> str:
        with self._apply_lock, self._lock:
            profiles = self._load_profiles()
            profile = self._find_by_id(profiles, profile_id)
            if not profile:
                return "删除失败：模板不存在"
            blocker = self._deletion_blocker(profile_id)
            if blocker:
                return f"删除失败：{blocker}"
            self._remove_profiles(profiles, {profile_id})
        return self._profile_result(f"已删除模板 [{profile.get('name')}]")

    @staticmethod
    def _in_failover_queue(profile: dict) -> bool:
        return profile.get("in_failover_queue", True) is not False

    def _save_queue(self, profiles: list[dict]) -> None:
        self._save_profiles(profiles)
        self._mode_state()["revision"] += 1

    def _toggle_queue(self, profile_id: str) -> str:
        with self._apply_lock, self._lock:
            profiles = self._load_profiles()
            profile = self._find_by_id(profiles, profile_id)
            if not profile:
                raise ValueError("配置不存在")
            enabled = not self._in_failover_queue(profile)
            profile["in_failover_queue"] = enabled
            self._save_queue(profiles)
        return f"已{'加入' if enabled else '移出'}自动切换队列"

    def _do_move(self, profile_id: str, direction: str) -> str:
        with self._apply_lock, self._lock:
            profiles = self._load_profiles()
            index = next((i for i, item in enumerate(profiles) if item.get("id") == profile_id), -1)
            if index < 0:
                return "调整失败：模板不存在"
            if direction not in {"up", "down"}:
                raise ValueError("无效的排序方向")
            target = index - 1 if direction == "up" else index + 1
            if not 0 <= target < len(profiles):
                return "已在边界，无需调整"
            profiles[index], profiles[target] = profiles[target], profiles[index]
            self._save_queue(profiles)
        return "顺序已调整"

    def _total_pages(self, total: int) -> int:
        return max(1, (total + self._PAGE_SIZE - 1) // self._PAGE_SIZE)

    def _current_page(self, total: int) -> int:
        page = self._to_int((self._runtime or {}).get("page"), 1)
        return min(max(1, page), self._total_pages(total))

    def _set_page(self, page: Any) -> str:
        pages = self._total_pages(len(self._load_profiles()))
        target = min(max(1, self._to_int(page, 1)), pages)
        with self._lock:
            self._runtime["page"] = target
            self._save_runtime()
        return f"已切换到第 {target}/{pages} 页"
