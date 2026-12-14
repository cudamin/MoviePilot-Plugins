"""端点模型发现、白名单匹配与模板导入。"""

import re
import threading
from collections import Counter
from typing import Any
from urllib.parse import urlparse

from app.sdk.logging import logger

from .onboarding import OnboardingMixin, _local_url

_TEMPERATURE_UNSET = object()


class DiscoveryMixin(OnboardingMixin):
    def _load_discovery(self) -> dict:
        with self._lock:
            data = self.get_data(self.DATA_KEY_DISCOVERY)
            if not isinstance(data, dict):
                return {}
            if "api_key" in data:
                data = dict(data)
                del data["api_key"]
                self.save_data(self.DATA_KEY_DISCOVERY, data)
            return data

    def _save_discovery(self, data: dict):
        with self._lock:
            self.save_data(self.DATA_KEY_DISCOVERY, data)

    @staticmethod
    def _host_of(url: str) -> str:
        text = str(url or "").strip()
        if not text:
            return "-"
        try:
            return urlparse(text if "//" in text else f"//{text}").hostname or text
        except Exception:
            return text

    @staticmethod
    def _api_base(url: str) -> str:
        """仅折叠版本段后的完整操作路径，保留租户前缀和原始凭据匹配边界。"""
        if not url or '?' in url or '#' in url:
            return url
        parsed = urlparse(url)
        if parsed.scheme not in ('http', 'https') or not parsed.netloc or parsed.params:
            return url
        match = re.search(r'/v\d+(/(?:chat/completions|responses|messages|models)/?)\Z', parsed.path)
        return url[:-len(match[1])] if match else url

    def _catalog_filter(self):
        if not self._whitelist and self._discover_filter:
            try:
                return re.compile(self._discover_filter, re.I)
            except (re.error, OverflowError, RecursionError) as error:
                raise ValueError("模型名过滤正则无效，请修改或清空过滤条件后重新导入") from error
        return None

    def _catalog_preview(self, models, pattern):
        """优先展示可批量导入的条目，保留单独添加其他模型的入口。"""
        if self._whitelist:
            by_name = {m['id'].lower(): m for m in models if m.get('id')}
            preferred = [by_name[name.lower()] for name in self._whitelist if name.lower() in by_name]
        elif pattern:
            preferred = [m for m in models if pattern.search(m['id'])]
        else:
            return models[:60]
        first = {m['id']: m for m in preferred}
        if len(first) < 60:
            for model in models:
                first.setdefault(model['id'], model)
                if len(first) == 60:
                    break
        return list(first.values())[:60]

    def _list_models(self, provider: str, base_url: str, api_key: str) -> tuple[bool, str, list[dict]]:
        from app.agent.llm.helper import LLMHelper

        try:
            # 自定义 Anthropic 端点须用兼容协议查询，不能回退到官方目录。
            models = self._run_coro(lambda: LLMHelper().get_models(
                provider="anthropic-compatible" if provider == "anthropic" else provider,
                api_key=api_key, base_url=base_url, force_refresh=True,
                use_proxy=not _local_url(base_url) and bool(getattr(self._settings, "LLM_USE_PROXY", False)),
            ))
        except Exception as err:
            message = str(err) or err.__class__.__name__
            return False, self._sanitize(message.replace(api_key, "***") if api_key else message)[:180], []

        records = {}
        capabilities = ("supports_reasoning", "supports_image_input", "supports_audio_input")
        for item in models or []:
            if not isinstance(item, dict) or not isinstance(item.get("id"), str):
                continue
            model_id = self._identity_text(item["id"])
            if model_id:
                records[model_id] = {
                    "id": model_id, "name": item.get("name") or model_id,
                    "context_tokens_k": item.get("context_tokens_k"),
                    **{key: bool(item.get(key)) for key in capabilities},
                }
        if not records:
            return False, "未返回任何模型", []
        return True, f"发现 {len(records)} 个模型", list(records.values())

    def _resolve_discovery_key(self, base_url: str, api_key: str = "") -> str:
        """只有显式指定的密钥可以跳过端点匹配。"""
        text = self._identity_text
        key = text(api_key)
        if key:
            return key
        endpoint = text(base_url)
        key = text(getattr(self, "_discovery_api_key_runtime", ""))
        if key and endpoint and endpoint == text(getattr(self, "_discovery_base_url_runtime", "")):
            return key
        key = text(self._discover_api_key)
        configured = text(getattr(self, "_bound_discovery_url", self._discover_base_url))
        if key and endpoint and endpoint == configured:
            return key
        current = self._current_llm_config()
        if base_url and endpoint == text(current.get("LLM_BASE_URL")):
            return text(current.get("LLM_API_KEY"))
        return ""

    def _running_discovery(self, base_url: str) -> dict:
        return {"status": "running", "base_url": base_url, "started_at": self._now(), "providers": {}}

    def _start_discovery(self, base_url: str = "", api_key: str = "", pid: str = "") -> str:
        if pid:
            profile = self._find_by_id(self._load_profiles(), pid)
            if not profile:
                return "探测失败：模板不存在"
            llm = self._effective_llm(self._profile_llm(profile))
            saved_url = self._identity_text(llm.get("LLM_BASE_URL"))
            if base_url and self._identity_text(base_url) != saved_url and not api_key:
                return "探测失败：为模板指定不同地址时不会复用其 API Key，请显式填写 API Key"
            if not base_url and not saved_url:
                return "探测失败：模板未保存基础 URL，请填写端点及其对应的 API Key"
            base_url = self._identity_text(base_url or saved_url)
            api_key = api_key or str(llm.get("LLM_API_KEY") or "")
        else:
            base_url = (base_url.strip() or self._discover_base_url
                        or self._identity_text(self._current_llm_config().get("LLM_BASE_URL")))
        api_key = self._resolve_discovery_key(base_url, api_key)
        if not base_url:
            return "探测失败：请先填写 LLM 基础 URL"
        if "://" in base_url and not base_url.lower().startswith(("http://", "https://")):
            return "探测失败：仅支持 http/https 端点"
        if not api_key:
            return "探测失败：请先填写 API Key"

        with self._lock:
            if self._load_discovery().get("status") == "running":
                return "探测正在进行中，请稍后刷新查看结果"
            self._discovery_api_key_runtime = api_key
            self._discovery_base_url_runtime = base_url
            args = (base_url, api_key, self._generation, self._stop_event)
            self._save_discovery(self._running_discovery(base_url))
        threading.Thread(target=self._discovery_worker, args=args, daemon=True).start()
        return f"已开始探测 {self._host_of(base_url)} 的可用模型，稍后在数据详情页查看结果"

    def _discovery_worker(self, base_url: str, api_key: str, generation: int, stop_event: threading.Event):
        task = (generation, stop_event)
        result = self._running_discovery(base_url)
        providers = result["providers"]
        try:
            host = self._host_of(base_url)
            for provider in self._discovery_providers(base_url):
                if self._is_cancelled(*task):
                    return
                ok, message, models = self._list_models(provider, self._provider_url(provider, base_url), api_key)
                if self._is_cancelled(*task):
                    return
                if provider == "openai" and (protocol := self._detected_protocol(base_url)):
                    models = [dict(model, api_protocol=protocol) for model in models]
                providers[provider] = {
                    "label": self._DISCOVER_PROVIDERS.get(provider, provider),
                    "ok": ok, "message": message, "count": len(models), "models": models,
                }
                logger.info(f"{self.plugin_name}：探测 [{provider}] {host} - {message}")
                self._save_discovery(dict(result))
            if self._discover_auto_import:
                # 只给导入副本附上本轮任务，持久化目录不得包含停止事件或密钥。
                if self._is_cancelled(*task):
                    return
                result["import_message"] = self._import_discovered(api_key=api_key, discovery=dict(result, _task=task))
                result["imported_at"] = self._now()
            result.update(status="done", finished_at=self._now())
            if self._is_cancelled(*task):
                return
            self._save_discovery(result)
            if not self._is_cancelled(*task):
                summary = "、".join(f"{info['label'] or pid}：{info['count']} 个"
                                   for pid, info in providers.items() if info["ok"]) or "没有协议探测成功"
                self._notify_safe("智能助手模型探测完成",
                                  f"端点：{host}\n{summary}\n{result.get('import_message') or '未自动导入模板'}")
        except Exception as err:
            error = str(err).replace(api_key, "***") if api_key else str(err)
            result.update(status="error", message=self._sanitize(error)[:180], finished_at=self._now())
            if not self._is_cancelled(*task):
                self._save_discovery(result)
            logger.error(f"{self.plugin_name}：模型探测失败 - {result['message']}")
        finally:
            if generation == getattr(self, "_generation", generation) and self._is_cancelled(*task):
                current = self._load_discovery()
                if current.get("status") == "running":
                    current.update(status="error", message="任务已停止", finished_at=self._now())
                    self._save_discovery(current)

    def _model_endpoint(self, provider: str, base_url: str, api_key: str, model: dict) -> dict:
        """查重和快照使用相同的协议与凭据边界，命中已有模板时跳过参数转换。"""
        protocol = self._g_api_protocol if self._apply_global else getattr(self._settings, "LLM_API_PROTOCOL", None)
        if provider == "openai" and not self._apply_global:
            protocol = model.get("api_protocol") or self._detected_protocol(base_url) or protocol
        llm = {"LLM_PROVIDER": provider, "LLM_MODEL": str(model.get("id")),
               "LLM_BASE_URL": self._provider_url(provider, base_url), "LLM_API_PROTOCOL": str(protocol or "auto")}
        if self._include_credentials and api_key:
            llm["LLM_API_KEY"] = api_key
        return llm

    def _model_snapshot(self, provider: str, base_url: str, api_key: str, model: dict,
                        *, temperature: Any = _TEMPERATURE_UNSET) -> dict:
        if temperature is _TEMPERATURE_UNSET:
            temperature = self._current_llm_config().get("LLM_TEMPERATURE")
        settings = self._settings
        context = self._to_int(model.get("context_tokens_k"), 0)
        llm = self._model_endpoint(provider, base_url, api_key, model)
        llm.update({
            "LLM_BASE_URL_PRESET": None, "LLM_USER_AGENT": None,
            "LLM_USE_PROXY": not _local_url(base_url) and bool(getattr(settings, "LLM_USE_PROXY", False)),
            "LLM_THINKING_LEVEL": str(getattr(settings, "LLM_THINKING_LEVEL", None) or "off"),
            "LLM_WEB_SEARCH_MODE": str(getattr(settings, "LLM_WEB_SEARCH_MODE", None) or "local"),
            "LLM_TEMPERATURE": None if temperature is None else float(temperature),
            "LLM_SUPPORT_IMAGE_INPUT": bool(model.get("supports_image_input")),
            "LLM_SUPPORT_AUDIO_INPUT": bool(model.get("supports_audio_input")),
            "LLM_SUPPORT_AUDIO_OUTPUT": False,
            "LLM_MAX_CONTEXT_TOKENS": context or self._to_int(getattr(settings, "LLM_MAX_CONTEXT_TOKENS", 256), 256),
        })
        return {"snapshot": {"llm": self._overlay_global(llm)}}

    def _profile_name_for(self, profiles: list[dict], provider: str, base_url: str, model_id: str) -> str:
        label = self._DISCOVER_PROVIDERS.get(provider, provider)
        base = f"{model_id} · {label} · {self._host_of(base_url)}"
        name = base
        index = 1
        while self._find_by_name(profiles, name):
            index += 1
            name = f"{base} #{index}"
        return name

    @staticmethod
    def _parse_list(text: Any) -> list[str]:
        items = text if isinstance(text, (list, tuple)) else re.split(r"[,\n\r、；;|]", str(text or ""))
        names = (str(item).strip() for item in items)
        return list(dict.fromkeys(name for name in names if name))

    def _preferred_provider(self, model_id: str, available: list[str]) -> str | None:
        if not available:
            return None
        lower = str(model_id or "").lower()
        for provider, keywords in self._MODEL_PROVIDER_HINTS:
            if provider in available and any(key in lower for key in keywords):
                return provider
        return next((p for p in self._PROVIDER_FALLBACK_ORDER if p in available), available[0])

    def _collect_discovered(self, discovery: dict, provider_filter: str = "") -> dict:
        models = {}
        for provider, info in (discovery.get("providers") or {}).items():
            if (provider_filter and provider != provider_filter) or not (info or {}).get("ok"):
                continue
            for model in info.get("models") or []:
                model_id = str(model.get("id") or "")
                if model_id:
                    models.setdefault(model_id, {})[provider] = model
        return models

    def whitelist_status(self, discovery: dict) -> dict[str, list[str]]:
        known = {name.lower() for name in self._collect_discovered(discovery)}
        return {
            "hit": [name for name in self._whitelist if name.lower() in known],
            "miss": [name for name in self._whitelist if name.lower() not in known],
        }

    def _append_discovered(self, profiles: list[dict], provider: str, model: dict, base_url: str,
                           api_key: str, temperature: Any) -> tuple[bool, str]:
        """调用方持有状态锁，入锁前已读取温度，避免反向获取应用锁。"""
        candidate = self._model_endpoint(provider, base_url, api_key, model)
        for profile in profiles:
            if candidate.get("LLM_API_KEY") and not self._profile_llm(profile).get("LLM_API_KEY"):
                # 旧的无密钥快照不可吞掉本次明确提供的密钥，也不覆盖其原有配置。
                continue
            if self._profile_is_active(profile, candidate):
                return False, profile.get("name")
        name = self._profile_name_for(profiles, provider, base_url, candidate["LLM_MODEL"])
        snapshot = self._model_snapshot(provider, base_url, api_key, model, temperature=temperature)
        profiles.append({**self._new_profile(name), "source": "discover", **snapshot})
        return True, name

    def _add_model_profile(self, provider: str, model_id: str) -> str:
        discovery = self._load_discovery()
        base_url = discovery.get("base_url") or self._discover_base_url
        api_key = self._resolve_discovery_key(base_url)
        if self._provider_needs_api_key(provider) and not api_key:
            return "添加失败：探测密钥已失效，请重新探测或填写 API Key"
        info = (discovery.get("providers") or {}).get(provider) or {}
        model = next((m for m in info.get("models") or [] if str(m.get("id")) == model_id), None)
        if not model:
            return "添加失败：探测结果中没有该模型"
        added, _, name = self._save_discovered([(provider, model)], base_url, api_key)
        if not added:
            return f"模板已存在：{name}"
        return self._profile_result(f"已添加模板 [{name}]")

    def _import_discovered(self, provider_filter: str = "", api_key: str = "", discovery: dict | None = None) -> str:
        task = discovery.get("_task") if isinstance(discovery, dict) else None
        if not isinstance(discovery, dict):
            discovery = self._load_discovery()
        base_url = discovery.get("base_url") or self._discover_base_url
        api_key = self._resolve_discovery_key(base_url, api_key)
        if not discovery.get("providers"):
            return "导入失败：没有探测结果"
        models = self._collect_discovered(discovery, provider_filter)
        if not models:
            return "导入完成：没有可用的探测结果"

        # 白名单指定顺序、忽略大小写，不受正则和协议上限限制。
        whitelist = bool(self._whitelist)
        try:
            pattern = self._catalog_filter()
        except ValueError as error:
            return f"导入失败：{error}"
        smart = whitelist or (self._discover_smart_match and not provider_filter)
        canonical = {name.lower(): name for name in models} if whitelist else {}
        plan, missed = [], []
        for name in self._whitelist or models:
            model_id = canonical.get(name.lower()) if whitelist else name
            if pattern and not pattern.search(model_id):
                continue
            choices = models.get(model_id, {})
            if smart:
                provider = self._preferred_provider(model_id, list(choices))
                if provider:
                    plan.append((provider, choices[provider]))
                elif whitelist:
                    missed.append(name)
            else:
                plan.extend(choices.items())
        if any(self._provider_needs_api_key(provider) for provider, _ in plan) and not api_key:
            return "导入失败：探测密钥已失效（插件重载后需重新探测或填写 API Key），已拒绝创建无密钥模板"
        saved = self._save_discovered(plan, base_url, api_key, limit=0 if whitelist else self._discover_limit, task=task)
        if saved is None:
            return "任务已停止"
        added, skipped, _ = saved
        text = f"已导入 {added} 个模板，跳过 {skipped} 个已存在"
        if whitelist:
            text += "（按白名单）"
            if missed:
                text += f"，白名单未探测到：{'、'.join(missed[:6])}"
        if added:
            with self._lock:
                if task and self._is_cancelled(*task):
                    return "任务已停止"
                self._add_log(text)
                self._save_runtime()
        return self._profile_result(text)

    def _save_discovered(self, plan, base_url, api_key, *, limit=0, task=None) -> tuple | None:
        """提交前复查任务，取消时丢弃本地新增项。单项添加还需返回模板名称。"""
        temperature = self._current_llm_config().get("LLM_TEMPERATURE")
        counts = Counter()
        skipped = 0
        name = ""
        with self._lock:
            profiles = self._load_profiles().copy()
            for provider, model in plan:
                if task and self._is_cancelled(*task):
                    return None
                if limit and counts[provider] >= limit:
                    continue
                created, name = self._append_discovered(profiles, provider, model, base_url, api_key, temperature)
                if created:
                    counts[provider] += 1
                else:
                    skipped += 1
            if task and self._is_cancelled(*task):
                return None
            if counts:
                self._save_profiles(profiles)
        return sum(counts.values()), skipped, name

    def _normalize_names(self, scope: str = "discover") -> str:
        def rename(profile, profiles):
            if scope != "all" and profile.get("source") != "discover":
                return False
            llm = self._profile_llm(profile)
            provider, model_id = llm.get("LLM_PROVIDER"), llm.get("LLM_MODEL")
            if not provider or not model_id:
                return False
            others = [item for item in profiles if item is not profile]
            name = self._profile_name_for(others, provider, llm.get("LLM_BASE_URL") or "", model_id)
            if name == profile.get("name"):
                return False
            profile["name"] = name
            return True

        renamed = self._update_profiles(rename)
        text = f"已规范 {renamed} 个模板名称"
        logger.info(f"{self.plugin_name}：{text}（范围 {scope}）")
        return text

    def _prune_offlist(self) -> str:
        if not self._whitelist:
            return "未配置白名单，未做清理"
        allow = {name.lower() for name in self._whitelist}
        removed = set()
        protected = 0
        with self._apply_lock, self._lock:
            profiles = self._load_profiles()
            for profile in profiles:
                if profile.get("source") != "discover":
                    continue
                if str(self._profile_llm(profile).get("LLM_MODEL") or "").lower() in allow:
                    continue
                if self._deletion_blocker(profile["id"]):
                    protected += 1
                else:
                    removed.add(profile["id"])
            if removed:
                self._remove_profiles(profiles, removed)
        text = f"已清理 {len(removed)} 个名单外模板" if removed else "没有需要清理的名单外模板"
        if protected:
            text += f"，保留 {protected} 个正在使用的模板"
        if removed:
            self._add_log(text)
            self._save_runtime()
        return self._profile_result(text)
