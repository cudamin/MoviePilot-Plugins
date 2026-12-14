"""直连、路由和聚合模式。代理只向宿主投影本机连接，真实供应商保留在模板中。"""

import re
from contextlib import ExitStack, contextmanager
from copy import deepcopy

from app.sdk.logging import logger

from .routing import RoutingMixin

MODE_NAMES = {"direct": "直连", "route": "路由", "stack": "聚合"}
MODE_DATA_KEY = "switch_mode"
PUBLIC_MODE_DEFAULTS = dict(active="direct", view="direct", direct_id="", route_id="", stack_members=[],
                            stack_keys={}, selected_model="", revision=0, attached=False)


def _slug(value: str) -> str:
    return re.sub("[^a-z0-9]+", "-", str(value).lower()).lstrip("-")[:24].rstrip("-")


def _owns_gateway(raw: dict, gateway: dict) -> bool:
    return raw.get("LLM_BASE_URL") == gateway.get("base_url") and raw.get("LLM_API_KEY") == gateway.get("api_key")


class ModeMixin(RoutingMixin):
    _gateway = None

    def _mode_state(self) -> dict:
        with self._lock:
            if getattr(self, "_mode", None) is None:
                saved = self.get_data(MODE_DATA_KEY)
                defaults = dict(PUBLIC_MODE_DEFAULTS, gateway={})
                state = {**defaults, **saved} if isinstance(saved, dict) else defaults
                self._mode = deepcopy(state)
            return self._mode

    def _save_mode(self) -> None:
        with self._lock:
            self.save_data(MODE_DATA_KEY, self._mode_state())

    def _mode_active(self) -> str:
        value = self._mode_state()["active"]
        return value if value in MODE_NAMES else "direct"

    def _mode_view(self) -> str:
        value = self._mode_state()["view"]
        return value if value in MODE_NAMES else self._mode_active()

    def _mode_status(self) -> dict:
        state = self._mode_state()
        public = {key: deepcopy(state[key]) for key in PUBLIC_MODE_DEFAULTS}
        public.update(explicit_mode=state.get("explicit_mode"), stack_default_id=state["route_id"])
        public["gateway"] = {"base_url": (state["gateway"] or {}).get("base_url", "")}
        return public

    def _mode_ready(self) -> bool:
        return self._mode_active() == "direct" or bool(self._gateway and self._mode_state()["attached"])

    def gateway_mode_revision(self) -> int:
        return int(self._mode_state()["revision"] or 0)

    def _validate_mode(self, mode: str) -> str:
        if mode not in MODE_NAMES:
            raise ValueError("模式只能是直连、路由或聚合")
        return mode

    def _set_mode_view(self, mode: str) -> str:
        self._validate_mode(mode)
        with self._lock:
            self._mode_state()["view"] = mode
            self._save_mode()
        return f"正在查看{MODE_NAMES[mode]}模式"

    def _raw_llm_config(self) -> dict:
        return {k: getattr(self._settings, k, None) for k in self._LLM_SETTING_KEYS if hasattr(self._settings, k)}

    def _direct_llm(self, profiles=None) -> dict:
        state = self._mode_state()
        direct = self._find_by_id(self._load_profiles() if profiles is None else profiles, state["direct_id"])
        snapshot = state.get("direct_snapshot") or {}
        template = self._profile_llm(direct or {})
        config = {**snapshot, **template}
        # 未提供密钥的模板只有在合并后的端点完全一致时才能沿用原密钥。
        if direct and not template.get("LLM_API_KEY"):
            fields = ("LLM_PROVIDER", "LLM_BASE_URL", "LLM_BASE_URL_PRESET")
            same = all(self._identity_text(config.get(k)) == self._identity_text(snapshot.get(k)) for k in fields)
            config["LLM_API_KEY"] = snapshot.get("LLM_API_KEY") if same else ""
        return deepcopy(config)

    def _route_candidate(self, pid: str) -> dict:
        profiles = self._load_profiles()
        return self._profile_candidate(self._find_by_id(profiles, pid), profiles)

    def _profile_candidate(self, profile, profiles) -> dict:
        if not profile:
            raise ValueError("路由供应商配置不存在")
        llm = self._overlay_global(self._effective_llm(self._profile_llm(profile)))
        if not llm.get("LLM_API_KEY"):
            direct = self._direct_llm(profiles)
            if self._profile_key_compatible(llm, direct):
                llm["LLM_API_KEY"] = direct.get("LLM_API_KEY")
        if str(llm.get("LLM_PROVIDER") or "") not in (*self._DISCOVER_PROVIDERS, "google", "anthropic-compatible"):
            raise ValueError("本地代理支持 OpenAI 兼容、DeepSeek、Gemini 与 Anthropic API Key 配置")
        if not llm.get("LLM_MODEL") or not llm.get("LLM_API_KEY"):
            raise ValueError("路由配置需要模型和所属端点的 API Key")
        gateway = self._mode_state()["gateway"] or {}
        if llm["LLM_API_KEY"] == gateway.get("api_key"):
            raise ValueError("网关凭据不能作为上游 API Key")
        base = str(llm.get("LLM_BASE_URL") or "").rstrip("/")
        if base and base == str(gateway.get("base_url") or "").rstrip("/"):
            raise ValueError("不能将代理上游配置指向自身")
        return {"id": profile["id"], "name": profile.get("name") or profile["id"], "llm": llm}

    def _real_llm_config(self) -> dict:
        active = self._mode_active()
        if active == "direct" or not self._mode_ready():
            return self._raw_llm_config()
        state = self._mode_state()
        selected = state["selected_model"] or ""
        if active == "stack" and selected.startswith("ccs-"):
            return self.gateway_candidates(selected)[0]["llm"]
        return self._route_candidate(state["route_id"])["llm"]

    def _selected_stack_id(self) -> str:
        state = self._mode_state()
        alias = (state["selected_model"] or "").partition("/")[0]
        return state["stack_keys"].get(alias[4:], "") if alias.startswith("ccs-") else ""

    def _discard_profile_references(self, removed: set) -> None:
        """清除失效指针并作废在途结果，保留永久聚合 key。"""
        state = self._mode_state()
        for field in ("direct_id", "route_id"):
            if state[field] in removed:
                state[field] = ""
        state["stack_members"] = [pid for pid in state["stack_members"] if pid not in removed]
        if self._selected_stack_id() in removed:
            state["selected_model"] = ""
        state["revision"] += 1

    def _allocate_stack_key(self, profile: dict) -> str:
        keys = self._mode_state()["stack_keys"]
        for key, pid in keys.items():
            if pid == profile["id"]:
                return key
        base = _slug(profile.get("name") or "") or _slug(profile["id"]) or "provider"
        key, suffix = base, 2
        while key in keys:
            key = f"{base}-{suffix}"
            suffix += 1
        keys[key] = profile["id"]
        return key

    def _join_stack(self, candidate: dict) -> None:
        members = self._mode_state()["stack_members"]
        if candidate["id"] not in members:
            members.append(candidate["id"])
            self._allocate_stack_key(candidate)

    def _gateway_catalog(self) -> list[dict]:
        state = self._mode_state()
        profiles = self._load_profiles()
        keys = {owner: key for key, owner in reversed(state["stack_keys"].items())}
        catalog = []
        for pid in state["stack_members"]:
            profile = self._find_by_id(profiles, pid) or {}
            model = str(self._profile_llm(profile).get("LLM_MODEL") or "")
            key = keys.get(pid)
            if key and model:
                name = profile.get("name") or pid
                catalog.append({"id": f"ccs-{key}/{model}", "name": f"{name} / {model}",
                                "provider_id": pid, "provider_name": name, "model": model})
        return catalog

    def gateway_models(self) -> list[dict]:
        active = self._mode_active()
        if active == "direct":
            return []
        candidate = self._route_candidate(self._mode_state()["route_id"])
        models = [{"id": candidate["llm"]["LLM_MODEL"], "object": "model", "owned_by": candidate["name"]}]
        if active == "stack":
            models.extend({"id": item["id"], "object": "model", "owned_by": item["provider_name"]}
                          for item in self._gateway_catalog())
        return models

    def _valid_routes(self, ids=None):
        # 一次读取队列快照，避免每个请求为每个候选重新反序列化整个模板库。
        profiles = self._load_profiles()
        by_id = {p["id"]: p for p in profiles}
        if ids is None:
            ids = (pid for pid, p in by_id.items() if self._in_failover_queue(p))
        for pid in ids:
            try:
                yield self._profile_candidate(by_id.get(pid), profiles)
            except ValueError:
                continue

    def gateway_candidates(self, model: str) -> list[dict]:
        """聚合别名只允许固定成员，保留前缀有误时拒绝回退到默认路由。"""
        state = self._mode_state()
        active = self._mode_active()
        if active == "direct" or not state["attached"]:
            raise ValueError("本地代理模式未启用")
        if str(model).startswith("ccs-"):
            if active != "stack" or "/" not in model:
                raise ValueError("该聚合模型在当前模式不可用")
            key, upstream_model = model[4:].split("/", 1)
            pid = state["stack_keys"].get(key)
            if not pid or not upstream_model or pid not in state["stack_members"]:
                raise ValueError("聚合模型所属供应商已移除或模型标识无效")
            candidate = self._route_candidate(pid)
            if upstream_model != candidate["llm"]["LLM_MODEL"]:
                raise ValueError("该聚合模型已不在供应商目录中")
            return [candidate]
        if active == "stack" or not self._auto_failover:
            return [self._route_candidate(state["route_id"])]
        with self._lock:
            candidates = [c for c in self._valid_routes() if self._route_available(c)]
            if not candidates:
                raise ValueError("自动切换队列没有可用供应商")
            return self._rank_routes(candidates)[:self._FAILOVER_MAX_TRY]

    def gateway_permit(self, candidate: dict) -> bool:
        with self._lock:
            revision = self.gateway_mode_revision()
            if candidate.setdefault("_gateway_revision", revision) != revision:
                return False
            if self._mode_active() != "route" or not self._auto_failover:
                return True
            circuit = self._circuit_for(candidate["llm"])
            permit = circuit.allow_request()
            candidate["_gateway_circuit"] = circuit
            candidate["_gateway_halfopen"] = permit.used_half_open_permit
            return permit.allowed

    def gateway_record(self, candidate: dict, success: bool | None) -> None:
        with self._lock:
            circuit = candidate.pop("_gateway_circuit", None)
            halfopen = candidate.pop("_gateway_halfopen", False)
            revision = self.gateway_mode_revision()
            if success is None or candidate.get("_gateway_revision", revision) != revision:
                if circuit:
                    circuit.release_permit_neutral(halfopen)
                return
            if circuit:
                (circuit.record_success if success else circuit.record_failure)(halfopen)
            if self._mode_active() == "route" and success is True:
                self._mode_state()["route_id"] = candidate["id"]
                self._save_mode()
            self._add_log(f"{'调用成功' if success else '调用失败'}：{candidate.get('name') or candidate['id']}")
            self._save_runtime()

    @contextmanager
    def _commit_mode(self, before: dict, *, activating=False):
        """启用模式要恢复整份连接和待提交记录，聚合编辑只恢复已改写的能力字段。"""
        rollback = self._raw_llm_config() if activating else {}
        try:
            yield rollback
            self._mode_state()["revision"] += 1
            self._save_mode()
        except Exception:
            if activating:
                if self._raw_llm_config() != rollback:
                    self._update_settings_checked(rollback, "代理模式失败恢复")
                self._mode = before
                self._save_mode()
            else:
                self._mode = before
                if rollback:
                    self._update_settings_checked(rollback, "聚合配置恢复")
            raise

    def _save_route_change(self, before: dict) -> None:
        with self._commit_mode(before) as rollback:
            if self._mode_active() != "stack" or not self._mode_ready():
                return
            gateway = self._mode_state()["gateway"]
            raw = self._raw_llm_config()
            if not _owns_gateway(raw, gateway):
                raise RuntimeError("宿主连接已更改，请重新启用聚合模式")
            projection = self._proxy_projection(gateway, "stack")
            fields = ("LLM_MODEL", "LLM_MAX_CONTEXT_TOKENS", "LLM_SUPPORT_IMAGE_INPUT")
            changes = {k: projection[k] for k in fields if raw.get(k) != projection[k]}
            self._update_settings_checked(changes, "聚合模型与能力更新")
            rollback.update({k: raw.get(k) for k in changes})

    @contextmanager
    def _edit_route(self):
        with self._apply_lock, self._lock:
            state = self._mode_state()
            before = deepcopy(state)
            yield state
            self._save_route_change(before)

    def _select_route(self, pid: str) -> str:
        with self._edit_route() as state:
            candidate = self._route_candidate(pid)
            state["route_id"] = pid
            if self._mode_active() == "stack":
                self._join_stack(candidate)
        return f"已选择路由供应商 [{candidate['name']}]"

    def _toggle_stack(self, pid: str) -> str:
        with self._edit_route() as state:
            candidate = self._route_candidate(pid)
            if pid not in state["stack_members"]:
                self._join_stack(candidate)
                return "已加入聚合"
            if pid == state["route_id"]:
                raise ValueError("请先更换默认供应商，再移出当前默认供应商")
            if self._mode_active() == "stack" and pid == self._selected_stack_id():
                raise ValueError("请先选择其他聚合模型，再移出当前模型所属供应商")
            state["stack_members"].remove(pid)
            return "已移出聚合"

    def _select_stack_model(self, model: str) -> str:
        with self._edit_route() as state:
            if self._mode_active() != "stack":
                raise ValueError("请先启用聚合模式")
            self.gateway_candidates(model)
            if model not in {item["id"] for item in self._gateway_catalog()}:
                raise ValueError("请选择聚合目录中已发布的模型")
            state["selected_model"] = model
        return "已选择聚合模型"

    def _new_gateway(self):
        factory = getattr(self, "_gateway_factory", None)
        if factory:
            return factory()
        from .gateway import LocalGateway
        return LocalGateway(self)

    def _proxy_projection(self, gateway: dict, mode: str) -> dict:
        state = self._mode_state()
        model = state["selected_model"] if mode == "stack" else ""
        if model and model not in {item["id"] for item in self._gateway_catalog()}:
            state["selected_model"] = model = ""
        # 宿主能力取所有可用成员的交集，温度交由网关按候选模板解析。
        ids = state["stack_members"] if mode == "stack" else [p["id"] for p in self._load_profiles()]
        members = [c["llm"] for c in self._valid_routes(ids)]
        limits = (self._to_int(llm.get("LLM_MAX_CONTEXT_TOKENS"), 128) for llm in members)
        return {"LLM_PROVIDER": "openai", "LLM_MODEL": model or "mp-switch-route",
                "LLM_API_KEY": gateway["api_key"], "LLM_BASE_URL": gateway["base_url"],
                "LLM_BASE_URL_PRESET": "", "LLM_USER_AGENT": "", "LLM_USE_PROXY": False,
                "LLM_THINKING_LEVEL": "off", "LLM_API_PROTOCOL": "chat_completions",
                "LLM_TEMPERATURE": None, "LLM_WEB_SEARCH_MODE": "local",
                "LLM_MAX_CONTEXT_TOKENS": max(1, min(limits, default=128)),
                "LLM_SUPPORT_IMAGE_INPUT": bool(members) and all(m.get("LLM_SUPPORT_IMAGE_INPUT") for m in members),
                "LLM_SUPPORT_AUDIO_INPUT": False, "LLM_SUPPORT_AUDIO_OUTPUT": False}

    def _activate_mode(self, mode: str) -> str:
        self._validate_mode(mode)
        if mode == "direct":
            self._leave_proxy(keep_mode=False)
            return "已启用直连模式"
        # 关闭监听会等待在途请求，退出栈必须比两把锁更晚释放。
        with ExitStack() as cleanup, self._apply_lock, self._lock:
            if not self._enabled:
                raise ValueError("请先启用 MP Switch，再启用本地代理模式")
            state = self._mode_state()
            listener = self._gateway
            with self._commit_mode(deepcopy(state), activating=True) as previous:
                if self._mode_active() == "direct":
                    profiles = self._load_profiles()
                    matched = next((p for p in profiles if self._same_endpoint(self._profile_llm(p), previous)), {})
                    state.update(direct_snapshot=previous, direct_id=matched.get("id", ""))
                    if not state["route_id"]:
                        state["route_id"] = (matched or next(iter(profiles), {})).get("id", "")
                candidate = self._route_candidate(state["route_id"])
                if mode == "stack":
                    self._join_stack(candidate)
                gateway = state["gateway"]
                if not listener:
                    listener = self._new_gateway()
                    cleanup.callback(listener.stop)
                    gateway = listener.start()
                projection = self._proxy_projection(gateway, mode)
                # 先保存待发布的投影，意外中断时可凭网关信息恢复直连。
                state.update(gateway=gateway, pending={"mode": mode, "projection": projection})
                self._save_mode()
                self._update_settings_checked(projection, "代理模式连接投影")
                state.update(active=mode, view=mode, attached=True, explicit_mode=True)
                state.pop("pending", None)
            self._gateway = listener
            cleanup.pop_all()
        return f"已启用{MODE_NAMES[mode]}模式"

    def _restore_direct_owned(self) -> None:
        state = self._mode_state()
        if not _owns_gateway(self._raw_llm_config(), state["gateway"] or {}):
            return
        # 原本未配置的直连直接恢复快照，不能借用同模型模板的密钥。
        snapshot = state.get("direct_snapshot") or {}
        if ("LLM_API_KEY" in snapshot and not snapshot["LLM_API_KEY"]
                and self._provider_needs_api_key(snapshot.get("LLM_PROVIDER"))):
            self._update_settings_checked(snapshot, "恢复直连配置")
            return
        direct = self._direct_llm()
        if not direct:
            raise RuntimeError("无法恢复直连配置，暂不关闭代理")
        if self._provider_needs_api_key(direct.get("LLM_PROVIDER")) and not direct.get("LLM_API_KEY"):
            raise RuntimeError("直连供应商地址已变更但未提供所属密钥，请先修正配置")
        self._update_settings_checked(direct, "恢复直连配置")

    def _leave_proxy(self, *, keep_mode: bool) -> None:
        with ExitStack() as cleanup, self._apply_lock, self._lock:
            if keep_mode and not self._gateway:
                return
            state = self._mode_state()
            if keep_mode or self._mode_active() != "direct":
                self._restore_direct_owned()
                if self._gateway:
                    cleanup.callback(self._gateway.stop)
                    self._gateway = None
            if not keep_mode:
                state.update(active="direct", view="direct", explicit_mode=True)
            state["attached"] = False
            state["revision"] += 1
            self._save_mode()

    def _stop_mode_gateway(self) -> None:
        self._leave_proxy(keep_mode=True)

    def _init_modes(self) -> None:
        with self._apply_lock, self._lock:
            self._mode = None
            state = self._mode_state()
            wanted = self._mode_active()
            if state.get("pending") or wanted != "direct":
                self._restore_direct_owned()
                state.pop("pending", None)
            if wanted != "direct":
                state["attached"] = False
                # 旧版白名单清理可能删掉生效供应商，不能把下次对话静默交给其他成员。
                available = {profile["id"] for profile in self._load_profiles()}
                selected = self._selected_stack_id()
                missing = {state["route_id"], selected, *state["stack_members"]} - available - {""}
                if state["route_id"] not in available or (wanted == "stack" and selected in missing):
                    wanted = "direct"
                    state.update(active="direct", view="direct", explicit_mode=True)
                    self._add_log("原代理供应商已删除，已恢复直连，请重新选择供应商", "warn")
                if missing:
                    self._discard_profile_references(missing)
                self._save_mode()
        if wanted != "direct" and self._enabled:
            self._activate_mode(wanted)

    def _toggle_route_failover(self) -> str:
        with self._apply_lock, self._lock:
            if self._mode_active() != "route":
                raise ValueError("请先启用路由模式，聚合模式不进行故障转移")
            enabling = not self._auto_failover
            if enabling:
                pid = next((p["id"] for p in self._load_profiles() if self._in_failover_queue(p)), None)
                if pid is None:
                    pid = self._mode_state()["route_id"]
                    self._toggle_queue(pid)
                self._select_route(pid)
            else:
                self._mode_state()["revision"] += 1
            self._auto_failover = enabling
            self._save_persistent_config()
        return "已开启故障转移" if enabling else "已关闭故障转移"

    def _change_schedule(self, action, *args) -> str:
        """详情页动作不会触发宿主重载，操作完成并释放插件锁后刷新周期服务。"""
        message = action(*args)
        try:
            from app.sdk import scheduler

            scheduler.update_plugin_job(self.__class__.__name__)
        except Exception as error:
            logger.warning(f"{self.plugin_name}：刷新定时任务失败 - {self._sanitize(error)}")
            return f"{message}，但定时任务刷新失败，请重新保存插件配置"
        return message
