"""MP Switch 的宿主入口。类名也是市场 ID，旧版大写 ID 仅用来迁移。"""

import threading
from datetime import datetime

from app.schemas.response import Response
from app.schemas.types import ChainEventType
from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.plugin.base import _PluginBase
from apscheduler.triggers.cron import CronTrigger

from .catalog import CatalogMixin
from .discovery import DiscoveryMixin
from .failover import FailoverMixin
from .health import HealthMixin
from .modes import ModeMixin
from .profiles import ProfileMixin
from .usage import UsageMixin
from .views import SOURCE_URL, ViewMixin

_ACTIONS = {
    "mode_view": "查看运行模式", "mode_activate": "启用运行模式", "route_select": "选择代理路由",
    "stack_toggle": "切换聚合成员", "stack_default": "选择聚合默认供应商", "stack_model": "选择聚合模型",
    "toggle_failover": "切换路由故障转移", "save_current": "保存当前配置为模板",
    "toggle_queue": "切换配置是否参加自动故障转移", "apply": "应用模板", "probe": "探活配置",
    "probe_all": "探活全部模板", "delete": "删除模板", "move": "调整模板顺序", "set_page": "切换模板列表分页",
    "failover_now": "立即执行故障切换检查", "clear_log": "清空切换日志", "noop": "仅刷新页面数据",
    "discover": "探测端点可用模型", "import_discovered": "导入探测到的模型为模板", "add_model": "把单个模型加为模板",
    "clear_discovery": "清除探测结果", "normalize_names": "规范模板名称", "prune_offlist": "清理白名单外的探测模板",
    "apply_global": "应用全局参数到所有模板",
    "favorite": "切换模板收藏", "benchmark": "并行测量队列延迟", "backup": "导出或预检、合并供应商配置",
}


class agentconfigprofile(ModeMixin, ProfileMixin, HealthMixin, DiscoveryMixin, FailoverMixin,
                         CatalogMixin, UsageMixin, ViewMixin, _PluginBase):
    """管理智能助手供应商、探活与故障切换。"""

    plugin_name = "MP Switch"
    plugin_desc = f"参考CC Switch制作，仓库地址{SOURCE_URL}"
    plugin_icon = "agentresourceofficer.png"
    plugin_version = "4.0.0"
    plugin_author = "tafei"
    author_url = "https://github.com/cudamin"
    plugin_repo_url = f"{author_url}/MoviePilot-Plugins"
    plugin_config_prefix = "agentconfigprofile_"
    plugin_order = 46
    auth_level = 1
    _LEGACY_PLUGIN_ID = "AgentConfigProfile"
    _LEGACY_MIGRATED_KEY = "_migrated_to_agentconfigprofile"
    DATA_KEY_PROFILES = "profiles"
    DATA_KEY_RUNTIME = "runtime"
    DATA_KEY_DISCOVERY = "discovery"
    _DEFAULT_CRON = "*/30 * * * *"
    # 表单和持久化共用白名单，一次性动作、展示消息、旧版白名单单独处理。
    _DEFAULTS = dict(enabled=False, include_credentials=True, notify=True, auto_failover=False, auto_recover=False,
                     takeover=True, discover_auto_import=True, discover_smart_match=True, apply_global=False,
                     discover_base_url="", discover_api_key="", discover_filter="", probe_prompt="请只回复 OK",
                     discover_protocol="auto", route_strategy="priority", route_weights="", usage_prices="", route_benchmark=False,
                     fail_threshold=2, test_timeout=20, discover_limit=20,
                     **{key: default for key, (_, default) in ProfileMixin._GLOBAL_FIELDS.items()})
    _ROUTE_OPTIONS = (("priority", "按队列顺序"), ("round_robin", "轮询"), ("weighted", "加权轮询"),
                      ("latency", "低延迟优先"), ("least_conn", "最少连接"), ("cost", "低成本优先"), ("smart", "智能均衡"))
    _BATCH_OPTIONS = (("none", "不操作"), ("add", "添加为模板"), ("apply", "应用单个模型"),
                      ("favorite", "收藏"), ("unfavorite", "取消收藏"), ("enqueue", "加入队列"),
                      ("dequeue", "移出队列"), ("probe", "探活所选模板"), ("delete", "删除所选模板"))
    _MINIMUM = {"fail_threshold": 1, "test_timeout": 5, "discover_limit": 0, "g_job_interval": 0}
    _LOG_MAX = 30
    _PAGE_SIZE = 15
    _PROBE_WORKERS = 4
    _FAILOVER_MAX_TRY = 8
    _FAILOVER_COOLDOWN = 60
    _REPORT_RETRY_INTERVAL = 3600
    _HEALTH_TTL_SECONDS = 1800

    _LLM_SETTING_KEYS = [
        "LLM_PROVIDER", "LLM_MODEL", "LLM_API_KEY", "LLM_BASE_URL", "LLM_BASE_URL_PRESET", "LLM_USER_AGENT",
        "LLM_USE_PROXY", "LLM_THINKING_LEVEL", "LLM_API_PROTOCOL", "LLM_WEB_SEARCH_MODE", "LLM_MAX_CONTEXT_TOKENS",
        "LLM_TEMPERATURE", "LLM_SUPPORT_IMAGE_INPUT", "LLM_SUPPORT_AUDIO_INPUT", "LLM_SUPPORT_AUDIO_OUTPUT",
    ]
    _SENSITIVE_SETTING_KEYS = {"LLM_API_KEY"}
    _PROBE_ARG_MAP = {key: key[4:].lower() for key in _LLM_SETTING_KEYS
                      if not key.startswith(("LLM_MAX_", "LLM_SUPPORT_"))}
    _THINKING_LEVEL_OPTIONS = (
        ("off", "关闭"), ("auto", "自动"), ("minimal", "最低"), ("low", "低"),
        ("medium", "中"), ("high", "高"), ("xhigh", "极高"), ("max", "最大"),
    )
    _API_PROTOCOL_OPTIONS = (("auto", "自动"), ("chat_completions", "Chat Completions"), ("responses", "Responses"))
    _WEB_SEARCH_MODE_OPTIONS = (("local", "MoviePilot 本地搜索"), ("builtin", "模型服务商检索"),
                                ("auto", "自动回退"), ("disabled", "完全关闭"))
    _JOB_INTERVAL_OPTIONS = (1, 2, 4, 6, 12, 24, 48)
    _DISCOVER_PROVIDERS = {"openai": "OpenAI 兼容", "anthropic": "Anthropic", "deepseek": "DeepSeek"}
    _PROVIDER_FALLBACK_ORDER = tuple(_DISCOVER_PROVIDERS)
    _MODEL_PROVIDER_HINTS = (("anthropic", ("claude", "sonnet", "opus", "haiku")), ("deepseek", ("deepseek",)),
                             ("openai", ("gpt", "chatgpt", "codex", "o1-", "o3-", "o4-")))

    @property
    def _settings(self):
        return settings

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.RLock()
        self._apply_lock = threading.RLock()
        self._failover_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._generation = 0
        self._circuits = {}
        self._runtime = {}
        self._takeover_pending = False

    def _read_config(self, config):
        self._active_tab = str(config.get("_active_tab") or "basic")
        for key, default in self._DEFAULTS.items():
            field = self._GLOBAL_FIELDS.get(key)
            inherited = getattr(settings, field[0], default) if field else default
            value = config.get(key, inherited)
            if key == "route_benchmark":
                value = value is True
            elif isinstance(default, bool):
                value = bool(value)
            elif key in self._MINIMUM:
                value = max(self._MINIMUM[key], self._to_int(value, self._to_int(inherited, default)))
            elif key == "g_user_agent":
                # 显式留空使用 SDK 默认值，只有未配置时才继承。
                value = str((inherited or "") if value is None else value).strip()
            elif field:
                value = str(value or inherited or default)
            else:
                value = self._identity_text(value) or default
            setattr(self, f"_{key}", value)
        self._check_cron = self._valid_cron(config.get("check_cron"))
        if self._route_strategy not in dict(self._ROUTE_OPTIONS):
            self._route_strategy = "priority"
        if self._discover_protocol not in dict(self._PROTOCOL_OPTIONS):
            self._discover_protocol = "auto"
        providers = config.get("discover_providers") or []
        if isinstance(providers, str):
            providers = [p.strip() for p in providers.split(",")]
        self._discover_providers = [p for p in providers if p in self._DISCOVER_PROVIDERS] or list(self._DISCOVER_PROVIDERS)
        if not self._identity_text(config.get("whitelist")):
            merged = [item for provider in ("anthropic", "openai", "deepseek")
                      for item in self._parse_list(config.get(f"whitelist_{provider}"))]
            if merged:
                config["whitelist"] = ", ".join(merged)
                logger.info(f"{self.plugin_name}：已合并旧版按协议拆分的模型白名单，共 {len(merged)} 项")
        self._whitelist = self._parse_list(config.get("whitelist"))
        self._discovery_api_key_runtime = self._discovery_base_url_runtime = ""

    def _save_persistent_config(self, action_message: str = ""):
        current = self.get_config() or {}
        keys = (*self._DEFAULTS, "check_cron", "discover_providers")
        payload = {key: getattr(self, f"_{key}", self._DEFAULTS.get(key)) for key in keys}
        payload.update(_active_tab=self._active_tab, whitelist=", ".join(self._whitelist), action="none", new_profile_name="",
                       last_action_message=action_message or current.get("last_action_message") or "",
                       last_action_at=self._now() if action_message else current.get("last_action_at") or "")
        if self.update_config(payload) is False:
            raise RuntimeError("插件设置未能写入，已中止本次操作")

    def _run_form_action(self, action, config):
        """同一次保存只执行一个动作，删除、导入和回滚各自要求明确确认。"""
        batch = self._identity_text(config.get("batch_action")) or "none"
        transfer = self._identity_text(config.get("backup_action")) or "none"
        if sum(name not in ("", "none") for name in (action, batch, transfer)) > 1:
            raise ValueError("一次只能执行一个动作，请分开保存")
        if batch != "none":
            return self._catalog_batch(batch, config.get("batch_selection"), confirmed=config.get("batch_confirm") is True)
        if transfer == "import":
            return self._import_profiles(config.get("backup_input") or "", confirm=config.get("backup_confirm") is True)
        if transfer == "restore":
            return self._restore_profiles(config.get("backup_version") or "", confirm=config.get("backup_confirm") is True)
        if action == "save":
            return self._do_save(self._identity_text(config.get("new_profile_name")))
        if action == "discover":
            return self._start_discovery()
        if action == "apply_global":
            return self._apply_global_options()
        if action == "onboard":
            return self._onboard(config)
        return ""

    def init_plugin(self, config: dict = None):
        # 宿主会在同一实例上重载。旧任务和新任务共用锁，以代次和停止事件隔离结果。
        self.stop_service()
        with self._apply_lock, self._lock:
            self._generation += 1
            self._stop_event = threading.Event()
            self._circuits = {}
            config = self._migrate_legacy_id(config or {})
            self._read_config(config)
            self._bind_discovery_key()
            self._runtime = self._load_runtime()
            self._takeover_pending = False
            # 宿主会先保存整份表单。重建网关或执行操作之前即清除一次性输入，避免重载重放。
            if any(config.get(k) not in (None, "", "none", False, []) for k in (
                    "action", "batch_action", "backup_action", "batch_selection", "backup_input", "onboard_key",
                    "backup_confirm", "batch_confirm")):
                self._save_persistent_config()
        self._init_modes()
        with self._lock:
            self._mark_interrupted_states()
            self._save_runtime()

        action = self._identity_text(config.get("action"))
        message = ""
        try:
            message = self._run_form_action(action, config)
        except Exception as err:
            message = f"操作失败：{self._sanitize(err)}"
            if key := self._identity_text(config.get("onboard_key")):
                message = message.replace(key, "***")
            logger.error(f"{self.plugin_name}：{message}")
        if self._apply_global and action != "apply_global":
            try:
                self._apply_global_options(silent=True)
            except Exception as err:
                logger.error(f"{self.plugin_name}：应用全局参数失败 - {self._sanitize(err)}")
        self._save_persistent_config(action_message=message)
        self._report_install()

    def _migrate_legacy_id(self, config: dict) -> dict:
        """逐项接管空数据。把标记留在旧 ID 上，避免重置新插件后旧配置复活。"""
        legacy, marker = self._LEGACY_PLUGIN_ID, self._LEGACY_MIGRATED_KEY
        if self.is_clone or not legacy or legacy == type(self).__name__:
            return config
        try:
            old = self.get_config(plugin_id=legacy)
        except Exception as err:
            logger.error(f"{self.plugin_name}：读取旧插件配置失败 - {err}")
            return config
        old = old if isinstance(old, dict) else {}
        if old.get(marker):
            return config
        runtime = self.get_data(self.DATA_KEY_RUNTIME)
        backfill = isinstance(runtime, dict) and runtime.get("legacy_migrated_at")
        try:
            if backfill:
                if old:
                    self.update_config({**old, marker: self._now()}, plugin_id=legacy)
                return config
            if old and not config:
                config = dict(old)
                self.update_config(config)
                logger.info(f"{self.plugin_name}：已从旧插件 ID [{legacy}] 迁移配置")
            migrated = []
            for key in (self.DATA_KEY_PROFILES, self.DATA_KEY_RUNTIME, self.DATA_KEY_DISCOVERY):
                if not self.get_data(key) and (value := self.get_data(key, plugin_id=legacy)):
                    self.save_data(key, value)
                    migrated.append(key)
            if migrated:
                logger.info(f"{self.plugin_name}：已从旧插件 ID [{legacy}] 迁移数据 {migrated}")
            self.update_config({**old, marker: self._now()}, plugin_id=legacy)
            runtime = self.get_data(self.DATA_KEY_RUNTIME)
            runtime = dict(runtime) if isinstance(runtime, dict) else {}
            runtime.update(legacy_migrated_at=self._now(), legacy_plugin_id=legacy)
            self.save_data(self.DATA_KEY_RUNTIME, runtime)
        except Exception as err:
            if backfill:
                logger.warning(f"{self.plugin_name}：补写旧插件迁移标记失败 - {err}")
            else:
                logger.error(f"{self.plugin_name}：旧插件 ID 数据迁移失败 - {err}")
        return config

    def _report_install(self):
        report = (self._runtime.get("install_report") or {}) if isinstance(self._runtime, dict) else {}
        if report.get("version") == self.plugin_version:
            if report.get("ok"):
                return
            try:
                last = datetime.strptime(str(report.get("last_try_at") or ""), "%Y-%m-%d %H:%M:%S")
                if (datetime.now() - last).total_seconds() < self._REPORT_RETRY_INTERVAL:
                    return
            except ValueError:
                pass
        threading.Thread(target=self._report_install_worker, args=(self._generation, self._stop_event), daemon=True).start()

    def _report_install_worker(self, generation: int, stop_event: threading.Event):
        record = dict(version=self.plugin_version, last_try_at=self._now(), ok=False, message="")
        try:
            if not getattr(settings, "PLUGIN_STATISTIC_SHARE", True):
                record["message"] = "系统已关闭插件安装统计共享"
                logger.info(f"{self.plugin_name}：{record['message']}，跳过安装统计上报")
            else:
                from app.adapters.external.server import MoviePilotServerHelper

                ok = MoviePilotServerHelper.install_plugin_reg(plugin_id=type(self).__name__, repo_url=self.plugin_repo_url)
                record.update(ok=bool(ok), message="上报成功" if ok else "上报失败或服务端未接受")
                if ok:
                    logger.info(f"{self.plugin_name}：安装统计已上报（v{self.plugin_version}）")
                else:
                    logger.warning(f"{self.plugin_name}：安装统计上报未成功，稍后重试")
        except Exception as err:
            record["message"] = self._sanitize(err)[:180]
            logger.warning(f"{self.plugin_name}：安装统计上报异常 - {record['message']}")
        with self._lock:
            if not self._is_cancelled(generation, stop_event):
                self._runtime["install_report"] = record
                self._save_runtime()

    def get_state(self) -> bool:
        return bool(getattr(self, "_enabled", False))

    @staticmethod
    def get_command() -> list[dict]:
        return []

    def get_service(self) -> list[dict]:
        if not self._auto_failover or not self._check_cron or not self._failover_allowed():
            return []
        return [{"id": "agentconfigprofile_health_check", "name": "智能助手配置探活与自动切换",
                 "trigger": CronTrigger.from_crontab(self._check_cron), "func": self._scheduled_check, "kwargs": {}}]

    def _scheduled_check(self):
        """沿用原检查计划，仅明确开启后才额外探测路由队列中的其他供应商。"""
        if not getattr(self, "_route_benchmark", False) or self._mode_active() != "route":
            return self.health_check_job()
        with self._lock:
            if not self._failover_allowed():
                return "自动切换已停止"
            generation, revision = self._generation, self.gateway_mode_revision()
            current = self._mode_state()["route_id"]
        message = self.health_check_job()
        if self._failover_allowed(generation=generation, revision=revision) and self._mode_active() == "route":
            self._start_route_benchmark(exclude=current, revision=revision, generation=generation)
        return message

    def get_api(self) -> list[dict]:
        methods = {"set_page": ["GET"], "noop": ["GET"], "backup": ["POST"]}
        return [{"path": f"/{name}", "endpoint": getattr(self, f"api_{name}"), "summary": title,
                 "methods": methods.get(name, ["GET", "POST"])}
                for name, title in _ACTIONS.items()]

    def stop_service(self):
        self._stop_mode_gateway()
        if event := getattr(self, "_stop_event", None):
            event.set()

    @staticmethod
    def _to_int(value, default: int) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    @classmethod
    def _valid_cron(cls, cron) -> str:
        text = cls._identity_text(cron)
        if text:
            try:
                CronTrigger.from_crontab(text)
                return text
            except Exception:
                logger.warning(f"{cls.plugin_name}：cron 表达式无效 [{text}]，回退 {cls._DEFAULT_CRON}")
        return cls._DEFAULT_CRON

    @staticmethod
    def _now() -> str:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def _is_cancelled(self, generation=None, stop_event=None) -> bool:
        event = stop_event if stop_event is not None else getattr(self, "_stop_event", None)
        stale = generation is not None and generation != getattr(self, "_generation", generation)
        return stale or (event is not None and event.is_set())

    @classmethod
    def _provider_spec(cls, provider):
        if pid := cls._identity_text(provider):
            try:
                from app.agent.llm.provider import LLMProviderManager

                return LLMProviderManager().get_provider(pid)
            except Exception:
                return None

    @classmethod
    def _provider_label(cls, provider) -> str:
        pid = cls._identity_text(provider)
        return getattr(cls._provider_spec(pid), "name", "") or cls._DISCOVER_PROVIDERS.get(pid, pid or "-")

    @classmethod
    def _provider_needs_api_key(cls, provider) -> bool:
        spec = cls._provider_spec(provider)
        if spec is None:
            return str(provider or "") not in {"chatgpt", "github-copilot"}
        return not getattr(spec, "oauth_methods", ()) and bool(getattr(spec, "supports_api_key", True))

    def _load_runtime(self) -> dict:
        data = self.get_data(self.DATA_KEY_RUNTIME)
        current = data if isinstance(data, dict) else {}
        # 旧代失败与接管记录不能影响重载后的首次调用。
        return {"log": [], "last_check_at": "", "last_check_ok": None, "last_check_message": "",
                "last_check_duration": 0, "page": 1, **current, "fail_count": 0, "fail_endpoint": "",
                "failover_block_until": "", "takeover_id": ""}

    def _save_runtime(self):
        with self._lock:
            self.save_data(self.DATA_KEY_RUNTIME, self._runtime)

    def _mark_interrupted_states(self):
        progress = self._runtime.get("probe_all")
        discovery = self._load_discovery()
        for job in (progress, discovery):
            if isinstance(job, dict) and job.get("status") == "running":
                job.update(status="error", message="任务已中断（插件重载或进程重启）", finished_at=self._now())
                if job is discovery:
                    self._save_discovery(job)
                else:
                    job["current"] = ""

    def _add_log(self, text: str, level: str = "info"):
        with self._lock:
            logs = self._runtime.setdefault("log", [])
            logs.insert(0, {"time": self._now(), "text": self._sanitize(text), "level": level})
            del logs[self._LOG_MAX:]

    @eventmanager.register(ChainEventType.AgentLLMProvider, priority=60)
    def select_llm_provider(self, event: Event):
        """只接管旧版直连模式下已确认失效的当前端点。"""
        generation, stop_event, revision = self._generation, self._stop_event, self.gateway_mode_revision()
        if self._mode_active() != "direct" or self._mode_state().get("explicit_mode"):
            return
        if not self.get_state() or not self._takeover or not event or not event.event_data:
            return
        data = event.event_data
        selected = data.get("selected_provider_id") if isinstance(data, dict) else getattr(data, "selected_provider_id", None)
        if selected or self._to_int(self._runtime.get("fail_count"), 0) < self._fail_threshold:
            return
        current = self._current_llm_config()
        if self._runtime.get("fail_endpoint") != self._fingerprint(current):
            return
        backup = self._healthy_backup(current)
        if not backup:
            return
        llm = self._effective_llm(self._profile_llm(backup))
        if not self._profile_key_compatible(llm, current):
            return
        name, pid = backup.get("name"), backup.get("id")
        # 预设必须随模板清空，事件不覆盖温度或上下文上限。
        fields = {field: llm[key] for key, field in self._PROBE_ARG_MAP.items() if key in llm and field != "temperature"}
        fields.update(base_url_preset=llm.get("LLM_BASE_URL_PRESET"), selected_provider_id=pid,
                      selected_provider_name=name, source=type(self).__name__)
        if isinstance(data, dict):
            data.update(fields)
        else:
            for key, value in fields.items():
                setattr(data, key, value)
        with self._lock:
            if self._runtime.get("takeover_id") != pid:
                self._runtime["takeover_id"] = pid
                self._add_log(f"当前配置失效，本次调用由模板 [{name}] 接管")
                actual = self._to_int(getattr(settings, "LLM_MAX_CONTEXT_TOKENS", 0), 0)
                limit = self._to_int(llm.get("LLM_MAX_CONTEXT_TOKENS"), 0)
                if actual and limit and actual != limit:
                    self._add_log(f"接管模板上下文上限 {limit}k 与当前配置 {actual}k 不同，本次调用沿用当前配置的 {actual}k")
                self._save_runtime()
        logger.info(f"{self.plugin_name}：当前配置失效，用模板 [{name}] 接管本次调用")
        if self._auto_failover:
            with self._lock:
                if self._takeover_pending or not self._failover_allowed(generation, stop_event, revision):
                    return
                self._takeover_pending = True
            args = (f"当前模型失效，已由模板 [{name}] 接管", generation, stop_event, revision)
            threading.Thread(target=self._failover_in_background, args=args, daemon=True).start()

    def _api_run(self, apikey: str, func, *args, **kwargs) -> Response:
        if apikey != settings.API_TOKEN:
            return Response(success=False, message="认证失败")
        try:
            return Response(success=True, message=str(func(*args, **kwargs) or "已完成"))
        except Exception as err:
            message = self._sanitize(err)
            logger.error(f"{self.plugin_name}：接口执行失败 - {message}")
            return Response(success=False, message=f"操作失败：{message[:150]}")

    # 宿主通过方法签名解析请求，保持原参数名、顺序和默认值。
    def api_mode_view(self, mode: str, apikey: str):
        return self._api_run(apikey, self._set_mode_view, mode)

    def api_mode_activate(self, mode: str, apikey: str):
        return self._api_run(apikey, self._change_schedule, self._activate_mode, mode)

    def api_route_select(self, pid: str, apikey: str):
        return self._api_run(apikey, self._select_route, pid)

    def api_stack_toggle(self, pid: str, apikey: str):
        return self._api_run(apikey, self._toggle_stack, pid)

    def api_stack_default(self, pid: str, apikey: str):
        return self._api_run(apikey, self._select_route, pid)

    def api_stack_model(self, model: str, apikey: str):
        return self._api_run(apikey, self._select_stack_model, model)

    def api_toggle_failover(self, apikey: str):
        return self._api_run(apikey, self._change_schedule, self._toggle_route_failover)

    def api_save_current(self, apikey: str, name: str = ""):
        return self._api_run(apikey, self._do_save, self._identity_text(name))

    def api_toggle_queue(self, pid: str, apikey: str):
        return self._api_run(apikey, self._toggle_queue, pid)

    def api_favorite(self, pid: str, apikey: str):
        return self._api_run(apikey, self._toggle_favorite, pid)

    def api_benchmark(self, apikey: str):
        return self._api_run(apikey, self._start_route_benchmark)

    def api_backup(self, payload: dict, apikey: str):
        """密码与备份只从 POST 请求体读取，避免经由 MoviePilot 配置或查询参数传递。"""
        if apikey != settings.API_TOKEN:
            return Response(success=False, message="认证失败")
        try:
            password = payload.get("password", "")
            if not isinstance(password, str) or len(password) > 1024:
                raise ValueError("备份密码格式错误")
            if payload.get("action") == "export":
                document = self._export_profiles(password, ids=payload.get("ids"))
                return Response(success=True, message="已导出脱敏模板", data={"json": document})
            if payload.get("action") == "import":
                message = self._import_profiles(payload.get("json", ""), password, confirm=payload.get("confirm") is True)
                return Response(success=True, message=message)
            raise ValueError("请选择 export 或 import")
        except ValueError as err:
            return Response(success=False, message=self._sanitize(err)[:150])
        except Exception:
            return Response(success=False, message="备份处理失败，请检查数据格式或存储状态")

    def api_apply(self, pid: str, apikey: str):
        return self._api_run(apikey, self._do_apply, pid, "手动切换")

    def _probe_current_text(self) -> str:
        ok, message, duration = self._probe_current()
        return f"当前配置探活{'成功' if ok else '失败'}：{message}（{duration}ms）"

    def api_probe(self, apikey: str, pid: str = ""):
        return self._api_run(apikey, lambda: self._probe_profile(pid)[1] if pid else self._probe_current_text())

    def api_probe_all(self, apikey: str):
        return self._api_run(apikey, self._start_probe_all)

    def api_delete(self, pid: str, apikey: str):
        return self._api_run(apikey, self._do_delete, pid)

    def api_move(self, pid: str, dir: str, apikey: str):
        return self._api_run(apikey, self._do_move, pid, dir)

    def api_set_page(self, apikey: str, p: str = "1"):
        return self._api_run(apikey, self._set_page, p)

    def api_failover_now(self, apikey: str):
        def run():
            if not self._enabled or self._is_cancelled():
                return "插件未启用"
            if self._mode_active() == "stack":
                return "聚合模式由选定模型固定供应商，不进行故障转移"
            if not self._auto_failover or not self._failover_allowed():
                return self._probe_current_text()
            with self._lock:
                self._runtime["failover_block_until"] = ""
            return self.health_check_job()

        return self._api_run(apikey, run)

    def api_clear_log(self, apikey: str):
        def run():
            with self._lock:
                self._runtime["log"] = []
                self._save_runtime()
            return "日志已清空"

        return self._api_run(apikey, run)

    def api_apply_global(self, apikey: str):
        return self._api_run(apikey, self._apply_global_options)

    def api_noop(self, apikey: str):
        def refresh():
            progress = (self._runtime or {}).get("probe_all") or {}
            discovery = self._load_discovery()
            if progress.get("status") == "running":
                done, total = self._to_int(progress.get("done"), 0), self._to_int(progress.get("total"), 0)
                return f"探活进行中 {done}/{total}：{progress.get('current') or ''}"
            if discovery.get("status") == "running":
                return f"模型探测进行中，已完成 {len(discovery.get('providers') or {})} 个协议"
            return "已刷新"

        return self._api_run(apikey, refresh)

    def api_discover(self, apikey: str, base_url: str = "", api_key: str = "", pid: str = ""):
        return self._api_run(apikey, self._start_discovery, base_url, api_key, pid)

    def api_import_discovered(self, apikey: str, provider: str = ""):
        return self._api_run(apikey, self._import_discovered, provider)

    def api_add_model(self, provider: str, model: str, apikey: str):
        return self._api_run(apikey, self._add_model_profile, provider, model)

    def api_clear_discovery(self, apikey: str):
        def clear():
            self._save_discovery({})
            return "探测结果已清除"

        return self._api_run(apikey, clear)

    def api_normalize_names(self, apikey: str, scope: str = "discover"):
        return self._api_run(apikey, self._normalize_names, scope)

    def api_prune_offlist(self, apikey: str):
        return self._api_run(apikey, self._prune_offlist)
