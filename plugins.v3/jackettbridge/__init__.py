# -*- coding: utf-8 -*-
import copy
import hashlib
import re
import sys
import threading
import time
import traceback
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeoutError
from datetime import datetime
from email.utils import parsedate_to_datetime
from functools import partial
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus, urlencode, urlparse

import requests
from apscheduler.triggers.cron import CronTrigger
from fastapi.concurrency import run_in_threadpool

from app.application.configuration import get_configured_system_config
from app.db.oper.site import SiteOper
from app.plugins import _PluginBase
from app.schemas.types import EventType, MediaSource, MediaType, SystemConfigKey
from app.sdk.config import settings
from app.sdk.logging import logger
from app.sdk.media import TorrentInfo
from app.sdk.network import RequestUtils, SitesHelper

# Torznab 命名空间
TORZNAB_NS = "http://torznab.com/schemas/2015/feed"
# 默认同步周期：每天零点
DEFAULT_CRON = "0 0 * * *"
# 默认检索超时（秒）
DEFAULT_SEARCH_TIMEOUT = 30
# 插件资源源整次检索默认总时限（秒），避免单个慢索引器拖住整次搜索
DEFAULT_SEARCH_BUDGET = 15
# 默认单个索引器返回条数
DEFAULT_RESULT_NUM = 100
# 插件资源源并发检索的索引器数量上限
DEFAULT_PARALLEL_INDEXERS = 4

# 权威搜索帧的方法名白名单。
#
# 宿主 V3 把搜索 provider 拆成 app/chain/search/provider.py 里的 owner，再由
# app/chain/search/facade.py 以「类属性赋值」的方式挂到 SearchChain 上
# （_SearchChain__search_all_sites = SearchProviderOwner._search_all_sites 等）。
# 别名赋值不产生新函数对象，函数身份仍是 provider.py 里定义的那一个，因此
# co_name 保持原样、不受 Facade 的名字改写影响，可以稳定用于帧匹配：
#   · 同步链：_search_all_sites(keyword, mediainfo, sites, page, area, mtype)
#   · 异步链：_iter_torrent_events(keyword, mediainfo, sites, page, area, mtype)
# 两个方法都把调用方选中的站点 ID 收在形参 sites 上，但向下调用插件资源源时
# （search_plugin_torrents / async_search_plugin_torrents）刻意不传该值，所以只能
# 从调用栈的帧局部变量里取回。
SITES_FRAME_NAMES = frozenset({
    "_search_all_sites",
    "_iter_torrent_events",
    "_async_search_all_sites",
    "_async_search_all_sites_stream",
    "_iter_subtitle_events",
    "_async_search_subtitles_all_sites",
    "_async_search_subtitles_all_sites_stream",
})
# 帧回溯深度上限：正常链路只需 6 层，留出余量同时避免异常栈上长时间遍历
FRAME_WALK_LIMIT = 32

# 站点选择来源标记，写入 /status 供排查
SITES_SOURCE_EXPLICIT = "explicit"
SITES_SOURCE_FRAME = "frame"
SITES_SOURCE_SYSTEM = "system"
SITES_SOURCE_UNLIMITED = "unlimited"


class JackettBridge(_PluginBase):
    """
    Jackett 索引器桥接插件。

    参考 nas-tools 的 Jackett 实现：登录 Jackett 拉取已配置的索引器，注册为 MoviePilot
    虚拟站点，并通过 Torznab API 完成资源检索。
    """

    # 插件名称
    plugin_name = "jackettBridge"
    # 插件描述
    plugin_desc = "将 Jackett 中已配置的索引器接入 MoviePilot 搜索与订阅。"
    # 插件图标
    plugin_icon = "Jackett_A.png"
    # 插件版本
    plugin_version = "1.4.2"
    # 插件标签
    plugin_label = "站点"
    # 插件作者
    plugin_author = "tafei"
    # 作者主页
    author_url = "https://github.com/cudamin"
    # 插件配置项ID前缀
    plugin_config_prefix = "jackettbridge_"
    # 加载顺序
    plugin_order = 16
    # 可使用的用户级别
    auth_level = 1

    def __init__(self) -> None:
        """
        初始化插件运行期资源。
        """
        super().__init__()
        self._state_lock = threading.RLock()
        self._sync_lock = threading.Lock()
        self._sync_stop_event = threading.Event()
        self._sync_thread: Optional[threading.Thread] = None

    # 虚拟站点域名前缀与后缀
    domain_prefix = "jackett-"
    domain_suffix = "extend"

    # 运行时状态默认值
    _enabled = False
    _onlyonce = False
    _host = ""
    _api_key = ""
    _password = ""
    _cron = DEFAULT_CRON
    _search_timeout = DEFAULT_SEARCH_TIMEOUT
    _search_budget = DEFAULT_SEARCH_BUDGET
    _result_num = DEFAULT_RESULT_NUM
    _indexers_authoritative = False
    # 以下列表在 init_plugin 中整体重新赋值，不做原地修改
    _selected_indexers: List[str] = []
    _indexer_catalog: List[Dict[str, str]] = []
    _indexers: List[Dict[str, Any]] = []
    # 站点选择诊断：最近一次插件资源源检索实际采用的选中站点与来源
    _last_selected_sites: Optional[List[int]] = None
    _last_sites_source = SITES_SOURCE_UNLIMITED
    _last_frame_sites: Optional[List[int]] = None

    def init_plugin(self, config: dict = None) -> None:
        """
        根据插件配置初始化运行状态，并在需要时后台同步索引器。
        """
        self.stop_service()
        with self._state_lock:
            self.__configure(config)

    def __configure(self, config: Optional[dict]) -> None:
        """
        在状态锁内应用配置，新代同步独占自己的取消信号和执行锁。
        """
        self._sync_lock = threading.Lock()
        self._sync_stop_event = threading.Event()
        self._sync_thread = None
        self.sites_helper = SitesHelper()
        self.site_oper = SiteOper()
        self._enabled = False
        self._onlyonce = False
        self._host = ""
        self._api_key = ""
        self._password = ""
        self._cron = DEFAULT_CRON
        self._search_timeout = DEFAULT_SEARCH_TIMEOUT
        self._search_budget = DEFAULT_SEARCH_BUDGET
        self._result_num = DEFAULT_RESULT_NUM
        self._selected_indexers: List[str] = []
        self._indexer_catalog: List[Dict[str, str]] = []
        self._indexers: List[Dict[str, Any]] = []
        self._indexers_authoritative = False
        self._last_selected_sites = None
        self._last_sites_source = SITES_SOURCE_UNLIMITED
        self._last_frame_sites = None

        # 恢复上次同步的索引器快照，避免重启后检索失效
        saved = self.get_data("indexers") or []
        if isinstance(saved, list):
            self._indexers = [
                item for item in saved
                if isinstance(item, dict) and self.__is_managed_domain(str(item.get("domain") or ""))
            ]

        if not config:
            return

        saved_config = self.get_config() or {}
        self._enabled = bool(config.get("enabled"))
        self._onlyonce = bool(config.get("onlyonce"))
        self._host = self.__normalize_host(config.get("host"))
        self._api_key = str(config.get("api_key") or "").strip()
        self._password = str(config.get("password") or "")
        self._cron = str(config.get("cron") or "").strip() or DEFAULT_CRON
        self._search_timeout = self.__to_int(config.get("search_timeout"), DEFAULT_SEARCH_TIMEOUT, 5, 600)
        self._search_budget = self.__to_int(config.get("search_budget"), DEFAULT_SEARCH_BUDGET, 5, 120)
        self._result_num = self.__to_int(config.get("result_num"), DEFAULT_RESULT_NUM, 10, 500)
        # 表单保存时可能不带多选快照，回退到已保存配置
        self._selected_indexers = self.__normalize_str_list(
            config.get("selected_indexers") if "selected_indexers" in config
            else saved_config.get("selected_indexers")
        )
        # 同步结果独立于用户表单。新目录即使为空也优先于旧版配置里的快照。
        catalog = self.get_data("indexer_catalog")
        if not isinstance(catalog, list):
            catalog = config.get("indexer_catalog") or saved_config.get("indexer_catalog")
        self._indexer_catalog = self.__normalize_catalog(catalog)
        self._indexers = self.__apply_selection(self._indexers)

        if self._onlyonce:
            # 关闭状态下也允许只刷新索引器目录，但不注册虚拟站点
            self._onlyonce = False
            # 宿主先保存再初始化，只复位一次性开关，不把运行时默认值写回表单。
            if not saved_config or saved_config.get("onlyonce"):
                self.update_config({**(saved_config or config), "onlyonce": False})
            if not self._enabled:
                self.__cleanup_managed_sites()
            logger.info(
                f"【{self.plugin_name}】立即同步索引器"
                f"{'（仅刷新目录）' if not self._enabled else ''}"
            )
            self.__start_sync_thread(register_sites=self._enabled)
            return

        if not self._enabled:
            # 插件关闭：清理站点管理中的虚拟站点，保留索引器快照以便重新开启后自动恢复
            self.__cleanup_managed_sites()
            return

        if self._enabled and self._host and self._api_key and not self._indexers:
            logger.info(f"【{self.plugin_name}】后台异步同步索引器，避免阻塞插件加载")
            self.__start_sync_thread()
        elif self._enabled and self._indexers:
            # 使用本地快照先把虚拟站点注册回来；插件版本变化、配置签名变化或快照
            # 缺媒体分类声明时改走完整同步，确保站点注册结构和地址/API Key 都是最新的
            last_version = self.get_data("synced_plugin_version")
            last_signature = self.get_data("sync_signature")
            if last_version != self.plugin_version \
                    or last_signature != self.__sync_signature() \
                    or any(not item.get("category") for item in self._indexers):
                logger.info(
                    f"【{self.plugin_name}】插件版本 {last_version or '未知'} → "
                    f"{self.plugin_version} 或同步配置已变化，执行完整同步"
                )
                self.__start_sync_thread()
            else:
                self.__start_sync_thread(restore_only=True)

    def get_state(self) -> bool:
        """
        获取插件启用状态。
        """
        return bool(self._enabled and self._host and self._api_key)

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """
        返回插件远程命令列表。
        """
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        """
        注册索引器定时同步服务。
        """
        if not self.get_state() or not self._cron:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._cron)
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】同步周期 {self._cron} 格式错误，回退为 {DEFAULT_CRON}：{str(e)}")
            trigger = CronTrigger.from_crontab(DEFAULT_CRON)
        return [{
            "id": f"{self.__instance_id()}SyncIndexers",
            "name": "Jackett 索引器同步",
            "trigger": trigger,
            # 调度器取出回调后仍可能发生重配，绑定注册时的取消信号。
            "func": partial(self.sync_indexers, _stop_event=self._sync_stop_event),
            "kwargs": {}
        }]

    def get_module(self) -> Dict[str, Any]:
        """
        声明劫持的系统模块方法，接入站点检索链路。
        """
        return {
            "search_torrents": self.search_torrents,
            "async_search_torrents": self.async_search_torrents,
            "refresh_torrents": self.refresh_torrents,
            "async_refresh_torrents": self.async_refresh_torrents,
        }

    def get_api(self) -> List[Dict[str, Any]]:
        """
        返回插件 API 列表。
        """
        return [
            {
                "path": "/status",
                "endpoint": self.api_status,
                "methods": ["GET"],
                "summary": "获取 Jackett 桥接状态"
            },
            {
                "path": "/test",
                "endpoint": self.api_test,
                "methods": ["GET"],
                "summary": "测试 Jackett 连通性"
            },
            {
                "path": "/sync",
                "endpoint": self.api_sync,
                "methods": ["GET"],
                "summary": "立即同步 Jackett 索引器"
            }
        ]

    def __stop_sync_thread(self) -> None:
        """
        通知并等待当前同步线程退出，避免插件重载后旧线程继续写入站点。
        """
        with self._state_lock:
            event = getattr(self, "_sync_stop_event", None)
            if event is not None:
                event.set()
            thread = getattr(self, "_sync_thread", None)
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=5)

    def stop_service(self) -> None:
        """普通重载和停机只停止同步。卸载时额外清理当前实例的站点。"""
        self.__stop_sync_thread()
        if self.__is_uninstalling():
            self.__cleanup_managed_sites()

    def __is_uninstalling(self) -> bool:
        """
        V3 在移除安装记录前同步调用停止钩子，钩子没有卸载原因参数。
        仅接受宿主两个卸载入口的实际代码对象和匹配的实例 ID。
        不识别的调用路径按普通停机处理，避免误删站点。
        """
        entrypoints = (
            ("app.api.endpoints.plugin", "uninstall_plugin"),
            ("app.application.plugin.management", "uninstall_plugin_runtime"),
        )
        codes = {
            getattr(getattr(sys.modules.get(module), name, None), "__code__", None)
            for module, name in entrypoints
        }
        frame = None
        try:
            frame = sys._getframe(1)
            for _ in range(FRAME_WALK_LIMIT):
                if frame is None:
                    break
                if any(frame.f_code is code for code in codes):
                    plugin_id = frame.f_locals.get("plugin_id")
                    return isinstance(plugin_id, str) and plugin_id.casefold() == self.__instance_id().casefold()
                frame = frame.f_back
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】无法确认卸载操作，保留站点：{str(e)}")
        finally:
            del frame
        return False

    # ------------------------------------------------------------------ 配置

    @staticmethod
    def __normalize_host(value: Any) -> str:
        """
        规范化 Jackett 地址，补全协议并去除末尾斜杠。
        """
        host = str(value or "").strip()
        if not host:
            return ""
        if not host.startswith("http"):
            host = f"http://{host}"
        return host.rstrip("/")

    @staticmethod
    def __to_int(value: Any, default: int, minimum: int, maximum: int) -> int:
        """
        将配置值转换为限定范围内的整数。
        """
        try:
            number = int(str(value).strip())
        except (TypeError, ValueError):
            return default
        return max(minimum, min(maximum, number))

    @staticmethod
    def __normalize_str_list(value: Any) -> List[str]:
        """
        将多选配置规范化为字符串列表。
        """
        if not value:
            return []
        if isinstance(value, str):
            items = re.split(r"[,\n]", value)
        elif isinstance(value, (list, tuple, set)):
            items = list(value)
        else:
            return []
        result = []
        for item in items:
            if isinstance(item, dict):
                item = item.get("value")
            text = str(item or "").strip()
            if text and text not in result:
                result.append(text)
        return result

    @staticmethod
    def __normalize_catalog(value: Any) -> List[Dict[str, str]]:
        """
        规范化索引器目录快照，用于多选组件展示。
        """
        if not isinstance(value, list):
            return []
        catalog = []
        for item in value:
            if not isinstance(item, dict):
                continue
            indexer_id = str(item.get("value") or item.get("id") or "").strip()
            title = str(item.get("title") or item.get("name") or indexer_id).strip()
            if indexer_id:
                catalog.append({"title": title, "value": indexer_id})
        return catalog

    def __sync_signature(self) -> Dict[str, Any]:
        """
        生成影响虚拟站点注册结果的配置签名，供重启时判断能否只恢复快照。
        """
        return {
            "plugin_version": self.plugin_version,
            "host": self._host,
            "api_key_hash": hashlib.sha256(self._api_key.encode("utf-8")).hexdigest(),
            "selected_indexers": sorted(self._selected_indexers),
            "result_num": self._result_num,
        }

    def __sync_stopped(self) -> bool:
        """
        判断当前插件实例是否已进入停止流程，避免旧同步线程在重载后继续写站点。
        """
        event = getattr(self, "_sync_stop_event", None)
        return bool(event and event.is_set())

    # -------------------------------------------------------------- 站点选择

    @staticmethod
    def __normalize_site_ids(value: Any) -> List[int]:
        """
        将任意形态的站点选择规范化为去重的整型 ID 列表。
        """
        if value is None or value == "":
            return []
        if isinstance(value, (str, bytes, int, float)):
            candidates: List[Any] = [value]
        elif isinstance(value, (list, tuple, set, frozenset)):
            candidates = list(value)
        else:
            return []
        result: List[int] = []
        for item in candidates:
            if isinstance(item, bool):
                continue
            try:
                number = int(str(item).strip()) if isinstance(item, str) else int(item)
            except (TypeError, ValueError):
                continue
            if number not in result:
                result.append(number)
        return result

    def __extract_selected_sites(self) -> Optional[List[int]]:
        """
        从权威搜索帧中取回宿主本次搜索选中的站点 ID。

        宿主调用插件资源源时不传 sites，但调用栈上仍保留权威帧：
          · 同步链 search_torrents ← _execute_plugin_provider_sequence
            ← execute_plugin_modules ← search_plugin_torrents ← _search_all_sites
          · 异步链 async_search_torrents ← _async_call ← async_execute_plugin_modules
            ← async_search_plugin_torrents ← _iter_torrent_events
        两链都在同一线程内直连，帧链完整（异步链的 _async_call 对协程函数直接
        await、不落线程池），因此可以从帧局部变量里读到 sites。

        :return: 选中站点 ID 列表；未命中权威帧或该帧未做选择时返回 None
        """
        frame = sys._getframe(1)
        depth = 0
        try:
            while frame is not None and depth < FRAME_WALK_LIMIT:
                scan = sys.modules.get("app.chain.search.scan")
                sources = getattr(scan, "SearchSources", None)
                fetch = getattr(sources, "fetch", None)
                if fetch is not None and frame.f_code is getattr(fetch, "__code__", None):
                    # 当前影视订阅/手动分页链保存的是最终有效站点，空映射就是不查任何站点。
                    owner = frame.f_locals.get("self")
                    selected = getattr(owner, "sites", None)
                    if not isinstance(selected, dict):
                        logger.warn(f"【{self.plugin_name}】搜索来源缺少有效站点范围，跳过桥接检索")
                        return []
                    return self.__normalize_site_ids(list(selected))
                if frame.f_code.co_name in SITES_FRAME_NAMES:
                    # 旧链原始空选择仍按宿主约定回退系统配置。
                    return self.__normalize_site_ids(frame.f_locals.get("sites")) or None
                frame = frame.f_back
                depth += 1
        except Exception as e:  # 帧回溯属于尽力而为，任何异常都退化为「未命中」
            logger.warn(f"【{self.plugin_name}】回溯权威搜索帧失败：{str(e)}")
        finally:
            del frame
        return None

    def __system_indexer_sites(self) -> List[int]:
        """
        读取系统「搜索站点」（IndexerSites）配置，与宿主 _selected_site_ids 同源。
        """
        try:
            configured = get_configured_system_config().get(SystemConfigKey.IndexerSites)
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】读取系统「搜索站点」配置失败：{str(e)}")
            return []
        return self.__normalize_site_ids(configured)

    def __resolve_effective_sites(self, sites: Optional[List[int]] = None) -> Optional[List[int]]:
        """
        解析本次插件资源源检索应采用的有效站点范围。

        回退顺序与宿主 _selected_site_ids 保持一致：
          显式传入 → 权威帧提取 → 系统「搜索站点」→ 空（不限站点）
        """
        explicit = self.__normalize_site_ids(sites)
        if sites is not None:
            self.__record_sites_choice(explicit, SITES_SOURCE_EXPLICIT)
            return explicit

        extracted = self.__extract_selected_sites()
        self._last_frame_sites = extracted
        if extracted is not None:
            self.__record_sites_choice(extracted, SITES_SOURCE_FRAME)
            return extracted

        configured = self.__system_indexer_sites()
        if configured:
            self.__record_sites_choice(configured, SITES_SOURCE_SYSTEM)
            return configured

        self.__record_sites_choice(None, SITES_SOURCE_UNLIMITED)
        return None

    def __record_sites_choice(self, sites: Optional[List[int]], source: str) -> None:
        """
        记录本次站点选择结果，供 /status 诊断。
        """
        self._last_selected_sites = list(sites) if sites is not None else None
        self._last_sites_source = source

    # ------------------------------------------------------------------ 同步

    def __start_sync_thread(self, restore_only: bool = False, register_sites: bool = True) -> None:
        """
        启动当前配置代次的后台同步；线程尚未获得调度时也保留其取消信号。
        """
        with self._state_lock:
            current = self._sync_thread
            if current is not None and current.is_alive():
                logger.info(f"【{self.plugin_name}】已有同步线程运行，跳过本次启动")
                return
            if self.__sync_stopped():
                return
            thread = threading.Thread(
                target=self.sync_indexers,
                kwargs={"restore_only": restore_only, "register_sites": register_sites,
                        "_stop_event": self._sync_stop_event},
                daemon=True,
                name="JackettBridgeSyncIndexers",
            )
            self._sync_thread = thread
            thread.start()

    def sync_indexers(self, restore_only: bool = False, register_sites: bool = True,
                      _stop_event: Optional[threading.Event] = None) -> None:
        """
        使用配置快照请求 Jackett，仅允许仍有效的同步代次提交结果。

        :param restore_only: 仅使用本地快照恢复站点
        :param register_sites: 是否注册站点；关闭时的立即同步仅刷新目录
        :param _stop_event: 创建后台任务或注册定时服务时捕获的取消信号
        """
        with self._state_lock:
            event = _stop_event if _stop_event is not None else self._sync_stop_event
            if event.is_set() or event is not self._sync_stop_event:
                return
            sync_lock = self._sync_lock
            if not sync_lock.acquire(blocking=False):
                logger.info(f"【{self.plugin_name}】已有同步任务在执行，跳过本次同步")
                return
            # 请求和目录转换只修改副本，避免旧请求把新配置的运行态污染。
            request = copy.copy(self)
            request._indexers = copy.deepcopy(self._indexers)
            request._indexer_catalog = copy.deepcopy(self._indexer_catalog)
            request._selected_indexers = list(self._selected_indexers)
        try:
            indexers = None
            if not restore_only:
                if not request._host or not request._api_key:
                    logger.warn(f"【{self.plugin_name}】未配置 Jackett 地址或 API Key，无法同步")
                    return
                indexers = request.get_indexers()
                if indexers is None:
                    logger.warn(f"【{self.plugin_name}】获取索引器失败，保留上次同步结果")
                    return
            # 与停止/重配共用状态锁，校验与持久化之间不能切换代次。
            with self._state_lock:
                if event.is_set() or event is not self._sync_stop_event:
                    logger.info(f"【{self.plugin_name}】同步已停止，放弃本次获取结果")
                    return
                if not restore_only:
                    self._indexers = indexers
                    self._indexer_catalog = request._indexer_catalog
                    self._indexers_authoritative = request._indexers_authoritative
                    self.save_data("last_sync", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
                    self.save_data("synced_plugin_version", self.plugin_version)
                    self.save_data("indexer_catalog", self._indexer_catalog)
                site_sync_complete = register_sites
                if register_sites:
                    registered, updated = self.__sync_helper_indexers()
                    _, _, site_sync_complete = self.__sync_site_records()
                else:
                    registered = updated = 0
                    logger.info(f"【{self.plugin_name}】仅刷新索引器目录，未注册虚拟站点")
                # 站点同步后保存，使快照包含本次生成的整型站点 ID。
                self.save_data("indexers", self._indexers)
                if register_sites:
                    # 注册同步失败时，不能把当前快照视为已注册配置。
                    self.save_data(
                        "sync_signature",
                        self.__sync_signature() if site_sync_complete else None,
                    )
                    if not site_sync_complete:
                        logger.warn(f"【{self.plugin_name}】站点清理未完成，下次启动将重新获取索引器目录")
                elif not restore_only:
                    # 目录刷新会覆盖索引器快照，但不会同步站点，旧签名已不再对应该快照。
                    # 重新启用时使其走完整同步，避免把未注册的目录恢复为站点。
                    self.save_data("sync_signature", None)
                logger.info(
                    f"【{self.plugin_name}】同步完成：索引器 {len(self._indexers)} 个，"
                    f"新注册 {registered} 个、更新 {updated} 个"
                )
        except Exception as e:
            logger.error(f"【{self.plugin_name}】同步索引器出错：{str(e)}\n{traceback.format_exc()}")
        finally:
            sync_lock.release()

    def __headers(self) -> Dict[str, str]:
        """
        构造 Jackett 请求头。
        """
        return {
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "User-Agent": settings.USER_AGENT,
            "X-Api-Key": self._api_key,
            "Accept": "application/json, text/javascript, */*; q=0.01",
        }

    def __login_cookies(self) -> Optional[dict]:
        """
        使用管理密码登录 Jackett 面板换取 Cookie，未配置密码时返回 None。
        """
        if not self._password:
            return None
        try:
            session = requests.session()
            res = RequestUtils(headers=self.__headers(), session=session).post_res(
                url=f"{self._host}/UI/Dashboard",
                data={"password": self._password},
            )
            if res and session.cookies:
                return session.cookies.get_dict()
            logger.warn(f"【{self.plugin_name}】Jackett 面板登录失败，未获取到 Cookie")
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】Jackett 面板登录异常：{str(e)}")
        return None

    def __fetch_indexers_torznab(self) -> Optional[List[Dict[str, Any]]]:
        """
        通过 Torznab `t=indexers` 接口获取已配置索引器列表。

        该接口仅需 apikey，即使 Jackett 设置了管理密码也可访问，返回 XML。

        :return: 索引器原始信息列表，失败时返回 None
        """
        try:
            res = RequestUtils(
                headers={"User-Agent": settings.USER_AGENT},
                timeout=15,
            ).get_res(
                f"{self._host}/api/v2.0/indexers/all/results/torznab/api",
                params={"apikey": self._api_key, "t": "indexers", "configured": "true"},
            )
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】请求 Torznab 索引器列表异常：{str(e)}")
            return None
        if not res:
            logger.warn(f"【{self.plugin_name}】Torznab 索引器列表请求无响应，请检查地址与网络")
            return None
        if res.status_code >= 400:
            logger.warn(
                f"【{self.plugin_name}】Torznab 索引器列表请求失败：HTTP {res.status_code}，"
                f"请检查 API Key 是否正确"
            )
            return None
        content = (res.text or "").strip()
        if not content.startswith("<"):
            logger.warn(f"【{self.plugin_name}】Torznab 索引器列表返回非 XML 内容，尝试管理接口")
            return None
        try:
            root = ET.fromstring(content)
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】Torznab 索引器列表解析失败：{str(e)}")
            return None
        if root.tag == "error":
            logger.error(
                f"【{self.plugin_name}】Jackett 返回错误："
                f"{root.attrib.get('description') or root.attrib.get('code')}"
            )
            return None
        if root.tag != "indexers":
            logger.warn(f"【{self.plugin_name}】Torznab 返回内容不是索引器目录")
            return None
        # 只有完整目录可用于删除旧站点，不能把损坏的条目静默当作缺席。
        if (root.text or "").strip():
            logger.warn(f"【{self.plugin_name}】Torznab 索引器目录包含异常文本")
            return None
        items: List[Dict[str, Any]] = []
        for node in root:
            indexer_id = (node.get("id") or "").strip()
            if node.tag != "indexer" or not indexer_id or (node.tail or "").strip():
                logger.warn(f"【{self.plugin_name}】Torznab 索引器目录包含无效条目")
                return None
            configured = str(node.attrib.get("configured") or "").strip().lower()
            items.append({
                "id": indexer_id,
                "name": (node.findtext("title") or "").strip() or indexer_id,
                "type": (node.findtext("type") or "").strip(),
                "configured": False if configured == "false" else True,
            })
        return items

    def __fetch_indexers_admin_api(self) -> Optional[List[Dict[str, Any]]]:
        """
        通过 Jackett 管理 API 获取索引器列表，设置了管理密码时需要 Cookie。

        :return: 索引器原始信息列表，失败时返回 None
        """
        cookies = self.__login_cookies()
        try:
            res = RequestUtils(
                headers=self.__headers(),
                cookies=cookies,
                timeout=15,
            ).get_res(
                f"{self._host}/api/v2.0/indexers?configured=true",
                params={"apikey": self._api_key},
            )
        except Exception as e:
            logger.error(f"【{self.plugin_name}】请求索引器列表异常：{str(e)}")
            return None

        if not res:
            logger.warn(f"【{self.plugin_name}】索引器列表请求无响应，请检查地址与网络")
            return None
        if res.status_code >= 400:
            logger.error(
                f"【{self.plugin_name}】索引器列表请求失败：HTTP {res.status_code}，"
                f"若设置了管理密码请在插件中填写"
            )
            return None
        content = (res.text or "").strip()
        if not content.startswith("[") and not content.startswith("{"):
            logger.error(
                f"【{self.plugin_name}】索引器列表返回非 JSON 内容"
                f"（HTTP {res.status_code}），请检查地址、API Key 与管理密码"
            )
            return None
        try:
            data = res.json()
        except Exception as e:
            logger.error(f"【{self.plugin_name}】索引器列表返回数据解析失败：{str(e)}")
            return None
        if not isinstance(data, list):
            logger.error(f"【{self.plugin_name}】索引器列表返回数据格式异常")
            return None
        if any(not isinstance(item, dict) or not isinstance(item.get("id"), str)
               or not item["id"].strip() for item in data):
            logger.warn(f"【{self.plugin_name}】管理接口索引器目录包含无效条目")
            return None
        return data

    def get_indexers(self) -> Optional[List[Dict[str, Any]]]:
        """
        获取 Jackett 中已配置的索引器并转换为虚拟站点结构。

        :return: 索引器列表，请求失败时返回 None
        """
        indexers = self.__fetch_indexers()
        if indexers is None:
            return None
        self._indexers_authoritative = True
        self._indexer_catalog = [
            {"title": item.get("origin_name") or item.get("name"), "value": item.get("indexer_id")}
            for item in indexers
        ]
        return self.__apply_selection(indexers)

    def __fetch_indexers(self) -> Optional[List[Dict[str, Any]]]:
        """
        请求 Jackett 并构造索引器列表，不修改任何插件运行状态。

        :return: 全部已配置索引器列表，请求失败时返回 None
        """
        # 优先使用 Torznab t=indexers 接口：只需 apikey，兼容设置了管理密码的 Jackett
        data = self.__fetch_indexers_torznab()
        if data is None:
            # 回退管理 API（需要管理密码换取 Cookie，可获取更完整信息）
            data = self.__fetch_indexers_admin_api()
        if data is None:
            return None
        indexers = []
        skipped = 0
        for item in data:
            indexer_id = item["id"].strip()
            indexer_name = str(item.get("name") or "").strip() or indexer_id
            if item.get("configured") is False:
                skipped += 1
                continue
            indexers.append(self.__build_indexer(indexer_id, indexer_name, item.get("type")))
        logger.info(
            f"【{self.plugin_name}】Jackett 返回 {len(indexers)} 个已配置索引器，跳过未配置 {skipped} 个"
        )
        return indexers

    def __build_indexer(self, indexer_id: str, indexer_name: str,
                        indexer_type: Optional[str] = None) -> Dict[str, Any]:
        """
        构造 MoviePilot 虚拟索引器结构。

        :param indexer_id: Jackett 索引器 ID
        :param indexer_name: Jackett 索引器名称
        :param indexer_type: Jackett 索引器类型（public/private/semi-private）
        """
        privacy = str(indexer_type or "").strip().lower() or "unknown"
        domain = self.__build_domain(indexer_id)
        # parser/plugin 标记用于识别本插件托管的虚拟站点。MoviePilot V3 的按站点搜索只走宿主
        # 蜘蛛、不再回调插件，而蜘蛛只要 search 字段为真值就会去抓虚拟域名（jackett-*.extend）；
        # 因此这里保持 search 为空字典，让宿主模块直接跳过虚拟站点，资源统一由「插件资源源」
        # 通道（search_torrents 收到空 site）返回；浏览由 refresh_torrents 按站点处理。
        return {
            "id": f"{self.plugin_name}-{indexer_id}",
            "name": f"{self.plugin_name}-{indexer_name}",
            "origin_name": indexer_name,
            "indexer_id": indexer_id,
            "url": f"{self._host}/api/v2.0/indexers/{indexer_id}/results/torznab/",
            "rss": self.__build_rss_url(indexer_id),
            "domain": domain,
            "public": privacy == "public",
            "privacy": privacy,
            "proxy": False,
            "result_num": self._result_num,
            "timeout": 5,
            "parser": self.plugin_name,
            "plugin": self.plugin_name,
            # 声明支持的媒体分类：音乐搜索的站点列表（/site/media/music）要求
            # category.music 非空才收录本插件站点；电影/剧集声明后同样显式匹配
            "category": {"movie": [2000], "tv": [5000], "music": [3000]},
            "search": {},
            "browse": {"path": ""},
            "torrents": {"list": {"selector": ""}, "fields": {}},
        }

    def __build_rss_url(self, indexer_id: str) -> str:
        """
        生成索引器的 Torznab 最新种子 RSS 地址，供订阅刷新（rss 模式）直接解析。

        :param indexer_id: Jackett 索引器 ID
        """
        params = [
            ("apikey", self._api_key),
            ("t", "search"),
            ("q", ""),
            ("cat", ",".join(str(item) for item in self.get_cat(None))),
            ("limit", self._result_num),
        ]
        return f"{self._host}/api/v2.0/indexers/{indexer_id}/results/torznab/api?" \
               f"{urlencode(params, quote_via=quote_plus)}"

    def __instance_id(self) -> str:
        """
        返回稳定实例身份，显示名称变化不改变站点所有权。
        """
        return str(getattr(self, "plugin_instance_id", None) or self.__class__.__name__)

    def __domain_suffix(self) -> str:
        """
        主实例保留历史域名；分身把实例摘要放在独立域名标签中。
        """
        if not self.is_clone:
            return self.domain_suffix
        identity = hashlib.sha256(self.__instance_id().encode("utf-8")).hexdigest()[:16]
        return f"{identity}.instance.{self.domain_suffix}"

    def __build_domain(self, indexer_id: str) -> str:
        """
        生成当前实例的虚拟站点域名，保留主实例已有站点身份。
        """
        slug = re.sub(r"[^a-z0-9-]+", "-", str(indexer_id).lower()).strip("-") or "unknown"
        return f"{self.domain_prefix}{slug}.{self.__domain_suffix()}"

    @staticmethod
    def __site_domain(domain: str) -> str:
        raw = urlparse(domain).hostname if "://" in domain else domain
        return (raw or "").strip("/").lower()

    def __is_managed_domain(self, domain: str) -> bool:
        """
        只匹配当前实例的域名标签，主实例不接管分身的子域名。
        """
        if not domain:
            return False
        raw = self.__site_domain(domain)
        suffix = f".{self.__domain_suffix()}"
        if not raw.startswith(self.domain_prefix) or not raw.endswith(suffix):
            return False
        slug = raw[len(self.domain_prefix):-len(suffix)]
        return bool(slug and "." not in slug)

    def __is_managed_site(self, site: dict) -> bool:
        """
        按当前实例的域名判断归属，不能凭可编辑的显示名称接管其他站点。
        """
        return bool(site and self.__is_managed_domain(str(site.get("domain") or "")))

    def __apply_selection(self, indexers: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        按多选配置过滤索引器，未选择时桥接全部索引器。
        """
        if not self._selected_indexers:
            return indexers
        filtered = [item for item in indexers if item.get("indexer_id") in self._selected_indexers]
        if len(filtered) != len(indexers):
            logger.info(
                f"【{self.plugin_name}】按多选过滤索引器：{len(indexers)} → {len(filtered)}"
            )
        return filtered

    def __sync_helper_indexers(self) -> Tuple[int, int]:
        """
        将虚拟索引器注册或更新到站点索引助手。

        宿主 SitesHelper 未提供移除接口，索引器被移除或多选收窄后，已注册条目会
        残留至进程重启；因 search 为空字典，宿主蜘蛛会跳过这些条目，不影响检索。

        :return: (新注册数量, 更新数量)
        """
        if not self.__helper_authenticated():
            logger.info(
                f"【{self.plugin_name}】站点索引助手尚未完成用户认证，"
                f"跳过虚拟索引器注册；认证后插件重载会自动恢复"
            )
            return 0, 0
        if self.__sync_stopped():
            return 0, 0
        registered = 0
        updated = 0
        for indexer in self._indexers:
            if self.__sync_stopped():
                break
            domain = indexer.get("domain")
            if not domain:
                continue
            exists = self.sites_helper.get_indexer(domain)
            if not exists:
                self.sites_helper.add_indexer(domain, copy.deepcopy(indexer))
                registered += 1
            elif not self.__indexer_matches(exists, indexer):
                self.sites_helper.add_indexer(domain, copy.deepcopy(indexer))
                updated += 1
        return registered, updated

    def __helper_authenticated(self) -> bool:
        """
        判断站点索引助手是否已通过 MoviePilot 用户认证。
        """
        try:
            return int(getattr(self.sites_helper, "auth_level", 0) or 0) >= 1
        except Exception:
            return False

    @staticmethod
    def __indexer_matches(exists: Any, indexer: Dict[str, Any]) -> bool:
        """
        判断已注册的索引器是否与目标结构一致。

        宿主会把注册条目与数据库站点记录合并，id/name/url 往往被改写；这里只比较
        插件真正拥有的稳定字段，避免每次同步都误判为“更新”。
        """
        if not isinstance(exists, dict):
            return False
        exists_domain = exists.get("domain")
        if isinstance(exists_domain, str) and "://" in exists_domain:
            exists_domain = urlparse(exists_domain).hostname or exists_domain
        if exists_domain is not None \
                and str(exists_domain).strip("/").lower() != str(indexer.get("domain") or "").strip("/").lower():
            return False
        for key in ("rss", "privacy", "parser", "plugin", "result_num", "timeout"):
            if key in exists and exists.get(key) != indexer.get(key):
                return False
        for key in ("public", "proxy", "search"):
            if key in exists and bool(exists.get(key)) != bool(indexer.get(key)):
                return False
        exists_category = exists.get("category")
        indexer_category = indexer.get("category")
        if "category" in exists:
            if isinstance(exists_category, dict) and isinstance(indexer_category, dict):
                if set(exists_category) != set(indexer_category):
                    return False
            elif bool(exists_category) != bool(indexer_category):
                return False
        return True

    def __get_managed_site_records(self) -> List[Any]:
        """
        读取数据库中由本插件托管的站点记录。
        """
        try:
            sites = self.site_oper.list_order_by_pri() or []
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】读取站点列表失败，跳过旧站点清理：{str(e)}")
            return []
        return [site for site in sites if self.__is_managed_domain(getattr(site, "domain", ""))]

    @staticmethod
    def __site_event_payload(site: Any) -> Dict[str, Any]:
        """
        构造符合宿主 SiteEventData 的站点事件载荷。
        """
        if isinstance(site, dict):
            return {
                "site_id": site.get("id"),
                "domain": site.get("domain"),
                "name": site.get("name"),
                "site_url": site.get("url"),
            }
        return {
            "site_id": getattr(site, "id", None),
            "domain": getattr(site, "domain", None),
            "name": getattr(site, "name", None),
            "site_url": getattr(site, "url", None),
        }

    def __remove_site_ids_from_system_config(self, site_ids: List[int]) -> None:
        """
        从系统搜索站点和订阅站点配置中移除已删除的虚拟站点 ID。

        宿主 SiteDeleted 处理器只清理搜索站点，RssSites 需要插件自行收尾。
        """
        if not site_ids:
            return
        try:
            config = get_configured_system_config()
            removed_ids = {int(item) for item in site_ids}
            for key in (SystemConfigKey.IndexerSites, SystemConfigKey.RssSites):
                values = config.get(key) or []
                if not isinstance(values, list):
                    continue
                kept = []
                for item in values:
                    try:
                        item_id = int(item)
                    except (TypeError, ValueError):
                        kept.append(item)
                        continue
                    if item_id not in removed_ids:
                        kept.append(item)
                if kept != values:
                    config.set(key, kept)
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】清理系统站点配置失败：{str(e)}")

    def __cleanup_managed_sites(self) -> int:
        """
        清理站点管理中由本插件托管的全部虚拟站点。

        插件关闭时调用：仅删除站点表记录，保留已同步的索引器快照（get_data("indexers")），
        以便重新开启后通过 restore_only 同步自动恢复。

        :return: 被删除的站点数量
        """
        removed_site_ids, _ = self.__delete_managed_site_records(self.__get_managed_site_records())
        removed = len(removed_site_ids)
        if removed:
            logger.info(
                f"【{self.plugin_name}】插件已关闭，清理站点管理中的虚拟站点 {removed} 个"
            )
        return removed

    def __delete_managed_site_records(self, sites: List[Any]) -> Tuple[List[int], List[int]]:
        """
        根据每条站点记录的实际删除结果清理引用并发送事件。

        单条删除失败只保留该站点及其引用，不阻断其他站点的收尾。

        :param sites: 待删除的本实例托管站点
        :return: (成功删除的站点 ID, 删除失败的站点 ID)
        """
        removed_payloads: List[Dict[str, Any]] = []
        removed_site_ids: List[int] = []
        failed_site_ids: List[int] = []
        for site in sites:
            site_id = getattr(site, "id", None)
            if not site_id:
                continue
            try:
                payload = self.__site_event_payload(site)
                self.site_oper.delete(site_id)
                removed_payloads.append(payload)
                removed_site_ids.append(site_id)
            except Exception as e:
                failed_site_ids.append(site_id)
                logger.warn(
                    f"【{self.plugin_name}】删除虚拟站点失败（id={site_id}）：{str(e)}"
                )
        if removed_payloads:
            self.__remove_site_ids_from_system_config(
                [payload.get("site_id") for payload in removed_payloads if payload.get("site_id")]
            )
            for payload in removed_payloads:
                try:
                    self.eventmanager.send_event(EventType.SiteDeleted, payload)
                except Exception as e:
                    logger.warn(f"【{self.plugin_name}】发送站点删除事件失败：{str(e)}")
        return removed_site_ids, failed_site_ids

    def __sync_site_records(self) -> Tuple[List[int], List[int], bool]:
        """
        同步站点表记录：新增、更新并清理已失效的虚拟站点。

        :return: (当前站点 ID, 已删除站点 ID, 清理是否完整)
        """
        if self.__sync_stopped():
            return [], [], False
        current_domains = {item.get("domain") for item in self._indexers if item.get("domain")}
        site_ids: List[int] = []
        removed_site_ids: List[int] = []
        created = updated = 0

        for indexer in self._indexers:
            if self.__sync_stopped():
                return site_ids, removed_site_ids, False
            domain = indexer.get("domain")
            if not domain:
                continue
            payload = {
                "name": indexer.get("name"),
                "domain": domain,
                "url": f"https://{domain}/",
                "pri": 0,
                "public": 1 if indexer.get("public") else 0,
                "proxy": 1 if indexer.get("proxy") else 0,
                "rss": indexer.get("rss") or "",
                "render": 0,
                "timeout": 5,
                "is_active": True,
                "note": {
                    "managed_by": self.plugin_name,
                    "managed_instance": self.__instance_id(),
                    "indexer_id": indexer.get("indexer_id"),
                    "privacy": indexer.get("privacy") or "unknown",
                },
            }
            site = self.site_oper.get_by_domain(domain)
            if not site:
                success, _ = self.site_oper.add(**payload)
                site = self.site_oper.get_by_domain(domain)
                if success:
                    created += 1
            else:
                # 默认值只用于新增；已有站点的启用、排序、代理和超时由用户管理。
                for key in ("pri", "proxy", "render", "timeout", "is_active"):
                    payload.pop(key)
                note = getattr(site, "note", None)
                payload["note"] = {**(note if isinstance(note, dict) else {}), **payload["note"]}
                changes = {k: v for k, v in payload.items() if getattr(site, k, None) != v}
                if changes:
                    self.site_oper.update(site.id, changes)
                    site = self.site_oper.get_by_domain(domain)
                    updated += 1
            if site and site.id:
                site_ids.append(site.id)
                # 快照记录整型站点 ID，供检索结果归属与按选中站点过滤使用
                indexer["site_id"] = site.id

        failed_site_ids: List[int] = []
        if self._indexers_authoritative:
            stale_sites = []
            for site in self.__get_managed_site_records():
                if self.__sync_stopped():
                    return site_ids, removed_site_ids, False
                site_id = getattr(site, "id", None)
                if site_id and getattr(site, "domain", "") not in current_domains:
                    stale_sites.append(site)
            removed_site_ids, failed_site_ids = self.__delete_managed_site_records(stale_sites)

        removed = len(removed_site_ids)
        if failed_site_ids:
            logger.warn(
                f"【{self.plugin_name}】本轮有 {len(failed_site_ids)} 个虚拟站点未能清理，将在下次完整同步重试"
            )
        sync_complete = not failed_site_ids

        if created or updated or removed:
            # 虚拟域名不可访问，不向宿主发送带 domain 的 SiteUpdated，避免它去抓图标/用户数据
            try:
                self.eventmanager.send_event(EventType.SiteUpdated, {"plugin_id": self.plugin_name})
            except Exception as e:
                sync_complete = False
                logger.warn(f"【{self.plugin_name}】发送站点更新事件失败：{str(e)}")
            logger.info(
                f"【{self.plugin_name}】同步站点记录：新增 {created} 个、更新 {updated} 个、清理 {removed} 个"
            )
        return site_ids, removed_site_ids, sync_complete

    # ------------------------------------------------------------------ 检索

    def __get_indexer_id(self, site: dict) -> str:
        """
        从站点信息中解析出 Jackett 索引器 ID。
        """
        # 优先使用站点附加信息
        note = site.get("note")
        if isinstance(note, dict) and note.get("indexer_id"):
            return str(note.get("indexer_id"))
        if site.get("indexer_id"):
            return str(site.get("indexer_id"))

        domain = self.__site_domain(str(site.get("domain") or ""))
        # 通过域名反查已同步的索引器，兼容 ID 中含非法字符被替换的情况
        for indexer in self._indexers or []:
            if indexer.get("domain") == domain:
                return str(indexer.get("indexer_id") or "")

        site_id = str(site.get("id") or "")
        prefix = f"{self.plugin_name}-"
        if site_id.startswith(prefix):
            return site_id[len(prefix):]

        url = str(site.get("url") or "")
        matched = re.search(r"/indexers/([^/]+)/results", url)
        if matched:
            return matched.group(1)

        if self.__is_managed_domain(domain):
            return domain[len(self.domain_prefix):-len(f".{self.__domain_suffix()}")]
        return ""

    @staticmethod
    def get_cat(mtype: Optional[MediaType] = None) -> List[int]:
        """
        获取 Torznab 分类：电影 2000、剧集 5000、音乐 3000。
        """
        if mtype == MediaType.MOVIE:
            return [2000]
        if mtype == MediaType.TV:
            return [5000]
        if mtype == MediaType.MUSIC:
            return [3000]
        return [2000, 3000, 5000]

    def search_torrents(self, site: Optional[dict] = None, keyword: str = None,
                        mtype: Optional[MediaType] = None,
                        page: Optional[int] = 0,
                        sites: Optional[List[int]] = None, **kwargs) -> List[TorrentInfo]:
        """
        检索资源。

        MoviePilot V3 只在「插件资源源」通道调用本方法一次，且固定传入空的 site；此时需要
        自行遍历已桥接索引器并合并结果。site 非空时保留按站点检索的旧行为。

        选中站点由 __resolve_effective_sites 统一解析：显式参数 → 权威调用帧
        （_search_all_sites / _iter_torrent_events）→ 系统「搜索站点」→ 不限。

        :param site: 站点信息，插件资源源调用时为空
        :param keyword: 搜索关键词
        :param mtype: 媒体类型
        :param page: 页码
        :param sites: 选中的站点 ID 列表；None 按回退顺序解析，空列表不检索
        :return: 资源列表
        """
        if not self.get_state():
            return []

        if site:
            return self.__search_managed_site(site=site, keyword=keyword, mtype=mtype, page=page)

        selected = self.__resolve_effective_sites(sites)
        return self.__search_bridged_indexers(keyword=keyword, mtype=mtype, page=page, sites=selected)

    def __search_managed_site(self, site: dict, keyword: str = None,
                              mtype: Optional[MediaType] = None,
                              page: Optional[int] = 0) -> List[TorrentInfo]:
        """
        按指定站点检索单个索引器，站点不属于本插件托管时返回空列表。

        :param site: 站点信息
        :param keyword: 搜索关键词
        :param mtype: 媒体类型
        :param page: 页码
        :return: 资源列表
        """
        if not self.__is_managed_site(site):
            return []

        indexer_id = self.__get_indexer_id(site)
        if not indexer_id:
            logger.warn(
                f"【{self.plugin_name}】无法解析索引器 ID，跳过站点：{site.get('name')}"
                f"（domain={site.get('domain')}）"
            )
            return []

        # 浏览可能携带同步前的旧站点对象。快照、域名及当前站点状态必须同时匹配。
        domain = self.__site_domain(str(site.get("domain") or ""))
        matches = [item for item in self._indexers
                   if item.get("indexer_id") == indexer_id and item.get("domain") == domain]
        site_ids = self.__normalize_site_ids(site.get("id"))
        if not self.__filter_indexers_by_sites(matches, site_ids or None):
            return []

        return self.__query_jackett(
            indexer_id=indexer_id,
            site=site,
            keyword=keyword,
            mtype=mtype,
            page=page,
        )

    def __search_bridged_indexers(self, keyword: str = None,
                                  mtype: Optional[MediaType] = None,
                                  page: Optional[int] = 0,
                                  sites: Optional[List[int]] = None) -> List[TorrentInfo]:
        """
        插件资源源入口：并发检索已桥接索引器并合并结果。

        :param keyword: 搜索关键词
        :param mtype: 媒体类型
        :param page: 页码
        :param sites: 已解析的选中站点 ID 列表；None 表示不限，空列表不检索
        :return: 合并后的资源列表
        """
        if not self._indexers:
            logger.warn(f"【{self.plugin_name}】插件资源源检索失败：尚未同步到任何索引器")
            return []

        indexers = [item for item in self._indexers if item.get("indexer_id")]
        if not indexers:
            logger.warn(f"【{self.plugin_name}】插件资源源检索失败：索引器快照缺少索引器 ID")
            return []

        indexers = self.__filter_indexers_by_sites(indexers, sites)
        if not indexers:
            logger.info(
                f"【{self.plugin_name}】选中站点不包含桥接索引器，跳过插件资源源检索"
                f"（来源：{self._last_sites_source}，选中：{sites if sites is not None else '不限'}）"
            )
            return []

        started = time.monotonic()
        results: List[TorrentInfo] = []
        details: List[str] = []
        timed_out = False
        max_workers = max(1, min(len(indexers), DEFAULT_PARALLEL_INDEXERS))
        budget = max(1, int(getattr(self, "_search_budget", DEFAULT_SEARCH_BUDGET) or DEFAULT_SEARCH_BUDGET))
        logger.info(
            f"【{self.plugin_name}】插件资源源开始检索 {len(indexers)} 个索引器，"
            f"关键词：{keyword}，选中站点：{sites if sites is not None else '不限'}（来源：{self._last_sites_source}）"
        )
        pool = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="JackettBridgeSearch",
        )
        futures = {
            pool.submit(
                self.__query_jackett,
                indexer_id=str(item.get("indexer_id")),
                site=self.__resolve_indexer_site(item),
                keyword=keyword,
                mtype=mtype,
                page=page,
            ): item
            for item in indexers
        }
        try:
            for future in as_completed(futures, timeout=budget):
                item = futures[future]
                label = str(item.get("origin_name") or item.get("name") or item.get("indexer_id"))
                try:
                    items = future.result() or []
                except Exception as e:
                    logger.error(
                        f"【{self.plugin_name}】{label} 检索异常：{str(e)}\n{traceback.format_exc()}"
                    )
                    details.append(f"{label} 异常")
                    continue
                results.extend(items)
                details.append(f"{label} {len(items)} 条")
        except FuturesTimeoutError:
            timed_out = True
            for future, item in futures.items():
                if not future.done():
                    future.cancel()
                    label = str(item.get("origin_name") or item.get("name") or item.get("indexer_id"))
                    details.append(f"{label} 超时")
            logger.warn(
                f"【{self.plugin_name}】插件资源源检索达到总时限 {budget}s，"
                f"返回已完成结果 {len(results)} 条"
            )
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

        elapsed = int((time.monotonic() - started) * 1000)
        detail_text = "，".join(details)
        logger.info(
            f"【{self.plugin_name}】插件资源源检索完成：合计 {len(results)} 条，"
            f"耗时 {elapsed}ms{'（已超时）' if timed_out else ''}；{detail_text}"
        )
        return results

    def __resolve_indexer_site(self, indexer: Dict[str, Any]) -> Dict[str, Any]:
        """
        取索引器对应的运行时站点信息，用于标注检索结果的归属站点。

        优先使用已注册到站点索引助手的条目，保证 site、site_name 等字段与站点体系一致；
        未注册或读取失败时回退到索引器快照本身。

        :param indexer: 索引器快照
        :return: 站点信息字典
        """
        domain = indexer.get("domain")
        site: Dict[str, Any] = {}
        if domain and self.__helper_authenticated():
            try:
                registered = self.sites_helper.get_indexer(domain)
            except Exception as e:
                registered = None
                logger.warn(f"【{self.plugin_name}】读取站点索引 {domain} 失败：{str(e)}")
            if isinstance(registered, dict) and registered:
                site = dict(registered)
                site["indexer_id"] = indexer.get("indexer_id")
                site.setdefault("name", indexer.get("name"))
                site.setdefault("domain", domain)
        if not site:
            site = dict(indexer)
        if domain:
            # 索引助手提供解析结构，数据库才拥有用户的排序、代理和下载设置。
            # 即使助手未把站点记录合并进来，资源结果也应采用当前用户设置。
            try:
                record = self.site_oper.get_by_domain(domain)
            except Exception as e:
                record = None
                logger.warn(f"【{self.plugin_name}】读取站点下载设置失败：{str(e)}")
            if record is not None:
                for key in ("id", "name", "pri", "proxy", "cookie", "ua", "downloader"):
                    if hasattr(record, key):
                        site[key] = getattr(record, key)
        # TorrentInfo.site 需要整型站点 ID：注册条目或快照携带的字符串 id 会让
        # Pydantic 校验失败并丢弃整批结果，缺整型 id 时回退快照 site_id 或数据库
        if not isinstance(site.get("id"), int):
            site["id"] = self.__resolve_site_id(indexer)
        return site

    def __resolve_site_id(self, indexer: Dict[str, Any]) -> Optional[int]:
        """
        解析索引器对应的整型站点 ID。

        :param indexer: 索引器快照
        :return: 站点 ID，无法确定时返回 None
        """
        site_id = indexer.get("site_id")
        if isinstance(site_id, int):
            return site_id
        domain = str(indexer.get("domain") or "")
        if domain:
            try:
                db_site = self.site_oper.get_by_domain(domain)
            except Exception as e:
                logger.warn(f"【{self.plugin_name}】查询站点 {domain} 失败：{str(e)}")
                db_site = None
            if db_site and getattr(db_site, "id", None):
                indexer["site_id"] = db_site.id
                return db_site.id
        return None

    def __filter_indexers_by_sites(self, indexers: List[Dict[str, Any]],
                                   sites: Optional[List[int]] = None) -> List[Dict[str, Any]]:
        """
        按宿主选中的站点 ID 过滤索引器，未指定选中项时返回全部。

        :param indexers: 索引器快照列表
        :param sites: 选中的站点 ID 列表；None 表示不限制，空列表不检索
        :return: 参与本次检索的索引器列表
        """
        selected = set(self.__normalize_site_ids(sites))
        filtered = []
        for indexer in self.__apply_selection(indexers):
            if not self.__is_managed_domain(str(indexer.get("domain") or "")):
                continue
            try:
                record = self.site_oper.get_by_domain(str(indexer.get("domain") or ""))
            except Exception as e:
                logger.warn(f"【{self.plugin_name}】读取站点状态失败，跳过检索：{str(e)}")
                continue
            if record is None or not getattr(record, "is_active", True):
                continue
            site_id = getattr(record, "id", None)
            if site_id is not None:
                indexer["site_id"] = site_id
            if sites is None or site_id in selected:
                filtered.append(indexer)
        if len(filtered) != len(indexers):
            logger.info(
                f"【{self.plugin_name}】按选中站点过滤索引器：{len(indexers)} → {len(filtered)}"
            )
        return filtered

    def __query_jackett(self, indexer_id: str, site: dict, keyword: str = None,
                        mtype: Optional[MediaType] = None,
                        page: Optional[int] = 0) -> List[TorrentInfo]:
        """
        请求单个 Jackett 索引器的 Torznab 接口并解析为资源列表。

        :param indexer_id: Jackett 索引器 ID
        :param site: 用于标注检索结果的站点信息
        :param keyword: 搜索关键词
        :param mtype: 媒体类型
        :param page: 页码
        :return: 资源列表，失败时返回空列表
        """
        # 系统站点分类（cat）与 Torznab 分类体系不同，这里只按媒体类型映射
        params = [
            ("apikey", self._api_key),
            ("t", "search"),
            ("q", keyword or ""),
            ("cat", ",".join(str(item) for item in self.get_cat(mtype))),
            ("limit", self._result_num),
            ("offset", (page or 0) * self._result_num),
        ]
        api_url = f"{self._host}/api/v2.0/indexers/{indexer_id}/results/torznab/api?" \
                  f"{urlencode(params, quote_via=quote_plus)}"
        site_label = str(site.get("name") or indexer_id).replace(f"{self.plugin_name}-", "", 1)

        started = time.monotonic()
        try:
            logger.info(
                f"【{self.plugin_name}】开始检索索引器：{site_label}，关键词：{keyword}，"
                f"timeout={self._search_timeout}s"
            )
            res = RequestUtils(
                headers={"User-Agent": settings.USER_AGENT, "X-Api-Key": self._api_key},
                timeout=self._search_timeout,
            ).get_res(api_url)
            elapsed = int((time.monotonic() - started) * 1000)
            if not res:
                logger.warn(f"【{self.plugin_name}】{site_label} 检索无响应，耗时 {elapsed}ms")
                return []
            if res.status_code >= 400:
                logger.error(f"【{self.plugin_name}】{site_label} 检索失败：HTTP {res.status_code}")
                return []
            results = self.__parse_torznab(res.text, site=site, site_name=site_label)
            logger.info(
                f"【{self.plugin_name}】{site_label} 检索完成：{len(results)} 条，耗时 {elapsed}ms"
            )
            return results
        except Exception as e:
            logger.error(
                f"【{self.plugin_name}】{site_label} 检索出错：{str(e)}\n{traceback.format_exc()}"
            )
            return []

    async def async_search_torrents(self, site: Optional[dict] = None, keyword: str = None,
                                   mtype: Optional[MediaType] = None,
                                   page: Optional[int] = 0, **kwargs) -> List[TorrentInfo]:
        """
        异步检索资源。

        宿主异步链的 _async_call 对协程函数直接 await、不落线程池，因此本协程与权威帧
        _iter_torrent_events 同在事件循环线程，帧链完整：必须在进入线程池之前先把选中
        站点取出来，随调用显式下传，否则线程池里已看不到宿主栈帧。
        """
        if kwargs.get("sites") is None:
            extracted = self.__extract_selected_sites()
            if extracted is not None:
                kwargs["sites"] = extracted
        return await run_in_threadpool(
            self.search_torrents,
            site=site,
            keyword=keyword,
            mtype=mtype,
            page=page,
            **kwargs,
        )

    def refresh_torrents(self, site: Optional[dict] = None, keyword: str = None,
                         cat: str = None,
                         page: Optional[int] = 0, mtype: Optional[MediaType] = None,
                         **kwargs) -> List[TorrentInfo]:
        """
        获取索引器最新种子，供订阅刷新（spider 模式）与站点资源浏览使用。

        MoviePilot V3 的爬虫刷新链路通过 browse 按站点调用本方法，RSS 模式使用宿主通用解析器。
        宿主没有「插件资源源刷新」入口，因此这里只处理
        已托管的虚拟站点；空站点直接返回，不把刷新误当作插件资源源检索。

        Torznab 不分页浏览首页，这里只在第 0 页返回数据，避免订阅刷新重复请求。

        :param site: 站点信息
        :param keyword: 关键词，订阅刷新时为空表示取最新
        :param cat: 系统站点分类，Torznab 分类体系不同，忽略
        :param page: 页码
        :return: 资源列表
        """
        if not self.get_state() or not site:
            return []
        if not self.__is_managed_site(site):
            return []
        if (page or 0) > 0:
            return []
        return self.__search_managed_site(site=site, keyword=keyword, mtype=mtype, page=0)

    async def async_refresh_torrents(self, site: Optional[dict] = None, keyword: str = None,
                                     cat: str = None,
                                     page: Optional[int] = 0, mtype: Optional[MediaType] = None,
                                     **kwargs) -> List[TorrentInfo]:
        """
        异步获取索引器最新种子。

        宿主异步刷新（async_run_module）同样恒传真实站点，没有权威帧可回溯，
        本方法只是把同步实现交给线程池执行。
        """
        return await run_in_threadpool(
            self.refresh_torrents,
            site=site,
            keyword=keyword,
            cat=cat,
            page=page,
            mtype=mtype,
        )

    def __parse_torznab(self, content: str, site: dict, site_name: str) -> List[TorrentInfo]:
        """
        解析 Torznab XML 响应为种子列表。

        :param content: XML 文本
        :param site: 站点信息
        :param site_name: 展示用站点名称
        """
        results: List[TorrentInfo] = []
        if not content:
            return results
        try:
            root = ET.fromstring(content)
        except Exception as e:
            logger.warn(f"【{self.plugin_name}】{site.get('name')} 返回内容不是有效 XML：{str(e)}")
            return results

        # Jackett 一般部署在内网，取种直连，不使用代理
        site_proxy = bool(site.get("proxy"))
        skipped = 0

        for item in root.iter("item"):
            title = (item.findtext("title") or "").strip()
            if not title:
                continue
            try:
                attrs = self.__torznab_attrs(item)
                enclosure = self.__torrent_url(item, attrs)
                if not enclosure:
                    continue
                seeders = self.__to_number(attrs.get("seeders"), 0)
                peers = attrs.get("peers")
                leechers = self.__to_number(attrs.get("leechers"), None)
                if leechers is None:
                    total_peers = self.__to_number(peers, 0)
                    leechers = max(0, total_peers - seeders) if total_peers else 0
                # RSS 条目允许重复出现 <category> 元素，逐个收集并去重
                categories = []
                for node in item.findall("category"):
                    for text in (node.text or "").split(","):
                        text = text.strip()
                        if text and text not in categories:
                            categories.append(text)
                # MoviePilot V3 的 TorrentInfo 用 media_source/media_id 取代了 V2 的 imdbid 字段
                imdb_id = self.__parse_imdbid(attrs.get("imdb") or attrs.get("imdbid"))
                results.append(TorrentInfo(
                    site=site.get("id"),
                    site_name=site_name,
                    site_cookie=site.get("cookie"),
                    site_ua=site.get("ua") or settings.USER_AGENT,
                    site_proxy=site_proxy,
                    site_order=site.get("pri") or 0,
                    site_downloader=site.get("downloader"),
                    title=title,
                    description=(item.findtext("description") or "").strip() or None,
                    enclosure=enclosure,
                    page_url=(item.findtext("comments") or item.findtext("guid") or "").strip() or None,
                    size=self.__to_number(item.findtext("size") or attrs.get("size"), 0),
                    seeders=seeders,
                    peers=leechers,
                    grabs=self.__to_number(attrs.get("grabs"), 0),
                    pubdate=self.__parse_pubdate(item.findtext("pubDate")),
                    media_source=MediaSource.IMDb if imdb_id else None,
                    media_id=imdb_id,
                    labels=categories,
                    category=self.__infer_category(categories),
                    downloadvolumefactor=self.__to_number(attrs.get("downloadvolumefactor"), 1.0),
                    uploadvolumefactor=self.__to_number(attrs.get("uploadvolumefactor"), 1.0),
                ))
            except Exception as e:
                skipped += 1
                logger.warn(
                    f"【{self.plugin_name}】{site_name} 跳过无效条目「{title}」："
                    f"{type(e).__name__}: {str(e)}"
                )
        if skipped:
            logger.warn(f"【{self.plugin_name}】{site_name} 本次响应共跳过 {skipped} 条无效条目")
        return results

    @staticmethod
    def __torznab_attrs(item: ET.Element) -> Dict[str, str]:
        """
        提取 item 中的 torznab:attr 扩展属性。
        """
        attrs: Dict[str, str] = {}
        for child in item:
            tag = child.tag
            if tag.endswith("attr") or tag == f"{{{TORZNAB_NS}}}attr":
                name = child.get("name")
                if name:
                    attrs[str(name).lower()] = child.get("value")
        return attrs

    @staticmethod
    def __torrent_url(item: ET.Element, attrs: Dict[str, str]) -> Optional[str]:
        """
        获取种子下载地址，优先 enclosure，其次 link 与磁力链接。
        """
        enclosure = item.find("enclosure")
        if enclosure is not None and enclosure.get("url"):
            return enclosure.get("url")
        link = (item.findtext("link") or "").strip()
        if link:
            return link
        magnet = attrs.get("magneturl")
        return magnet or None

    @staticmethod
    def __to_number(value: Any, default: Any) -> Any:
        """
        将文本转换为数字，失败时返回默认值。
        """
        if value is None or value == "":
            return default
        try:
            number = float(value)
        except (TypeError, ValueError):
            return default
        return int(number) if float(number).is_integer() and not isinstance(default, float) else number

    @staticmethod
    def __parse_pubdate(value: Optional[str]) -> Optional[str]:
        """
        将 RFC822 发布时间转换为标准时间字符串。
        """
        text = (value or "").strip()
        if not text:
            return None
        try:
            parsed = parsedate_to_datetime(text)
        except (TypeError, ValueError, OverflowError):
            try:
                parsed = datetime.fromisoformat(text)
            except ValueError:
                return text
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone()
        return parsed.strftime("%Y-%m-%d %H:%M:%S")

    @staticmethod
    def __parse_imdbid(value: Any) -> Optional[str]:
        """
        规范化 IMDB ID，补全 tt 前缀。
        """
        text = str(value or "").strip()
        if not text:
            return None
        if text.startswith("tt"):
            return text
        if text.isdigit():
            return f"tt{int(text):07d}"
        return None

    @staticmethod
    def __infer_category(categories: List[str]) -> Optional[str]:
        """
        根据 Torznab 分类号推断媒体分类。
        """
        for text in categories:
            if not text.isdigit():
                continue
            code = int(text)
            if 2000 <= code < 3000:
                return MediaType.MOVIE.value
            if 3000 <= code < 4000:
                return MediaType.MUSIC.value
            if 5000 <= code < 6000:
                return MediaType.TV.value
        return None

    # ------------------------------------------------------------------ API

    def api_status(self) -> Dict[str, Any]:
        """
        返回当前桥接状态，供前端或外部查询。
        """
        return {
            "code": 0,
            "enabled": self._enabled,
            "host": self._host,
            "cron": self._cron,
            "last_sync": self.get_data("last_sync"),
            "indexer_count": len(self._indexers or []),
            "indexers": [item.get("name") for item in (self._indexers or [])],
            # 诊断：站点索引助手中的注册结构是否携带媒体分类声明（音乐站点列表依赖）
            "helper_category_declared": self.__helper_category_declared(),
            # 诊断：最近一次插件资源源检索的选中站点及其来源
            # explicit=宿主显式传入 / frame=从权威帧提取 / system=系统「搜索站点」/ unlimited=不限
            "selected_sites": {
                "source": self._last_sites_source,
                "frame_detected": self._last_frame_sites is not None,
                "frame_sites": self._last_frame_sites,
                "effective_sites": self._last_selected_sites,
            },
        }

    def __helper_category_declared(self) -> Optional[bool]:
        """
        检查站点索引助手中注册的索引器结构是否携带媒体分类声明。

        :return: 已声明返回 True，未声明返回 False，无法读取时返回 None
        """
        if not self.__helper_authenticated():
            return None
        for indexer in self._indexers or []:
            domain = indexer.get("domain")
            if not domain:
                continue
            try:
                registered = self.sites_helper.get_indexer(domain)
            except Exception as e:
                logger.warn(f"【{self.plugin_name}】读取站点索引 {domain} 失败：{str(e)}")
                return None
            if isinstance(registered, dict):
                return bool(registered.get("category"))
            return False
        return None

    def api_test(self) -> Dict[str, Any]:
        """
        测试 Jackett 连通性并返回索引器数量。
        """
        if not self._host or not self._api_key:
            return {"code": 1, "message": "请先配置 Jackett 地址与 API Key"}
        indexers = self.__fetch_indexers()
        if indexers is None:
            return {"code": 1, "message": "连接失败，请检查地址、API Key 与管理密码"}
        selected = self.__apply_selection(indexers)
        return {"code": 0, "message": f"连接成功，已配置索引器 {len(selected)} 个"}

    def api_sync(self) -> Dict[str, Any]:
        """
        触发一次索引器同步。
        """
        if not self.get_state():
            return {"code": 1, "message": "插件未启用或配置不完整"}
        self.__start_sync_thread()
        return {"code": 0, "message": "已开始同步索引器"}

    # ------------------------------------------------------------------ 界面

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """
        返回插件配置表单与默认配置。
        """
        indexer_items = self._indexer_catalog or [
            {"title": item.get("origin_name") or item.get("name"), "value": item.get("indexer_id")}
            for item in (self._indexers or [])
        ]
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "div",
                        "props": {"class": "text-caption mb-1"},
                        "text": "基本设置"
                    },
                    {
                        "component": "VRow",
                        "props": {"dense": True},
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{
                                    "component": "VSwitch",
                                    "props": {"model": "enabled", "label": "启用插件"}
                                }]
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{
                                    "component": "VSwitch",
                                    "props": {"model": "onlyonce", "label": "立即同步一次"}
                                }]
                            }
                        ]
                    },
                    {
                        "component": "VAlert",
                        "props": {
                            "type": "info",
                            "variant": "tonal",
                            "density": "compact",
                            "class": "mb-2",
                            "text": "桥接站点使用虚拟域名，站点管理中的连通性检测不适用。"
                                    "音乐订阅请使用爬虫（spider）刷新模式；宿主通用 RSS 模式不能保留混合索引器的音乐分类。"
                                    "如果日志中提示【jackettBridge】索引器列表请求无响应，请检查地址与网络，"
                                    "请尝试将网络地址改为 MoviePilot 所在网段的地址，如：http://172.18.0.1:9117。"
                        }
                    },
                    {"component": "VDivider", "props": {"class": "my-3"}},
                    {
                        "component": "div",
                        "props": {"class": "text-caption mb-1"},
                        "text": "Jackett 连接"
                    },
                    {
                        "component": "VRow",
                        "props": {"dense": True},
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{
                                    "component": "VTextField",
                                    "props": {
                                        "model": "host",
                                        "label": "Jackett 地址",
                                        "placeholder": "http://192.168.1.10:9117"
                                    }
                                }]
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{
                                    "component": "VTextField",
                                    "props": {
                                        "model": "api_key",
                                        "label": "Jackett API Key",
                                        "placeholder": "Jackett 面板右上角 API Key"
                                    }
                                }]
                            }
                        ]
                    },
                    {
                        "component": "VRow",
                        "props": {"dense": True},
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{
                                    "component": "VTextField",
                                    "props": {
                                        "model": "password",
                                        "label": "管理密码（可选）",
                                        "type": "password",
                                        "placeholder": "Jackett 设置了 Admin password 时填写"
                                    }
                                }]
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{
                                    "component": "VCronField",
                                    "props": {"model": "cron", "label": "索引器同步周期"}
                                }]
                            }
                        ]
                    },
                    {"component": "VDivider", "props": {"class": "my-3"}},
                    {
                        "component": "div",
                        "props": {"class": "text-caption mb-1"},
                        "text": "检索参数"
                    },
                    {
                        "component": "VRow",
                        "props": {"dense": True},
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{
                                    "component": "VTextField",
                                    "props": {
                                        "model": "search_timeout",
                                        "label": "单索引器超时（秒）",
                                        "type": "number",
                                        "placeholder": "30"
                                    }
                                }]
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{
                                    "component": "VTextField",
                                    "props": {
                                        "model": "search_budget",
                                        "label": "插件总检索时限（秒）",
                                        "type": "number",
                                        "placeholder": "15"
                                    }
                                }]
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{
                                    "component": "VTextField",
                                    "props": {
                                        "model": "result_num",
                                        "label": "单索引器结果上限",
                                        "type": "number",
                                        "placeholder": "100"
                                    }
                                }]
                            }
                        ]
                    },
                    {
                        "component": "VRow",
                        "props": {"dense": True},
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [{
                                    "component": "VSelect",
                                    "props": {
                                        "model": "selected_indexers",
                                        "label": "桥接索引器（留空表示全部）",
                                        "multiple": True,
                                        "chips": True,
                                        "clearable": True,
                                        "items": indexer_items
                                    }
                                }]
                            }
                        ]
                    }
                ]
            }
        ], {
            "enabled": False,
            "onlyonce": False,
            "host": "",
            "api_key": "",
            "password": "",
            "cron": DEFAULT_CRON,
            "search_timeout": DEFAULT_SEARCH_TIMEOUT,
            "search_budget": DEFAULT_SEARCH_BUDGET,
            "result_num": DEFAULT_RESULT_NUM,
            "selected_indexers": [],
        }

    def get_page(self) -> Optional[List[dict]]:
        """
        返回插件详情页面，展示已桥接的索引器。
        """
        indexers = self._indexers or []
        last_sync = self.get_data("last_sync") or "尚未同步"
        if not indexers:
            return [{
                "component": "VAlert",
                "props": {
                    "type": "warning",
                    "variant": "tonal",
                    "text": f"暂无桥接索引器，请检查配置后开启「立即同步一次」。最近同步：{last_sync}"
                }
            }]
        rows = []
        for indexer in indexers:
            rows.append({
                "component": "tr",
                "content": [
                    {"component": "td", "text": indexer.get("origin_name") or indexer.get("name")},
                    {"component": "td", "text": indexer.get("indexer_id")},
                    {"component": "td", "text": "公开" if indexer.get("public") else indexer.get("privacy")},
                    {"component": "td", "text": indexer.get("domain")},
                ]
            })
        return [
            {
                "component": "VAlert",
                "props": {
                    "type": "info",
                    "variant": "tonal",
                    "density": "compact",
                    "class": "mb-3",
                    "text": f"Jackett：{self._host or '未配置'}　索引器：{len(indexers)} 个　最近同步：{last_sync}"
                }
            },
            {
                "component": "VTable",
                "props": {"hover": True, "density": "compact"},
                "content": [
                    {
                        "component": "thead",
                        "content": [{
                            "component": "tr",
                            "content": [
                                {"component": "th", "text": "索引器"},
                                {"component": "th", "text": "Jackett ID"},
                                {"component": "th", "text": "类型"},
                                {"component": "th", "text": "虚拟域名"},
                            ]
                        }]
                    },
                    {"component": "tbody", "content": rows}
                ]
            }
        ]
