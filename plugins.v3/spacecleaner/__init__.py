"""
SpaceCleaner: 空间清理 + AniBT/RSS 洗版下载，共用播放进度缓存。
"""
import asyncio
import hashlib
import json
import os
import re
import shutil
import threading
import time
from collections.abc import Sequence
from contextlib import closing, contextmanager, suppress
from datetime import datetime
from pathlib import Path
from typing import Any, ClassVar, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from app import schemas
from app.chain.download import DownloadChain
from app.chain.storage import StorageChain
from app.db.models.transferhistory import TransferHistory
from app.plugins import _PluginBase
from app.schemas.types import EventType, MediaSource, MediaType
from app.sdk.chain import ChainBase
from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.media import Context, MediaInfo, MetaInfo, TorrentInfo
from app.sdk.network import RequestUtils, RssHelper
from app.sdk.services import DownloaderHelper, RuleHelper, StorageHelper
from app.sdk.utilities import SystemUtils

from .cleaning import CleaningPlanner, DeletionPlanError, RawTorrent
from .playback import PlaybackKey, PlaybackKind, playback_progress
from .rss_state import RssOutcome, RssState

class SpaceCleaner(_PluginBase):
    plugin_name = "空间清理&AniBT洗版"
    plugin_desc = "剩余空间不足时自动删除已观看资源（优先删除最早看完/标记的资源，电视剧按整理记录中该季最后一集看完即删整季，含辅种及同集/同片的不同版本，删种后一并删除媒体库文件及其所在目录）；AniBT/RSS 洗版下载自动跳过已看完剧集：AniBT 源优先用 RSS 链接里的 bgmId 与 episode 锁定番剧与集号，识别失败时依次由 AniBT 识别补强、智能助手接管识别并自动写入自定义识别词；识别集号比播放缓存中该季最新集数大出阈值时视为识别异常，自动跳过下载（开启智能助手后先由智能助手复核）。"
    plugin_icon = "delete.png"
    plugin_version = "5.8.4"
    plugin_label = "系统工具"
    plugin_author = "tafei"
    author_url = "https://github.com/cudamin"
    plugin_config_prefix = "spacecleaner_"
    plugin_order = 10
    auth_level = 1

    # === 空间清理配置 ===
    _enabled = False
    _min_free_percent = 10
    _delete_by_target = False
    _target_free_percent = 20
    _delete_count = 1
    _check_cron = "0 */6 * * *"  # 执行周期（cron），默认每6小时的0分执行
    _dry_run = False
    _delete_other_versions = True  # 删种时检索整理记录，删除同一集/同一部电影的其他版本
    _delete_by_record = False  # 按媒体整理记录删除：优先删除整理记录中最早入库的已看资源
    _notify = True
    _pb_filter_watched = True  # 播放缓存默认筛选（详情页首次打开时生效，之后跟随页面视图状态）
    _watched_threshold = 85  # 标记已看播放进度阈值（%）
    _clean_downloader = []  # 空间清理扫描的下载器，空列表扫描全部

    # === RSS 下载配置 ===
    _rss_on = False
    _rss_cron = ""
    _rss_urls = ""  # 其他 RSS 链接（一行一个）
    _rss_urls_anibt = ""  # AniBT RSS 链接（一行一个，识别优先使用链接中的 bgmId/episode）
    _rss_dl = ""
    _rss_rule_group = ""  # RSS 下载使用的优先级规则组
    _rss_sz = ""
    _rss_inc = ""
    _rss_exc = ""
    _rss_once = False
    _rss_ntf = False
    _rss_th = 85
    _rss_wash_mode = False  # 洗版模式：播放进度低于阈值时触发洗版，只下载最早版本
    _rss_anibt_match = False  # AniBT 识别补强：AniBT 源优先用 torrent-match 解析番剧（含 bgmId）再识别
    _rss_anibt_base = "https://anibt.net"  # AniBT 站点地址（固定值，不开放配置）
    _rss_anibt_max = 10  # 单轮最多调用 AniBT 匹配的次数（固定值，不开放配置）
    _rss_ai_identify = False  # 智能助手识别兜底：识别失败/无集号/季号不一致时交给 LLM 接管识别
    _rss_ai_add_words = True  # 智能助手识别成功后自动写入自定义识别词，避免下次再失败
    _rss_ai_max = 1  # 单轮 RSS 刷新最多调用智能助手的次数（固定值，不开放配置）
    _rss_ep_gap = 12  # 集号跨度保护：识别集号比播放缓存中该季最新集数大出此值时视为识别异常，跳过下载（开启智能助手时先复核，0 关闭）
    _rss_proxy_retry = True  # 优先使用代理：RSS 刷新与种子获取优先走系统代理，失败自动回退直连
    _rss_save_path = ""  # RSS 下载自定义保存路径
    # AniBT 链接参数 / 集号定位
    _ANIBT_EP_TOLERANCE_DAYS = 45  # 按发布时间定位 TMDB 集号的最大容差（天）
    _ANIBT_PACK_MAX = 300  # AniBT 番剧信息缓存上限
    _ANIBT_SHOW_MAX = 300  # bgmId → TMDB 剧集 映射缓存上限
    _ANIBT_TMDB_SEASON_MAX = 200  # TMDB 季清单缓存上限
    _ANIBT_TMDB_EP_MAX = 300  # TMDB 季集清单缓存上限
    _ANIBT_TMDB_CACHE_TTL = 6 * 60 * 60  # 动态季集清单有效期
    _ANIBT_TMDB_EMPTY_TTL = 5 * 60  # 合法空清单短期有效，播出或补录后能恢复
    _ANIBT_IDENTITY_CACHE_VERSION = 1  # 候选标题必须来自同一个已确认的 AniBT 作品

    # === 种子自动重命名配置 ===
    _rename_on = False  # 启用种子自动重命名
    _rename_cron = ""  # 执行周期（cron 表达式）
    _rename_downloader = []  # 扫描的下载器（仅 qBittorrent 支持改显示名，留空扫描全部）
    _rename_format = ("{{ title }}{% if year %} ({{ year }}){% endif %}"
                      "{% if season_episode %} - {{season_episode}}{% endif %}")
    _rename_once = False  # 立即运行一次
    _rss_rename_listen = False  # 监听RSS下载：AniBT下载与洗版板块添加种子到下载器时自动触发重命名
    _rename_listen_native = False  # 监听本地下载：MoviePilot 搜索/订阅等添加下载时自动触发重命名（识别不写入独立缓存）
    _rename_skip_tagged = True  # 跳过已打标签的种子，避免重复重命名与重复识别
    _rename_tag = "SC-renamed"  # 重命名成功后打的标签

    # === 内部状态 ===
    _scheduler_thread = None
    _scheduler_event = None
    _stop_event = threading.Event()
    _threads: set = set()
    _thread_lock = threading.Lock()
    _stop_wait_seconds = 10.0
    _chain = None
    _running = False
    _run_lock = threading.Lock()  # 保护 _running / _rss_busy 的检查与置位
    _cached_space_info = None
    _cached_space_time = 0
    _space_cache_ttl = 10
    _all_torrents_cache = None
    _all_torrents_cache_time = 0
    _torrents_cache_ttl = 120
    _pb_cache = None
    _pb_cache_time = 0
    _pb_cache_ttl = 30
    # 连续删除多个资源时，单元之间的停顿秒数：删种、删文件、清目录会带来瞬时 CPU/IO 峰值
    _unit_delete_interval = 1.0
    _pb: List[dict] = []
    _pb_lock = threading.Lock()
    _HISTORY_MAX = 50  # 删除记录保留条数（只记录真实删除/失败，不记录试运行）
    _rss_s: Optional[BackgroundScheduler] = None
    _rss_busy = False
    _rename_s: Optional[BackgroundScheduler] = None  # 种子自动重命名调度器
    _rename_busy = False  # 重命名任务正在执行
    # 去重容器用 dict 充当「有序集合」：保留插入顺序，裁剪时才能真正丢弃最早记录
    _rss_seen: Dict[str, None] = {}
    # 已洗版下载过的集，一集一个槽位：{tmdbid:SxxExx: 媒体标题}。
    # 标题在下载成功时一并缓存，避免识别缓存被清理后「RSS 记录」只剩下裸 TMDB ID。
    _rss_washed: Dict[str, str] = {}
    _rss_seen_max = 2000
    _rss_washed_max = 3000
    # 下载失败次数：{enclosure: 次数}。添加下载失败时不把报文记为已处理，
    # 下一轮会重试；连续失败达到 _rss_fail_max 次后放弃，避免死种每轮刷日志与通知。
    _rss_fail: Dict[str, int] = {}
    _rss_fail_max = 3
    _rss_fail_keep = 500
    _rss_lk = threading.Lock()
    _rss_state = None
    _api_recognize_cache: List[dict] = []  # TMDB API 识别失败后的独立负缓存
    _api_recognize_cache_max = 5
    _api_recognize_success_cache: List[dict] = []  # TMDB API 识别成功后的独立正缓存
    _api_recognize_success_cache_max = 100
    _api_recognize_cache_lock = threading.Lock()
    # AniBT 匹配（torrent-match）的单轮调用计数
    _rss_anibt_calls = 0
    _rss_anibt_dirty = False  # AniBT 映射缓存是否有变动待落盘
    # AniBT 番剧信息缓存：bgm:<bgmId> 或 rt:<规范化标题> -> 番剧包（bgmId/标题/季年份/首播日）
    _rss_anibt_packs: Dict[str, dict] = {}
    # bgmId -> TMDB 剧集身份（tmdb_id/标题）
    _rss_anibt_shows: Dict[str, dict] = {}
    # TMDB 剧集 -> 季清单（季号/首播日/集数）
    _rss_tmdb_seasons: Dict[str, List[dict]] = {}
    # TMDB 剧集+季 -> 集清单（集号/首播日）
    _rss_tmdb_episodes: Dict[str, List[dict]] = {}
    _rss_tmdb_seasons_at: ClassVar[dict[str, float]] = {}
    _rss_tmdb_episodes_at: ClassVar[dict[str, float]] = {}
    # 智能助手识别兜底的单轮状态：调用计数与本轮已失败标题（避免同一轮重复烧 token）
    _rss_ai_calls = 0
    _rss_ai_failed: Dict[str, str] = {}
    _rss_ai_timeout = 90  # 单次智能助手调用超时（秒）

    @staticmethod
    def _to_int(value: Any, default: int, minimum: Optional[int] = None, maximum: Optional[int] = None) -> int:
        """安全地把配置值转为 int：无法解析时用默认值，并按需钳制范围。

        表单数字框可能回传空串、小数或非法字符，直接 int() 会抛异常导致 init_plugin 失败。
        """
        try:
            result = int(float(str(value).strip()))
        except (TypeError, ValueError, AttributeError):
            result = default
        if minimum is not None and result < minimum:
            result = minimum
        if maximum is not None and result > maximum:
            result = maximum
        return result

    # 配置白名单与类默认值共同决定类型。表单预填的两个周期不适用于未配置的调度任务。
    _CONFIG_KEYS = (
        "enabled", "min_free_percent", "delete_by_target", "target_free_percent", "delete_count", "check_cron",
        "dry_run", "delete_other_versions", "notify", "delete_by_record", "pb_filter_watched", "watched_threshold",
        "rss_on", "rss_cron", "rss_urls", "rss_urls_anibt", "rss_dl", "rss_rule_group", "rss_sz", "rss_inc",
        "rss_exc", "rss_once", "rss_ntf", "rss_th", "rss_wash_mode", "rss_anibt_match", "rss_ai_identify",
        "rss_ai_add_words", "rss_ep_gap", "rss_proxy_retry", "rss_save_path", "clean_downloader", "rename_on",
        "rename_cron", "rename_downloader", "rename_format", "rss_rename_listen", "rename_listen_native",
        "rename_skip_tagged", "rename_tag",
    )
    _LIMITS = {"min_free_percent": (1, 99), "target_free_percent": (1, 99), "delete_count": (1, None),
               "watched_threshold": (1, 100), "rss_th": (1, 100), "rss_ep_gap": (0, 999)}

    @classmethod
    def _config_defaults(cls) -> dict:
        defaults = {key: getattr(cls, "_" + key) for key in cls._CONFIG_KEYS}
        return dict(defaults, clean_downloader=[], rename_downloader=[], run_now=False, rename_once=False, rss_ntf=True)

    def _load_options(self, config: dict) -> None:
        """每次重载都从默认值开始，避免上一轮的开关、下载器和命名模板残留。"""
        for key, default in self._config_defaults().items():
            raw = config.get(key, default)
            if key in self._LIMITS:
                value = self._to_int(raw, default, *self._LIMITS[key])
            elif isinstance(default, bool):
                # 旧配置有时把开关写成字符串，不能用非空字符串授权清理。
                if isinstance(raw, str):
                    flag = raw.strip().casefold()
                    value = flag in ("true", "1", "yes", "on")
                    if key == "dry_run" and flag not in ("false", "0", "no", "off", ""):
                        value = True
                else:
                    value = raw is True or raw == 1
            elif isinstance(default, list):
                items = [raw] if isinstance(raw, str) else raw if isinstance(raw, list) else []
                value = [str(item) for item in items if item]
            else:
                value = str(raw or "")
                if key in ("rename_cron", "rename_format", "rename_tag"):
                    value = value.strip() or default
            setattr(self, "_" + key, value)
        # 旧版以小时为单位，仅在未指定 cron 时迁移。
        self._check_cron = str(config.get("check_cron") or "").strip()
        if not self._check_cron:
            legacy = str(config.get("check_interval") or "").strip()
            hours = min(23, int(legacy)) if legacy.isdigit() else 0
            self._check_cron = "0 * * * *" if hours == 1 else f"0 */{hours or 6} * * *"

    def init_plugin(self, config: dict = None) -> None:
        stopped = self.stop_service()
        if stopped is False:
            logger.warning("SC 旧任务尚未停止，暂不应用新配置；任务退出后请重新保存配置")
            return
        self._stop_event = threading.Event()
        self._threads = set()
        self._thread_lock = threading.Lock()
        self._running = self._rss_busy = self._rename_busy = False
        self._load_options({"notify": False, "rss_ntf": False})
        self._rss_anibt_base = type(self)._rss_anibt_base
        self._rss_anibt_max = type(self)._rss_anibt_max
        self._rss_ai_max = type(self)._rss_ai_max
        self._pb = self._latest_episode_records(list(self.get_data("pb") or []))
        self.save_data("pb", self._pb)
        # 删除记录只保留真实删除/失败结果，历史遗留的试运行条目在这里一次性清掉
        self._migrate_delete_history()
        self._rss_seen = {}
        self._rss_washed = {}
        self._rss_fail = {}
        self._api_recognize_cache = self._load_api_recognize_cache()
        self._api_recognize_success_cache = self._load_api_recognize_success_cache()
        self._load_anibt_cache()
        self._rss_anibt_dirty = False
        if not config:
            return
        self._load_options(config)
        self._rss_seen = dict.fromkeys(self.get_data("rss_seen") or [])
        self._rss_washed = self._load_rss_washed(self.get_data("rss_washed"))
        self._rss_fail = self._load_rss_fail(self.get_data("rss_fail_count"))
        self._rss_state = self._make_rss_state()
        # 旧版洗版记录只存了 tmdbid:SxxExx，这里按下载历史补一次标题并落盘
        self._backfill_washed_titles()
        # 配置迁移和一次性开关复位共用一次写入，派发前就消费掉未启用功能的请求。
        run_now, rss_once, rename_once = self._run_now, self._rss_once, self._rename_once
        self._run_now = self._rss_once = self._rename_once = False
        migrated_cron = "check_interval" in config and not str(config.get("check_cron") or "").strip()
        if self._rss_split_urls() or migrated_cron or run_now or rss_once or rename_once:
            if self._update_config() is False:
                logger.error("SC 配置保存被拒绝，跳过任务派发，请重新保存配置")
                return

        if self._enabled:
            self._start_scheduler()
        if run_now:
            self._start_thread(self._run_now_task, "SC-RunNow")

        if rss_once and self._rss_on and self._rss_sources():
            self._start_thread(self._rss_run, "SC-RssOnce")
        if self._rss_on and self._rss_cron and self._rss_sources():
            self._rss_s = self._schedule(self._rss_cron, "*/30 * * * *", self._rss_run, "SC-RssScheduled", "SC-RSS")

        # 种子自动重命名：立即运行一次 + 定时调度
        if rename_once and self._rename_on:
            self._start_thread(self._rename_run, "SC-RenameOnce")
        if self._rename_on and self._rename_cron:
            self._rename_s = self._schedule(self._rename_cron, "0 */12 * * *", self._rename_run,
                                            "SC-RenameScheduled", "SC-Rename")

    def _schedule(self, cron, fallback, task, name, label):
        scheduler = BackgroundScheduler(timezone=settings.TZ)
        self._register_job(scheduler, cron, fallback, task, name, label)
        return scheduler

    def _register_job(self, scheduler, cron, fallback, task, name, label):
        """派发时携带本代停止事件，旧回调不得进入下一代。"""
        try:
            trigger = CronTrigger.from_crontab(cron)
        except Exception as exc:
            logger.error(f"{label} 执行周期表达式无效（{cron}）: {exc}，回退为 {fallback}")
            trigger = CronTrigger.from_crontab(fallback)
        scheduler.add_job(self._start_thread, trigger, args=(task, name), kwargs={"stop_event": self._stop_event})
        scheduler.start()

    def _update_config(self):
        options = {key: getattr(self, "_" + key) for key in self._CONFIG_KEYS}
        return self.update_config(dict(options, run_now=False, rename_once=False))

    def get_state(self) -> bool:
        return self._enabled or self._rss_on or self._rename_on

    # ==================== Webhook 共用播放缓存 ====================

    @staticmethod
    def _webhook_metadata(ev) -> dict:
        """取媒体服务器原始事件里的 Metadata（Plex 的 TMDB/进度信息在这里）。"""
        data = getattr(ev, "json_object", None) or {}
        meta = data.get("Metadata") if isinstance(data, dict) else None
        return meta if isinstance(meta, dict) else {}

    @classmethod
    def _webhook_media_type(cls, ev) -> str:
        """统一 Jellyfin/Plex 的媒体类型；Plex 只提供 item_type。"""
        raw = getattr(ev, "media_type", None) or getattr(ev, "item_type", None) or ""
        value = str(raw).strip()
        return {
            "MOV": "Movie", "MOVIE": "Movie", "EPISODE": "Episode",
            "SHOW": "TV", "SERIES": "TV", "TV": "TV",
        }.get(value.upper(), value)

    @staticmethod
    def _webhook_guid_ids(guids) -> List[str]:
        """提取 Plex Guid 中明确标为 TMDB 的 ID，忽略 Plex 自有标识。"""
        ids = []
        for guid in guids if isinstance(guids, list) else [guids]:
            value = guid.get("id") if isinstance(guid, dict) else guid
            match = re.search(r"tmdb(?:id)?[=:/_-]+(\d+)", str(value or ""), re.IGNORECASE)
            if match and (tid := match.group(1).lstrip("0")):
                ids.append(tid)
        return ids

    @staticmethod
    def _webhook_paths(ev, meta: dict) -> List[str]:
        """保留统一路径及 Plex 各版本和分段路径，供整剧身份交叉验证。"""
        paths = [ev.item_path] if getattr(ev, "item_path", None) else []
        for media in meta.get("Media") or []:
            if isinstance(media, dict):
                paths.extend(part["file"] for part in media.get("Part") or []
                             if isinstance(part, dict) and part.get("file"))
        return paths

    @classmethod
    def _webhook_series_ids(cls, ev, meta: dict, paths: List[str]) -> set[str]:
        """Jellyfin 和 Plex 可能返回单集身份，单独收集父剧字段和目录标记。"""
        channel = str(getattr(ev, "channel", None) or "").strip().lower()
        if channel not in ("plex", "jellyfin", "emby") or cls._webhook_media_type(ev) not in ("Episode", "TV", "电视剧"):
            return set()
        if channel == "plex":
            ids = set(cls._webhook_guid_ids(meta.get("grandparentGuid") or meta.get("GrandparentGuid")))
        else:
            data = getattr(ev, "json_object", None) or {}
            providers = data.get("SeriesProviderIds") or {}
            values = [data.get("SeriesProvider_tmdb"), data.get("SeriesTmdbId")]
            if isinstance(providers, dict):
                values.extend(v for k, v in providers.items() if k.lower() == "tmdb")
            ids = {str(v).strip().lstrip("0") for v in values if str(v).strip().isdecimal()}
            ids.discard("")
        for path in paths:
            # 文件名上的标记可能是单集 ID，不能用来与父级目录投票。
            directory = str(path).replace("\\", "/").rpartition("/")[0]
            for match in re.finditer(r"(?<![a-z0-9])tmdb(?:id)?[=_-](\d+)(?![a-z0-9])", directory, re.I):
                if tid := match.group(1).lstrip("0"):
                    ids.add(tid)
        return ids

    @classmethod
    def _webhook_tmdb_id(cls, ev) -> Optional[str]:
        """Emby 已查父剧。Jellyfin、Plex 单集字段和文件名不提供可信的整剧身份。"""
        meta = cls._webhook_metadata(ev)
        paths = cls._webhook_paths(ev, meta)
        tid = getattr(ev, "tmdb_id", None)
        source = getattr(ev, "media_source", None)
        source_value = getattr(source, "value", source)
        media_id = getattr(ev, "media_id", None)
        if not tid and str(source_value or "").strip().lower() == "themoviedb":
            tid = media_id
        channel = str(getattr(ev, "channel", None) or "").strip().lower()
        if cls._webhook_media_type(ev) in ("Episode", "TV", "电视剧") and channel in ("emby", "jellyfin", "plex"):
            if channel == "emby" and tid:
                return str(tid)
            series_ids = cls._webhook_series_ids(ev, meta, paths)
            return next(iter(series_ids)) if len(series_ids) == 1 else None
        if tid:
            return str(tid)

        guids = cls._webhook_guid_ids(meta.get("Guid") or meta.get("guid"))
        if guids:
            return guids[0]
        for path in paths:
            m = re.search(r"tmdbid[=_-](\d+)", str(path), re.IGNORECASE)
            if m:
                return m.group(1)
        return None

    @classmethod
    def _webhook_percentage(cls, ev) -> float:
        """读播放进度；Plex 只给 viewOffset/duration，scrobble 事件视为已看完。"""
        value = playback_progress(getattr(ev, "percentage", None))
        if value > 0:
            return value
        if "scrobble" in str(getattr(ev, "event", "") or "").lower():
            return 100.0
        meta = cls._webhook_metadata(ev)
        try:
            offset = float(meta.get("viewOffset") or 0)
            duration = float(meta.get("duration") or 0)
        except (TypeError, ValueError, OverflowError):
            return 0.0
        return playback_progress(offset / duration * 100) if duration > 0 else 0.0

    @eventmanager.register(EventType.WebhookMessage)
    def on_webhook(self, event: Event) -> None:
        if not self._enabled and not self._rss_on:
            logger.debug(f"SC on_webhook skipped: enabled={self._enabled} rss_on={self._rss_on}")
            return
        try:
            from app.schemas.mediaserver import WebhookEventInfo
            ev: WebhookEventInfo = event.event_data
        except Exception:
            return
        if not ev:
            return
        if ev.event not in ("playback.stop", "PlaybackStopped", "PlaybackStop",
                            "playback.pause", "PlaybackPaused", "media.stop", "media.scrobble"):
            return
        media_type = self._webhook_media_type(ev)
        pct = self._webhook_percentage(ev)
        tid = self._webhook_tmdb_id(ev)
        logger.info(f"SC webhook: {ev.item_name} event={ev.event} media_type={media_type} tmdb={tid} s={ev.season_id} e={ev.episode_id} {pct:.1f}%")
        if media_type not in ("TV", "电视剧", "SHOW", "SERIES", "Episode", "episode", "Movie", "movie"):
            return
        if not ev.item_name:
            return
        is_tv = media_type not in ("Movie", "movie")
        # 季集号不能确定作品身份：缺少明确 ID 时保留原播放缓存。
        if not tid:
            return
        try:
            tmdb = int(tid)
            pct = float(pct)
        except (ValueError, TypeError):
            return
        sn = en = 0
        if is_tv:
            # 特别篇或无效季集不能回退到同编号的电影。
            try:
                sn, en = int(ev.season_id), int(ev.episode_id)
            except (ValueError, TypeError):
                return
            if sn <= 0 or en <= 0:
                return
            playback_key = PlaybackKey.tv_episode(tmdb, sn, en)
            k = playback_key.serialize()
            se_display = f"S{sn:02d}E{en:02d}"
            n = self._normalize_episode_display(ev.item_name, sn, en)
        else:
            playback_key = PlaybackKey.movie(tmdb)
            k = playback_key.serialize()
            n = ev.item_name
            se_display = ""
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        # 写入前先与插件数据对齐，避免本实例的旧内存副本覆盖详情页刚做的删除/清空
        self._sync_pb_from_data()
        with self._pb_lock:
            for r in self._pb:
                if PlaybackKey.parse(r.get("k")) == playback_key:
                    if pct > (r.get("p", 0) or 0):
                        r["p"] = pct
                        r["t"] = ts
                    self._pb_cache = None
                    self.save_data("pb", self._pb)
                    logger.info(f"SC cached: {n} {se_display} {pct:.1f}%")
                    return
            if is_tv:
                # 同一剧同一季只保留季内最靠后的播放缓存；旧集事件不覆盖新集。
                # 折叠粒度必须是「媒体 + 季」：按整部剧折叠会丢掉旧季记录，
                # 导致旧季永远不满足「该季最后一集已看完」而无法清理。
                latest_ep = max(
                    (key.episode or 0 for r in self._pb
                     if (key := PlaybackKey.parse(r.get("k")))
                     and key.kind == PlaybackKind.TV
                     and key.tmdb_id == tmdb and key.season == sn),
                    default=0,
                )
                if latest_ep > en:
                    logger.info(f"SC cached skipped old episode: {n} {se_display}")
                    return
            if is_tv:
                self._pb = [
                    r for r in self._pb
                    if not ((key := PlaybackKey.parse(r.get("k")))
                            and key.kind == PlaybackKind.TV
                            and key.tmdb_id == tmdb and key.season == sn)
                ]
            self._pb.append({"k": k, "n": n, "s": sn, "e": en, "p": pct, "t": ts})
            self._pb_cache = None
        self.save_data("pb", self._pb)
        logger.info(f"SC cached: {n} {se_display} {pct:.1f}%")

    @classmethod
    def _latest_episode_records(cls, records: List[dict]) -> List[dict]:
        """按「媒体 + 季」压缩播放缓存，每季只保留季内集号最大的记录。

        不能按整个媒体折叠：多季剧如果只留下最新一季的记录，旧季的「最后一集
        已看完」判定永远拿不到播放记录，整个旧季就不会被清理（漏删）。
        """
        latest = {}
        movies = []
        for row in records:
            if not isinstance(row, dict):
                continue
            key = PlaybackKey.parse(row.get("k"))
            record = dict(row, p=playback_progress(row.get("p"))) if key else row
            if not key or key.kind != PlaybackKind.TV:
                movies.append(record)
                continue
            season_key = (key.tmdb_id, key.season)
            episode = key.episode or 0
            current = latest.get(season_key)
            if current is None or episode > current[0]:
                latest[season_key] = (episode, record)
            elif episode == current[0]:
                # 同集别名独立合并优先标记，时间和标题跟随进度最高的记录，不跨集继承。
                previous = current[1]
                winner = max((previous, record), key=lambda r: (r["p"], str(r.get("t") or ""),
                                                               r["k"] == key.serialize()))
                if previous.get("prio") or record.get("prio"):
                    winner["prio"] = True
                latest[season_key] = (episode, winner)
        return movies + [item[1] for item in latest.values()]

    # ==================== API ====================

    def get_api(self) -> List[Dict[str, Any]]:
        entries = (
            ("/dry_run", self.api_dry_run, "试运行"), ("/run_now", self.api_run_now, "立即清理"),
            ("/delete_history", self.api_delete_history, "删除历史"), ("/space_info", self.api_space_info, "空间信息"),
            ("/refresh", self.page_refresh, "刷新详情页数据"), ("/dt_tab", self.set_data_tab, "切换详情页页签"),
            ("/notice_clear", self.clear_notice, "关闭详情页提示"), ("/pb_page", self.set_pb_page, "设置播放缓存页码"),
            ("/pb_size", self.set_pb_size, "设置播放缓存每页条数"), ("/pb_sort", self.set_pb_sort, "设置播放缓存排序"),
            ("/pb_filter", self.set_pb_filter, "设置播放缓存筛选"), ("/pb_filter_toggle", self.toggle_pb_filter, "切换已看完筛选"),
            ("/pb_search", self.set_pb_search, "设置播放缓存搜索关键字"),
            ("/pb_mark_watched", self.pb_mark_watched, "将单条播放记录标记为已看"),
            ("/pb_mark_all_watched", self.pb_mark_all_watched, "将所有未看完记录标记为已看"),
            ("/pb_toggle_prio", self.pb_toggle_prio, "切换播放记录优先删除标记"),
            ("/del_pb_item", self.del_pb_item, "删除单条播放缓存"), ("/clear_pb", self.clear_pb, "清除所有播放缓存"),
            ("/dh_filter", self.set_dh_filter, "设置删除记录筛选"), ("/dh_clear", self.clear_delete_history, "清空删除记录"),
            ("/quick_clean", self.quick_clean, "详情页立即清理"), ("/rss_run_once", self.rss_run_once, "立即刷新RSS"),
            ("/rss_ca", self.rss_ca, "清除RSS已处理报文"), ("/rss_wash_clear", self.rss_wash_clear, "清除洗版记录"),
            ("/rename_run_once", self.rename_run_once, "立即执行种子重命名"),
            ("/cache_clear", self.cache_clear, "清空识别缓存"), ("/del_cache_item", self.del_cache_item, "删除单条识别缓存"),
        )
        return [{"path": path, "endpoint": endpoint, "methods": ["GET"], "summary": summary}
                for path, endpoint, summary in entries]

    # ---------- 详情页视图状态 ----------

    def page_refresh(self, apikey: str = ""):
        """刷新详情页：丢弃内部缓存，由前端重新拉取页面数据。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._invalidate_caches()
        return schemas.Response(success=True)

    def set_data_tab(self, tab: str = "", apikey: str = ""):
        """切换详情页页签。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if tab not in [t for t, _ in self._DATA_TABS]:
            return schemas.Response(success=False, message="无效页签")
        self._patch_view(tab=tab, arm=None)
        return schemas.Response(success=True)

    def clear_notice(self, apikey: str = ""):
        """关闭详情页顶部提示，同时取消待确认的危险操作。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._patch_view(notice=None, arm=None)
        return schemas.Response(success=True)

    def set_pb_page(self, page: int = 1, apikey: str = ""):
        """设置播放缓存当前页码。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._patch_view(page=self._to_int(page, 1, 1))
        return schemas.Response(success=True)

    def set_pb_size(self, size: int = 20, apikey: str = ""):
        """设置播放缓存每页条数。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        value = self._to_int(size, self._VIEW_DEFAULTS["size"])
        if value not in self._PB_SIZES:
            value = self._VIEW_DEFAULTS["size"]
        self._patch_view(size=value, page=1)
        return schemas.Response(success=True)

    def set_pb_sort(self, sort_by: str = "time", apikey: str = ""):
        """设置播放缓存排序字段；同字段再次点击切换升降序。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if sort_by not in self._PB_SORTS:
            return schemas.Response(success=False, message="无效排序字段")
        view = self._get_view()
        if view["sort_by"] == sort_by:
            self._patch_view(sort_desc=not view["sort_desc"], page=1)
        else:
            self._patch_view(sort_by=sort_by, sort_desc=True, page=1)
        return schemas.Response(success=True)

    def set_pb_filter(self, mode: str = "all", apikey: str = ""):
        """设置播放缓存筛选：全部 / 已看完 / 未看完 / 优先删除。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if mode not in [f for f, _ in self._PB_FILTERS]:
            return schemas.Response(success=False, message="无效筛选条件")
        self._patch_view(filter=mode, page=1)
        return schemas.Response(success=True)

    def toggle_pb_filter(self, apikey: str = ""):
        """兼容旧入口：在「已看完」与「全部」之间切换。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        view = self._get_view()
        self._patch_view(filter="all" if view["filter"] == "watched" else "watched", page=1)
        return schemas.Response(success=True)

    def set_pb_search(self, q: str = "", apikey: str = ""):
        """设置播放缓存搜索关键字（空串表示清除搜索）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._patch_view(search=(q or "").strip(), page=1)
        return schemas.Response(success=True)

    def set_dh_filter(self, mode: str = "all", apikey: str = ""):
        """设置删除记录筛选：全部 / 已删除 / 失败。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if mode not in [f for f, _ in self._HISTORY_FILTERS]:
            return schemas.Response(success=False, message="无效筛选条件")
        self._patch_view(dh_filter=mode)
        return schemas.Response(success=True)

    # ---------- 播放缓存操作 ----------

    def _sync_pb_from_data(self) -> bool:
        """把内存播放缓存与插件数据对齐，避免不同插件实例互相覆盖。"""
        stored = self.get_data("pb")
        if not isinstance(stored, list):
            return False
        with self._pb_lock:
            if stored != self._pb:
                self._pb = self._latest_episode_records(stored)
                self._pb_cache = None
        return True

    @staticmethod
    def _playback_keys_match(stored: Any, requested: Any) -> bool:
        """按原始键或解析后的媒体身份匹配播放缓存，并保留不透明旧键。"""
        if stored == requested:
            return True
        stored_key = PlaybackKey.parse(stored)
        requested_key = PlaybackKey.parse(requested)
        return bool(stored_key and requested_key and stored_key == requested_key)

    def del_pb_item(self, k: str, apikey: str = ""):
        """删除单条播放缓存记录（不动媒体库文件）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._sync_pb_from_data()
        with self._pb_lock:
            before = len(self._pb)
            self._pb = [r for r in self._pb if not self._playback_keys_match(r.get("k"), k)]
            changed = len(self._pb) != before
            snapshot = list(self._pb)
        if changed:
            self.save_data("pb", snapshot)
            self._pb_cache = None
            logger.info(f"SC 删除单条缓存: {k}")
        return schemas.Response(success=True)

    def clear_pb(self, confirm: Any = None, apikey: str = ""):
        """清除所有播放缓存（需二次确认）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if self._need_confirm("clear_pb", confirm, "再次点击「确认清空缓存」将清除全部播放缓存"):
            return schemas.Response(success=True, message="等待确认")
        with self._pb_lock:
            self._pb = []
        self.save_data("pb", [])
        self._invalidate_caches()
        self._set_notice("已清除全部播放缓存", "success")
        logger.info("SC 播放缓存已清除")
        return schemas.Response(success=True)

    def pb_mark_watched(self, k: str, apikey: str = ""):
        """将单条未看完的播放记录标记为已看（进度置为100%）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._sync_pb_from_data()
        marked = False
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with self._pb_lock:
            for r in self._pb:
                if self._playback_keys_match(r.get("k"), k):
                    r["p"] = 100.0
                    r["t"] = ts
                    marked = True
                    break
            snapshot = list(self._pb)
        if marked:
            self.save_data("pb", snapshot)
            self._pb_cache = None
            logger.info(f"SC 标记已看: {k}")
        return schemas.Response(success=True)

    def pb_toggle_prio(self, k: str, apikey: str = ""):
        """切换单条播放记录的优先删除标记。被标记的资源在空间清理时优先删除。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._sync_pb_from_data()
        new_state = None
        with self._pb_lock:
            for r in self._pb:
                if self._playback_keys_match(r.get("k"), k):
                    new_state = not bool(r.get("prio"))
                    r["prio"] = new_state
                    break
            snapshot = list(self._pb)
        if new_state is not None:
            self.save_data("pb", snapshot)
            self._pb_cache = None
            logger.info(f"SC 优先删除标记 {'开启' if new_state else '取消'}: {k}")
        return schemas.Response(success=True)

    def pb_mark_all_watched(self, apikey: str = ""):
        """将所有未看完的播放记录批量标记为已看（进度置为100%）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        self._sync_pb_from_data()
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        cnt = 0
        with self._pb_lock:
            for r in self._pb:
                if (r.get("p", 0) or 0) < self._watched_threshold:
                    r["p"] = 100.0
                    r["t"] = ts
                    cnt += 1
            snapshot = list(self._pb)
        if cnt:
            self.save_data("pb", snapshot)
            self._pb_cache = None
        self._set_notice(f"已把 {cnt} 条未看完记录标记为已看", "success" if cnt else "info")
        logger.info(f"SC 批量标记已看 {cnt} 条")
        return schemas.Response(success=True)

    # ---------- 删除记录 / 快捷操作 ----------

    def clear_delete_history(self, confirm: Any = None, apikey: str = ""):
        """清空删除记录（需二次确认，只删记录不影响已删除的文件）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if self._need_confirm("clear_history", confirm, "再次点击「确认清空记录」将清空全部删除记录"):
            return schemas.Response(success=True, message="等待确认")
        self.save_data("delete_history", [])
        self._set_notice("已清空删除记录", "success")
        return schemas.Response(success=True)

    def quick_clean(self, confirm: Any = None, apikey: str = ""):
        """详情页立即清理：需二次确认，后台线程执行，避免阻塞请求。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if self._need_confirm("clean", confirm,
                              "再次点击「确认立即清理」将按当前策略删除已看资源（含种子与媒体库文件）"):
            return schemas.Response(success=True, message="等待确认")
        with self._run_lock:
            busy = self._running
        if busy:
            self._set_notice("清理任务正在运行中，稍后刷新查看结果", "warning")
            return schemas.Response(success=True)
        self._start_thread(self._run_now_task, "SC-PageClean")
        self._set_notice("已触发清理任务，稍后点击「刷新数据」查看删除记录", "success")
        return schemas.Response(success=True)

    # ---------- RSS 操作 ----------

    def rss_run_once(self, apikey: str = ""):
        """立即刷新一次 RSS。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if not (self._rss_on and self._rss_sources()):
            self._set_notice("RSS 未启用或未配置链接", "warning")
            return schemas.Response(success=True)
        with self._run_lock:
            busy = self._rss_busy
        if busy:
            self._set_notice("上一轮 RSS 刷新仍在进行，稍后再试", "warning")
            return schemas.Response(success=True)
        self._start_thread(self._rss_run, "SC-PageRss")
        self._set_notice("已触发 RSS 刷新，稍后点击「刷新数据」查看结果", "success")
        return schemas.Response(success=True)

    def rss_ca(self, confirm: Any = None, apikey: str = ""):
        """清除 RSS 已处理报文记录（需二次确认，清除后同一批报文会被重新处理）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if self._need_confirm("clear_seen", confirm,
                              "再次点击「确认清除已处理报文」将清空 RSS 去重记录，旧报文可能被重新下载"):
            return schemas.Response(success=True, message="等待确认")
        with self._rss_lk:
            self._make_rss_state().clear_seen()
        self._rss_save_dedup(save_washed=False)
        self._set_notice("已清除 RSS 已处理报文记录", "success")
        return schemas.Response(success=True)

    def rss_wash_clear(self, confirm: Any = None, apikey: str = ""):
        """清除洗版记录（需二次确认，清除后同一集会被重新洗版下载）。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if self._need_confirm("clear_washed", confirm,
                              "再次点击「确认清除洗版记录」后，已洗版的剧集会被重新下载"):
            return schemas.Response(success=True, message="等待确认")
        with self._rss_lk:
            self._make_rss_state().clear_washed()
        self._rss_save_dedup(save_seen=False)
        self._set_notice("已清除洗版记录", "success")
        return schemas.Response(success=True)

    def rename_run_once(self, apikey: str = ""):
        """立即执行一次种子自动重命名。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        if not self._rename_on:
            self._set_notice("种子自动重命名未启用", "warning")
            return schemas.Response(success=True)
        with self._run_lock:
            busy = self._rename_busy
        if busy:
            self._set_notice("上一轮种子重命名仍在进行，稍后再试", "warning")
            return schemas.Response(success=True)
        self._start_thread(self._rename_run, "SC-PageRename")
        self._set_notice("已触发种子重命名，稍后查看下载器与日志", "success")
        return schemas.Response(success=True)

    _CACHE_STORES = {"success": "api_recognize_success_cache", "negative": "api_recognize_cache"}

    def cache_clear(self, kind: str = "all", apikey: str = ""):
        """清空识别缓存：success 正缓存 / negative 负缓存 / all 全部。"""
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        kind = (kind or "all").strip().lower()
        labels = {"success": "识别成功缓存", "negative": "识别失败缓存", "all": "识别缓存"}
        if kind not in labels:
            return schemas.Response(success=False, message="无效缓存类型")
        with self._api_recognize_cache_lock:
            for category, storage in self._CACHE_STORES.items():
                if kind in (category, "all"):
                    setattr(self, "_" + storage, [])
                    self.save_data(storage, [])
        self._set_notice(f"已清空{labels[kind]}", "success")
        logger.info(f"SC 已清空{labels[kind]}")
        return schemas.Response(success=True)

    def del_cache_item(self, key: str = "", kind: str = "success", apikey: str = ""):
        """删除单条识别缓存：kind=success 正缓存 / negative 负缓存。

        识别缓存按「解析名称」做标题级键，一条脏记录会让同一标题的所有报文
        持续命中错误媒体（例如 LLM 兜底把某番剧误判成另一部剧后写入正缓存）。
        这里提供按 key 精确删除，避免只能整表清空。
        """
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False)
        key = str(key or "").strip()
        kind = (kind or "success").strip().lower()
        if not key:
            return schemas.Response(success=False, message="缺少缓存键")
        if kind not in self._CACHE_STORES:
            return schemas.Response(success=False, message="无效缓存类型")
        storage = self._CACHE_STORES[kind]
        removed = None
        with self._api_recognize_cache_lock:
            kept = []
            for item in getattr(self, "_" + storage):
                if str(item.get("key") or "").strip() == key:
                    removed = removed or item
                else:
                    kept.append(item)
            if removed is not None:
                setattr(self, "_" + storage, kept)
                self.save_data(storage, list(kept))
        label = "识别成功缓存" if kind == "success" else "识别失败缓存"
        if removed is None:
            self._set_notice(f"{label}中未找到「{key}」", "warning")
            return schemas.Response(success=False, message="未找到该缓存条目")
        detail = f"{key} -> TMDB={removed.get('tmdb_id')} 《{removed.get('title') or ''}》" \
            if kind == "success" else key
        self._set_notice(f"已删除{label}：{detail}", "success")
        logger.info(f"SC 删除单条{label}: {detail}")
        return schemas.Response(success=True)

    @staticmethod
    def _normalize_episode_display(name: str, season: int, episode: int) -> str:
        """统一播放记录名称中的季集格式为 S01E06。"""
        if not name:
            return name
        se_display = f"S{season:02d}E{episode:02d}"
        normalized = re.sub(rf"S0*{season}E0*{episode}", se_display, name, count=1, flags=re.IGNORECASE)
        if normalized != name:
            return normalized
        return f"{name} {se_display}"

    @staticmethod
    def _normalize_cached_name(name: str, season: int = 0, episode: int = 0) -> str:
        """统一缓存记录名称中的季集格式为 S01E06。"""
        if not name:
            return name
        if season > 0 and episode > 0:
            se_display = f"S{season:02d}E{episode:02d}"
            normalized = re.sub(rf"S0*{season}E0*{episode}", se_display, name, count=1, flags=re.IGNORECASE)
            return normalized if normalized != name else f"{name} {se_display}"
        return re.sub(r"S(\d{1,2})E(\d{1,2})", lambda m: f"S{int(m.group(1)):02d}E{int(m.group(2)):02d}", name, flags=re.IGNORECASE)

    # ==================== 表单（顶部 Tab 页签切换） ====================

    def get_form(self) -> Tuple[Optional[List[dict]], Dict[str, Any]]:
        dls = []
        try:
            svcs = DownloaderHelper().get_services()
            dls = [{"title": n, "value": n} for n, s in svcs.items() if s.config and s.config.enabled]
        except Exception:
            pass
        # 优先级规则组：供 RSS 下载过滤使用
        groups = []
        try:
            groups = [{"title": g.name, "value": g.name} for g in RuleHelper().get_rule_groups() or []]
        except Exception:
            pass

        def section(text: str, first: bool = False) -> dict:
            cls = "text-caption text-medium-emphasis mb-1" if first else "text-caption text-medium-emphasis mb-1 mt-2"
            return {"component": "div", "props": {"class": cls}, "text": text}

        def control(component: str, model: str, **props) -> dict:
            if "hint" in props:
                props["persistent-hint"] = True
            return {"component": component, "props": {"model": model, **props}}

        def col(component: str, model: str, layout: dict, **props) -> dict:
            return {"component": "VCol", "props": layout, "content": [control(component, model, **props)]}

        def row(*columns: dict) -> dict:
            return {"component": "VRow", "props": {"dense": True}, "content": list(columns)}

        def note(text: str, layout: dict = None, kind: str = "info", alert_class: str = "mb-0") -> dict:
            return {"component": "VCol", "props": layout or {"cols": 12}, "content": [{
                "component": "VAlert", "props": {"type": kind, "variant": "tonal", "density": "compact", "class": alert_class},
                "content": [{"component": "div", "props": {"class": "text-caption"}, "text": text}],
            }]}

        divider = {"component": "VDivider", "props": {"class": "my-3"}}
        clean_form = {"component": "VForm", "content": [
            section("基本设置", True), row(
                col("VSwitch", "enabled", {"cols": 6, "md": 3}, label="启用插件"),
                col("VSwitch", "notify", {"cols": 6, "md": 3}, label="通知"),
                col("VSwitch", "dry_run", {"cols": 6, "md": 3}, label="试运行模式", hint="仅在日志中显示将要删除的资源，不实际删除"),
                col("VSwitch", "run_now", {"cols": 6, "md": 3}, label="立即运行一次")),
            divider, section("清理参数"), row(
                col("VTextField", "min_free_percent", {"cols": 6, "md": 3}, label="删种触发阈值（%）", type="number", min=1, max=99, hint="剩余空间低于此值开始删除"),
                col("VTextField", "target_free_percent", {"cols": 6, "md": 3}, label="目标剩余百分比（%）", type="number", min=1, max=99, hint="配合「按目标百分比删除」使用"),
                col("VTextField", "delete_count", {"cols": 6, "md": 3}, label="单次删除资源数", type="number", min=1, hint="每次检查最多删除的资源数"),
                col("VTextField", "watched_threshold", {"cols": 6, "md": 3}, label="标记已看进度阈值（%）", type="number", min=1, max=100, hint="播放进度达到此值标记为已观看")),
            row(
                col("VCronField", "check_cron", {"cols": 12, "md": 4}, label="执行周期", hint="cron 表达式，如 0 */6 * * * 表示每 6 小时"),
                col("VSelect", "clean_downloader", {"cols": 12, "md": 8}, label="扫描下载器", items=dls, multiple=True, chips=True, clearable=True, hint="删种时扫描的下载器，留空扫描全部")),
            divider, section("删除策略"), row(
                col("VSwitch", "delete_by_target", {"cols": 12, "md": 4}, label="按目标百分比删除", hint="持续删除资源直到剩余空间达到目标百分比"),
                col("VSwitch", "delete_other_versions", {"cols": 12, "md": 4}, label="删除不同版本", hint="关闭后，同片或同集有多个版本且无法确认观看版本时，保留该电影或整季"),
                col("VSwitch", "delete_by_record", {"cols": 12, "md": 4}, label="按媒体整理记录删除", hint="优先删除整理记录中最早入库的已看资源（否则按播放缓存最早看完时间）")),
            row(note("「删除不同版本」：删种时会检索媒体整理记录，把同一集电视剧或同一部电影的其他版本（不同分辨率、编码、字幕组、发布组等）一并删除，包括它们对应的源文件、媒体库文件、下载器种子（含辅种）及整理记录。电视剧按 tmdbid + 季 + 集号匹配，电影按 tmdbid 匹配。")),
        ]}

        rss_form = {"component": "VForm", "content": [
            section("基本设置", True), row(
                col("VSwitch", "rss_on", {"cols": 6, "md": 3}, label="启用"), col("VSwitch", "rss_ntf", {"cols": 6, "md": 3}, label="通知"),
                col("VSwitch", "rss_once", {"cols": 6, "md": 3}, label="立即刷新RSS"),
                col("VSwitch", "rss_wash_mode", {"cols": 6, "md": 3}, label="洗版模式", hint="播放进度低于阈值或无播放缓存时触发洗版，只下载最早发布的版本")),
            divider, section("识别"), row(
                col("VSwitch", "rss_anibt_match", {"cols": 12, "md": 4}, label="AniBT 识别补强", hint="AniBT 源优先用 AniBT 的 torrent-match 解析番剧（含 bgmId 与官方标题）再识别"),
                col("VSwitch", "rss_ai_identify", {"cols": 12, "md": 4}, label="智能助手识别兜底", hint="识别失败、无集号或季号不一致时，交给智能助手（LLM）接管识别"),
                col("VSwitch", "rss_ai_add_words", {"cols": 12, "md": 4}, label="自动添加自定义识别词", hint="智能助手识别成功后写入识别词，下次由 MoviePilot 自行识别")),
            row(note("识别顺序：AniBT 源先用 RSS 链接里的 bgmId 锁定番剧（Bangumi 每季一个条目，等于锁定到哪一季）与 episode 集号，没有再调用 AniBT 识别补强解析番剧，随后按季年份/发布时间把番剧锁定到 TMDB 季集；其他源用 RSS 报文标题识别。全都失败才交给智能助手（每轮最多调用一次）。智能助手使用「设定-智能助手」里配置的模型，识别成功后会按 TMDB ID 校验，并（可选）把识别词写入「设定-自定义识别词」，下次相同命名由 MoviePilot 自行识别，不再消耗智能助手额度。")),
            row(col("VTextField", "rss_ep_gap", {"cols": 12, "md": 4}, label="集号跨度保护阈值（集）", type="number", min=0, max=999, hint="识别集号超过该季已缓最新集数达到此值即视为识别异常，0 表示关闭"), note("集号跨度保护：识别集号比播放缓存中该季最新集数大出阈值时（常见于番剧绝对集号被当成季内集号）视为识别异常，默认直接跳过下载；开启「智能助手识别兜底」时先交给智能助手复核，复核出的季集不再超跨度才继续下载，复核后仍异常则跳过并通知。", {"cols": 12, "md": 8}, "warning", "mb-0 h-100")),
            divider, section("下载参数"), row(
                col("VTextField", "rss_th", {"cols": 6, "md": 3}, label="洗版播放进度阈值（%）", type="number", min=1, max=100),
                col("VTextField", "rss_sz", {"cols": 6, "md": 3}, label="种子大小过滤（GB）", placeholder="1-10"),
                col("VCronField", "rss_cron", {"cols": 12, "md": 3}, label="执行周期"), col("VSelect", "rss_dl", {"cols": 12, "md": 3}, label="下载器", items=dls, clearable=True)),
            row(col("VSelect", "rss_rule_group", {"cols": 12, "md": 4}, label="优先级规则组", items=groups, clearable=True, hint="留空不过滤"),
                col("VTextField", "rss_save_path", {"cols": 12, "md": 5}, label="自定义保存路径", placeholder="留空使用默认路径", hint="支持 <storage>:<path> 格式"),
                col("VSwitch", "rss_proxy_retry", {"cols": 12, "md": 3}, label="优先使用代理", hint="RSS 刷新与种子获取优先走系统代理，失败自动回退直连（需配置系统代理）")),
            divider, section("RSS 源与过滤"), row(col("VTextarea", "rss_urls_anibt", {"cols": 12}, label="AniBT RSS", rows=4, hint="AniBT 番剧/订阅 RSS，一行一个。识别优先使用链接里的 bgmId 与 episode（如 /rss/anime.xml?bgmId=515759）")),
            row(col("VTextarea", "rss_urls", {"cols": 12}, label="其他 RSS", rows=4, hint="其他站点的 RSS，一行一个")),
            row(col("VTextField", "rss_inc", {"cols": 12, "md": 6}, label="包含(正则)", hint="示例：字幕组A|字幕组B；| 表示“或”，不区分大小写"),
                col("VTextField", "rss_exc", {"cols": 12, "md": 6}, label="排除(正则)", hint="示例：合集|繁体|720p；命中即跳过该报文")),
        ]}

        rename_form = {"component": "VForm", "content": [
            section("基本设置", True), row(
                col("VSwitch", "rename_on", {"cols": 6, "md": 3}, label="启用"),
                col("VSwitch", "rss_rename_listen", {"cols": 6, "md": 3}, label="监听RSS下载", hint="开启后 AniBT下载与洗版板块添加种子到下载器时自动触发重命名"),
                col("VSwitch", "rename_listen_native", {"cols": 6, "md": 3}, label="监听本地下载", hint="开启后 MoviePilot 搜索/订阅等添加下载时自动触发重命名（识别结果不写入插件独立缓存）"),
                col("VSwitch", "rename_once", {"cols": 6, "md": 3}, label="立即运行一次"),
                col("VSwitch", "rename_skip_tagged", {"cols": 6, "md": 3}, label="跳过已处理种子", hint="重命名成功后打标签，下次跳过，避免重复识别与改名")),
            divider, section("执行参数"), row(
                col("VCronField", "rename_cron", {"cols": 12, "md": 4}, label="执行周期", hint="cron 表达式，如 0 */12 * * * 表示每 12 小时"),
                col("VSelect", "rename_downloader", {"cols": 12, "md": 5}, label="扫描下载器", items=dls, multiple=True, chips=True, clearable=True, hint="仅 qBittorrent 支持改显示名，留空扫描全部"),
                col("VTextField", "rename_tag", {"cols": 12, "md": 3}, label="已处理标签", placeholder="SC-renamed", hint="重命名后写入下载器的标签")),
            divider, section("重命名模板"), row(col("VTextarea", "rename_format", {"cols": 12}, label="重命名格式", rows=3, hint="Jinja2 模板，可用变量见下方说明")),
            row(note("识别时优先使用插件识别缓存（识别成功正缓存 → 本地识别缓存 → TMDB API），仅修改下载器中种子的显示名称，不会改动磁盘文件与保存路径（当前仅支持 qBittorrent；Transmission 因改名会重命名磁盘文件，暂不处理）。模板变量与主程序整理完全一致（复用主程序命名字典）：title、name、en_name、original_title、year、title_year、season（数字）、season_fmt（S01）、episode（数字）、season_episode（S01E01）、part、customization、edition、videoFormat（分辨率）、resourceType、effect、releaseGroup、videoCodec、audioCodec。识别失败的种子保持原名不变。")),
        ]}

        return [
            {
                "component": "VTabs",
                "props": {"model": "_active_tab", "color": "primary", "grow": True, "class": "mb-4"},
                "content": [
                    {"component": "VTab", "props": {"value": "clean"}, "text": "空间清理"},
                    {"component": "VTab", "props": {"value": "rss"}, "text": "AniBT下载与洗版"},
                    {"component": "VTab", "props": {"value": "rename"}, "text": "种子自动重命名"},
                ],
            },
            {
                "component": "VWindow",
                "props": {"model": "_active_tab"},
                "content": [
                    {"component": "VWindowItem", "props": {"value": "clean"}, "content": [clean_form]},
                    {"component": "VWindowItem", "props": {"value": "rss"}, "content": [rss_form]},
                    {"component": "VWindowItem", "props": {"value": "rename"}, "content": [rename_form]},
                ],
            },
        ], dict(self._config_defaults(), _active_tab="clean", rss_cron="*/30 * * * *", rename_cron="0 */12 * * *")

    # ==================== 详情页 ====================

    _DATA_TABS = (("pb", "播放缓存"), ("history", "删除记录"), ("rss", "RSS 记录"), ("cache", "识别缓存"))
    _PB_SIZES = (10, 20, 50)
    _PB_FILTERS = (("all", "全部"), ("watched", "已看完"), ("unwatched", "未看完"), ("prio", "优先"))
    _PB_SORTS = ("time", "title", "progress", "status")
    _HISTORY_FILTERS = (("all", "全部"), ("deleted", "已删除"), ("failed", "失败"))
    _TABLE_HEIGHT = "26rem"
    _ARM_TTL = 60  # 危险操作二次确认有效期（秒）
    _VIEW_DEFAULTS = {
        "tab": "pb",
        "page": 1,
        "size": 20,
        "sort_by": "time",
        "sort_desc": True,
        "filter": "",
        "search": "",
        "dh_filter": "all",
        "notice": None,
        "arm": None,
    }

    # ---------- 视图状态 ----------

    def _get_view(self) -> dict:
        """读取详情页视图状态。API 与页面渲染可能落在不同插件实例，状态一律存插件数据。"""
        raw = self.get_data("pb_view_state") or {}
        view = dict(self._VIEW_DEFAULTS)
        if isinstance(raw, dict):
            for key in view:
                if key in raw:
                    view[key] = raw[key]
        if view.get("tab") not in [t for t, _ in self._DATA_TABS]:
            view["tab"] = self._DATA_TABS[0][0]
        view["page"] = self._to_int(view.get("page"), 1, 1)
        view["size"] = view["size"] if view.get("size") in self._PB_SIZES else self._VIEW_DEFAULTS["size"]
        if view.get("sort_by") not in self._PB_SORTS:
            view["sort_by"] = "time"
        view["sort_desc"] = bool(view.get("sort_desc", True))
        if view.get("filter") not in [f for f, _ in self._PB_FILTERS]:
            # 从未手动切换过筛选时沿用配置里的默认值
            view["filter"] = "watched" if self._pb_filter_watched else "all"
        if view.get("dh_filter") not in [f for f, _ in self._HISTORY_FILTERS]:
            view["dh_filter"] = "all"
        view["search"] = str(view.get("search") or "").strip()
        return view

    def _patch_view(self, **kwargs) -> dict:
        """更新并持久化详情页视图状态。"""
        view = self._get_view()
        view.update(kwargs)
        self.save_data("pb_view_state", view)
        return view

    def _set_notice(self, text: str, level: str = "info") -> None:
        """在详情页顶部显示一条操作结果提示。"""
        self._patch_view(notice={"type": level, "text": text,
                                 "time": datetime.now().strftime("%H:%M:%S")})

    def _arm_pending(self, view: dict, action: str) -> bool:
        """该危险操作是否处于「等待二次确认」状态。"""
        arm = view.get("arm")
        if not isinstance(arm, dict) or arm.get("action") != action:
            return False
        try:
            return (time.time() - float(arm.get("ts") or 0)) <= self._ARM_TTL
        except (TypeError, ValueError):
            return False

    def _need_confirm(self, action: str, confirm: Any, text: str) -> bool:
        """危险操作二次确认：返回 True 表示本次只置位待确认状态，不执行动作。"""
        if str(confirm or "") == "1":
            self._patch_view(arm=None)
            return False
        self._patch_view(arm={"action": action, "ts": time.time()},
                         notice={"type": "warning", "text": f"{text}（{self._ARM_TTL} 秒内有效）",
                                 "time": datetime.now().strftime("%H:%M:%S")})
        return True

    # ---------- 渲染小工具 ----------

    def _page_api(self, path: str, **params) -> dict:
        """构造详情页点击事件；前端调用插件 API 后会自动重新拉取页面数据。"""
        query = {k: v for k, v in params.items() if v is not None}
        query["apikey"] = settings.API_TOKEN
        return {"click": {"api": f"plugin/{self.__class__.__name__}/{path}", "method": "get", "params": query}}

    @staticmethod
    def _fmt_gb(size_gb: Any) -> str:
        """按体积自动选择 GB / TB 单位。"""
        try:
            value = float(size_gb)
        except (TypeError, ValueError):
            return "-"
        return f"{value / 1024:.2f} TB" if value >= 1024 else f"{value:.1f} GB"

    @staticmethod
    def _next_run_text(cron: str) -> str:
        """按 cron 表达式计算下一次执行时间，供详情页显示。"""
        cron = (cron or "").strip()
        if not cron:
            return "未设置"
        try:
            trigger = CronTrigger.from_crontab(cron, timezone=settings.TZ)
            nxt = trigger.get_next_fire_time(None, datetime.now(trigger.timezone))
            return nxt.strftime("%m-%d %H:%M") if nxt else "未知"
        except Exception:
            return "表达式无效"

    @staticmethod
    def _chip(text: str, color: str = "default", icon: Optional[str] = None, variant: str = "tonal") -> dict:
        props = {"size": "small", "variant": variant, "color": color}
        if icon:
            props["prepend-icon"] = icon
        return {"component": "VChip", "props": props, "text": text}

    def _btn(self, text: str, path: str, color: str = "default", icon: Optional[str] = None,
             variant: str = "tonal", disabled: bool = False, **params) -> dict:
        props = {"size": "small", "variant": variant, "color": color, "class": "text-none"}
        if icon:
            props["prepend-icon"] = icon
        if disabled:
            props["disabled"] = True
        return {"component": "VBtn", "props": props, "text": text, "events": self._page_api(path, **params)}

    def _danger_btn(self, view: dict, action: str, path: str, text: str, icon: str) -> dict:
        """危险操作按钮：首次点击进入待确认状态，再次点击才真正执行。"""
        if self._arm_pending(view, action):
            return self._btn(f"确认{text}", path, "error", "mdi-alert-circle", variant="flat", confirm=1)
        return self._btn(text, path, "error", icon)

    # 图标按钮：详情页渲染器总会给组件传入默认插槽，Vuetify 的 VBtn 只在「没有默认插槽」
    # 时才渲染 icon 属性，独立 VIcon 节点也会把插槽里的空文本当成图标名，两者都会渲染成空白。
    # 唯一可靠的方式是用 VBtn 自己生成的 prepend-icon（内部 VIcon 不带插槽），
    # 再用内联样式压掉 min-width/padding，避免图标按钮撑开表格列。
    _ICON_BTN_STYLE = "min-width: 0; padding: 0 5px;"

    def _icon_btn(self, icon: str, title: str, path: str, color: str = "default",
                  disabled: bool = False, **params) -> dict:
        props = {"size": "small", "variant": "text", "color": color, "title": title,
                 "prepend-icon": icon, "class": "text-none", "style": self._ICON_BTN_STYLE}
        if disabled:
            props["disabled"] = True
        return {"component": "VBtn", "props": props, "events": self._page_api(path, **params)}

    def _icon_link(self, icon: str, title: str, href: str) -> dict:
        """图标外链按钮（新窗口打开，不触发插件 API）。"""
        return {"component": "VBtn",
                "props": {"size": "small", "variant": "text", "title": title, "prepend-icon": icon,
                          "class": "text-none", "style": self._ICON_BTN_STYLE,
                          "href": href, "target": "_blank"}}

    @staticmethod
    def _caption(text: str, cls: str = "") -> dict:
        return {"component": "div", "props": {"class": ("text-caption text-medium-emphasis " + cls).strip()},
                "text": text}

    @staticmethod
    def _tile(label: str, value: str, sub: str = "", color: str = "") -> dict:
        """概览小卡片。"""
        value_cls = "text-subtitle-1 font-weight-bold"
        if color:
            value_cls += f" text-{color}"
        content = [{"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": label},
                   {"component": "div", "props": {"class": value_cls}, "text": value}]
        if sub:
            content.append({"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": sub})
        return {"component": "VCol", "props": {"cols": 6, "md": 3},
                "content": [{"component": "VCard", "props": {"variant": "tonal", "class": "pa-2 h-100"},
                             "content": content}]}

    def _table(self, headers: List[dict], items: List[dict], empty: str) -> dict:
        """只读表格。

        详情页渲染器总会传入默认插槽，VDataTable 的表体会被这个空插槽顶掉，
        因此这里统一用 VDataTableVirtual（内部走 wrapper 插槽），并保留表头排序。
        """
        props = {"headers": headers, "items": items, "density": "compact", "fixed-header": True,
                 "hover": True, "class": "text-body-2", "no-data-text": empty}
        if len(items) > 10:
            props["height"] = self._TABLE_HEIGHT
        return {"component": "VDataTableVirtual", "props": props}

    # ---------- 数据源 ----------

    def _page_pb_items(self) -> List[dict]:
        """详情页播放缓存数据源：以插件数据为准，避免渲染到过期的内存副本。"""
        stored = self.get_data("pb")
        raw = stored if isinstance(stored, list) else self._get_playback_pb()
        items = []
        for record in raw or []:
            if not isinstance(record, dict):
                continue
            progress = playback_progress(record.get("p"))
            playback_key = PlaybackKey.parse(record.get("k"))
            if playback_key and playback_key.kind == PlaybackKind.TV:
                season, episode = playback_key.season or 0, playback_key.episode or 0
            elif playback_key:
                season = episode = 0
            else:
                season = self._to_int(record.get("s"), 0, 0)
                episode = self._to_int(record.get("e"), 0, 0)
            name = self._normalize_cached_name(str(record.get("n") or ""), season, episode)
            title = re.sub(r"\s+S\d{2}E\d{2}\s*.*$", "", name).strip() or name
            key = str(record.get("k") or "")
            tmdb_id = str(playback_key.tmdb_id) if playback_key else ""
            is_episode = bool((playback_key and playback_key.kind == PlaybackKind.TV)
                              or (not playback_key and season > 0 and episode > 0))
            episode_label = (playback_key.label if playback_key and is_episode else
                             f"S{season:02d}E{episode:02d}" if is_episode else
                             playback_key.label if playback_key else "未知")
            if is_episode and (not season or not episode):
                label = playback_key.label
                name = self._normalize_cached_name(name, season, episode) if season and episode else f"{name} {label}"
                title = re.sub(r"\s+S\d{2}E\d{2}\s*.*$", "", name).strip() or name
            items.append({
                "k": key,
                "title": title,
                "se": episode_label,
                "is_movie": not is_episode,
                "tmdb_id": tmdb_id if tmdb_id.isdigit() else "",
                "progress": progress,
                "watched": progress >= self._watched_threshold,
                "time": str(record.get("t") or ""),
                "prio": bool(record.get("prio")),
            })
        return items

    def _page_history_items(self) -> List[dict]:
        """删除记录，最新的排在前面。"""
        items = []
        for record in self._get_delete_history() or []:
            if not isinstance(record, dict):
                continue
            items.append({"time": str(record.get("time") or ""),
                          "title": str(record.get("title") or ""),
                          "action": str(record.get("action") or "")})
        items.reverse()
        return items

    @staticmethod
    def _page_titles(pb_items: List[dict], success_cache: List[dict]) -> Dict[str, str]:
        """tmdbid -> 标题，用于把洗版记录里的纯 ID 显示成可读标题。"""
        titles: Dict[str, str] = {}
        for item in success_cache or []:
            tmdb_id = str(item.get("tmdb_id") or "")
            title = str(item.get("title") or "").strip()
            if tmdb_id and title:
                titles[tmdb_id] = title
        for item in pb_items or []:
            if item.get("tmdb_id") and item.get("title"):
                titles.setdefault(item["tmdb_id"], item["title"])
        return titles

    def _page_washed_items(self, titles: Dict[str, str]) -> List[dict]:
        """洗版记录，最新的排在前面。

        标题优先用洗版记录里缓存的媒体标题（AniBT 等识别链路不写识别缓存也能显示），
        旧记录没有标题时再回退到播放缓存/识别成功缓存里的同名 TMDB 条目。
        """
        items = []
        records = self._load_rss_washed(self.get_data("rss_washed"))
        for key, cached_title in reversed(list(records.items())):
            parsed = PlaybackKey.parse(key)
            tmdb_id = str(parsed.tmdb_id) if parsed else key.partition(":")[0]
            se = parsed.label if parsed else key.partition(":")[2]
            items.append({"title": (cached_title or "").strip()
                                   or titles.get(tmdb_id) or f"TMDB {tmdb_id}",
                          "se": se or "-",
                          "tmdb": tmdb_id})
        return items

    # ---------- 页面 ----------

    def get_page(self) -> Optional[List[dict]]:
        view = self._get_view()
        pb_items = self._page_pb_items()
        history = self._page_history_items()
        success_cache = self._load_api_recognize_success_cache()
        negative_cache = self._load_api_recognize_cache()
        washed = self._page_washed_items(self._page_titles(pb_items, success_cache))
        seen_count = len(self.get_data("rss_seen") or [])
        counts = {"pb": len(pb_items), "history": len(history), "rss": len(washed),
                  "cache": len(success_cache) + len(negative_cache)}

        if view["tab"] == "history":
            body = self._page_tab_history(view, history)
        elif view["tab"] == "rss":
            body = self._page_tab_rss(view, washed, seen_count)
        elif view["tab"] == "cache":
            body = self._page_tab_cache(view, success_cache, negative_cache)
        else:
            body = self._page_tab_pb(view, pb_items)

        cards = []
        notice = self._page_notice(view)
        if notice:
            cards.append(notice)
        cards.append(self._page_overview(view))
        cards.append({"component": "VCard", "props": {"variant": "flat", "class": "mt-2"},
                      "content": [self._page_tabs(view, counts),
                                  {"component": "VDivider"},
                                  {"component": "VCardText", "props": {"class": "pa-0"}, "content": body}]})
        return cards

    def _page_notice(self, view: dict) -> Optional[dict]:
        """顶部操作结果提示。"""
        notice = view.get("notice")
        if not isinstance(notice, dict) or not notice.get("text"):
            return None
        level = notice.get("type") if notice.get("type") in ("success", "info", "warning", "error") else "info"
        stamp = str(notice.get("time") or "")
        return {"component": "VAlert",
                "props": {"type": level, "variant": "tonal", "density": "compact", "class": "mb-2"},
                "content": [{"component": "div",
                             "props": {"class": "d-flex align-center justify-space-between ga-2"},
                             "content": [
                                 {"component": "div",
                                  "props": {"class": "text-body-2", "style": "white-space: pre-wrap;"},
                                  "text": f"{stamp} {notice.get('text')}".strip()},
                                 {"component": "VBtn",
                                  "props": {"variant": "text", "size": "x-small", "class": "text-none"},
                                  "text": "关闭", "events": self._page_api("notice_clear")},
                             ]}]}

    def _page_overview(self, view: dict) -> dict:
        """顶部概览：空间水位 + 运行状态 + 快捷操作。"""
        content: List[dict] = []
        space = self._get_space_info()
        if space:
            free_pct = space["free_percent"]
            color = ("error" if free_pct < self._min_free_percent
                     else "warning" if free_pct < self._target_free_percent else "success")
            content.append({"component": "div",
                            "props": {"class": "d-flex flex-wrap align-center justify-space-between ga-2 mb-2"},
                            "content": [
                                {"component": "div", "content": [
                                    self._caption("磁盘剩余空间"),
                                    {"component": "div", "props": {"class": "d-flex align-baseline ga-2"}, "content": [
                                        {"component": "span", "props": {"class": "text-h5 font-weight-bold"},
                                         "text": self._fmt_gb(space["free_gb"])},
                                        self._caption(f"/ 总计 {self._fmt_gb(space['total_gb'])}"
                                                      f" · 已用 {self._fmt_gb(space['used_gb'])}"),
                                    ]},
                                ]},
                                {"component": "div", "props": {"class": "d-flex flex-wrap align-center ga-2"}, "content": [
                                    self._chip(f"剩余 {free_pct:.1f}%", color=color, variant="flat"),
                                    self._chip(f"触发 {self._min_free_percent}%"),
                                    self._chip(f"目标 {self._target_free_percent}%"),
                                ]},
                            ]})
            content.append({"component": "VProgressLinear",
                            "props": {"modelValue": max(0.0, min(100.0, 100 - free_pct)), "color": color,
                                      "height": 10, "rounded": True, "class": "mb-3"}})
        else:
            content.append({"component": "VAlert",
                            "props": {"type": "warning", "variant": "tonal", "density": "compact", "class": "mb-3"},
                            "text": "无法获取磁盘空间信息，请检查媒体库目录配置"})

        clean_next = self._next_run_text(self._check_cron) if self._enabled else "已停用"
        rss_next = self._next_run_text(self._rss_cron) if self._rss_on else "已停用"
        status_chips = [
            self._chip(f"清理 {'启用' if self._enabled else '停用'} · 下次 {clean_next}",
                       color="success" if self._enabled else "default", icon="mdi-broom"),
            self._chip(f"RSS {'启用' if self._rss_on else '停用'} · 下次 {rss_next}",
                       color="primary" if self._rss_on else "default", icon="mdi-rss"),
            self._chip(f"{'洗版模式' if self._rss_wash_mode else '普通模式'}"
                       f"{' · AniBT补强' if self._rss_anibt_match else ''}"
                       f"{' · 智能助手' if self._rss_ai_identify else ''}", icon="mdi-magnify-scan"),
            self._chip(f"扫描下载器 {'、'.join(self._clean_downloader) if self._clean_downloader else '全部'}",
                       icon="mdi-harddisk"),
            self._chip(f"单次删除 {self._delete_count} 个 · 已看阈值 {self._watched_threshold}%", icon="mdi-tune"),
        ]
        if self._delete_by_target:
            status_chips.append(self._chip(f"删至剩余 {self._target_free_percent}%", color="info",
                                           icon="mdi-target"))
        if self._dry_run:
            status_chips.append(self._chip("试运行模式（不实际删除）", color="warning", icon="mdi-flask-outline"))
        content.append({"component": "div", "props": {"class": "d-flex flex-wrap ga-2"}, "content": status_chips})
        content.append({"component": "VDivider", "props": {"class": "my-3"}})
        content.append({"component": "div", "props": {"class": "d-flex flex-wrap align-center ga-2"}, "content": [
            self._btn("刷新数据", "refresh", icon="mdi-refresh"),
            self._danger_btn(view, "clean", "quick_clean", "立即清理", "mdi-delete-sweep"),
            self._btn("刷新RSS", "rss_run_once", color="primary", icon="mdi-rss",
                      disabled=not (self._rss_on and bool(self._rss_sources()))),
            self._btn("种子重命名", "rename_run_once", color="primary", icon="mdi-rename-box",
                      disabled=not self._rename_on),
        ]})
        content.append(self._caption("播放进度依赖媒体服务器 Webhook，配置方法见 "
                                     "github.com/cudamin/MoviePilot-Plugins", cls="mt-3"))
        return {"component": "VCard", "props": {"variant": "flat"},
                "content": [{"component": "VCardText", "props": {"class": "pa-4"}, "content": content}]}

    def _page_tabs(self, view: dict, counts: Dict[str, int]) -> dict:
        tabs = []
        for key, label in self._DATA_TABS:
            count = counts.get(key) or 0
            tabs.append({"component": "VTab", "props": {"value": key, "class": "text-none"},
                         "text": f"{label} {count}" if count else label,
                         "events": self._page_api("dt_tab", tab=key)})
        return {"component": "VTabs",
                "props": {"modelValue": view["tab"], "color": "primary", "density": "comfortable", "grow": True},
                "content": tabs}

    # ---------- 播放缓存 ----------

    def _page_tab_pb(self, view: dict, records: List[dict]) -> List[dict]:
        watched_total = sum(1 for r in records if r["watched"])
        prio_total = sum(1 for r in records if r["prio"])
        counts = {"all": len(records), "watched": watched_total,
                  "unwatched": len(records) - watched_total, "prio": prio_total}

        mode = view["filter"]
        items = list(records)
        if mode == "watched":
            items = [r for r in items if r["watched"]]
        elif mode == "unwatched":
            items = [r for r in items if not r["watched"]]
        elif mode == "prio":
            items = [r for r in items if r["prio"]]
        search = view["search"]
        if search:
            keyword = search.lower()
            items = [r for r in items
                     if keyword in r["title"].lower() or keyword in r["se"].lower()]

        sort_by, desc = view["sort_by"], view["sort_desc"]
        if sort_by == "title":
            items.sort(key=lambda x: x["title"], reverse=desc)
        elif sort_by == "progress":
            items.sort(key=lambda x: x["progress"], reverse=desc)
        elif sort_by == "status":
            items.sort(key=lambda x: (x["watched"], x["title"]), reverse=desc)
        else:
            items.sort(key=lambda x: x["time"], reverse=desc)

        size = view["size"]
        total_pages = max(1, (len(items) + size - 1) // size)
        page = min(max(1, view["page"]), total_pages)
        page_items = items[(page - 1) * size: page * size]

        # 工具栏：筛选 / 每页条数 / 搜索 / 批量操作
        filter_chips = []
        for key, label in self._PB_FILTERS:
            active = mode == key
            filter_chips.append({"component": "VChip",
                                 "props": {"size": "small", "variant": "flat" if active else "tonal",
                                           "color": "primary" if active else "default"},
                                 "text": f"{label} {counts.get(key, 0)}",
                                 "events": self._page_api("pb_filter", mode=key)})
        size_chips = [self._caption("每页", cls="mr-1")]
        for value in self._PB_SIZES:
            active = size == value
            size_chips.append({"component": "VChip",
                               "props": {"size": "small", "variant": "flat" if active else "text",
                                         "color": "primary" if active else "default"},
                               "text": str(value),
                               "events": self._page_api("pb_size", size=value)})
        toolbar = [
            {"component": "div", "props": {"class": "d-flex flex-wrap align-center ga-2 px-3 pt-3"}, "content": [
                {"component": "div", "props": {"class": "d-flex flex-wrap align-center ga-2"}, "content": filter_chips},
                {"component": "div", "props": {"style": "flex: 1 1 auto;"}},
                {"component": "div", "props": {"class": "d-flex align-center ga-1"}, "content": size_chips},
            ]},
            {"component": "div", "props": {"class": "d-flex flex-wrap align-center ga-2 px-3 py-2"}, "content": [
                {"component": "div", "props": {"style": "flex: 1 1 220px; min-width: 180px;"},
                 "html": self._page_search_html(search)},
                {"component": "VBtn", "props": {"id": "sc-pb-refresh", "style": "display:none;",
                                                "variant": "text", "size": "x-small"},
                 "text": "刷新", "events": self._page_api("refresh")},
                self._btn("全部标记已看", "pb_mark_all_watched", color="success", icon="mdi-check-all",
                          disabled=(len(records) - watched_total) <= 0),
                self._danger_btn(view, "clear_pb", "clear_pb", "清空缓存", "mdi-delete-outline"),
            ]},
        ]

        def head(field: str, label: str, style: str) -> dict:
            active = view["sort_by"] == field
            arrow = (" ↓" if desc else " ↑") if active else ""
            return {"component": "VBtn",
                    "props": {"variant": "text", "size": "x-small",
                              "color": "primary" if active else "default",
                              "class": "px-1 text-none font-weight-medium",
                              "style": f"{style} justify-content: flex-start; letter-spacing: 0; font-size: inherit;"},
                    "text": label + arrow, "events": self._page_api("pb_sort", sort_by=field)}

        rows = [{"component": "div",
                 "props": {"class": "d-flex align-center px-3 py-1 text-caption text-medium-emphasis border-b"},
                 "content": [
                     head("title", "标题", "flex: 1 1 auto; min-width: 0;"),
                     {"component": "div", "props": {"style": "width: 84px;"}, "text": "季集"},
                     head("progress", "进度", "width: 120px;"),
                     head("status", "状态", "width: 78px;"),
                     head("time", "时间", "width: 110px;"),
                     {"component": "div", "props": {"style": "width: 150px;"}, "text": "操作"},
                 ]}]
        for item in page_items:
            rows.append(self._page_pb_row(item))
        if not page_items:
            rows.append({"component": "div",
                         "props": {"class": "pa-8 text-center text-body-2 text-medium-emphasis"},
                         "text": "没有符合条件的播放缓存" if records else
                                 "暂无播放缓存，媒体服务器上报播放进度后会自动出现"})

        summary = f"筛选后 {len(items)} 条 / 全部 {len(records)} 条"
        if search:
            summary += f" · 搜索「{search}」"
        pager = [
            self._icon_btn("mdi-page-first", "首页", "pb_page", disabled=page <= 1, page=1),
            self._icon_btn("mdi-chevron-left", "上一页", "pb_page", disabled=page <= 1,
                           page=max(1, page - 1)),
            {"component": "VChip", "props": {"size": "small", "variant": "tonal"}, "text": f"{page}/{total_pages}"},
            self._icon_btn("mdi-chevron-right", "下一页", "pb_page", disabled=page >= total_pages,
                           page=min(total_pages, page + 1)),
            self._icon_btn("mdi-page-last", "末页", "pb_page", disabled=page >= total_pages,
                           page=total_pages),
        ]
        footer = {"component": "div",
                  "props": {"class": "d-flex flex-wrap align-center justify-space-between ga-2 px-3 py-2 border-t"},
                  "content": [self._caption(summary),
                              {"component": "div", "props": {"class": "d-flex align-center ga-1"}, "content": pager}]}
        return toolbar + [{"component": "div", "content": rows}, footer]

    def _page_pb_row(self, item: dict) -> dict:
        """单条播放缓存行：标题 / 季集 / 进度 / 状态 / 时间 / 操作。"""
        progress = item["progress"]
        bar_color = "success" if item["watched"] else "primary" if progress > 0 else "grey"
        title_content = []
        if item["prio"]:
            title_content.append({"component": "span",
                                  "props": {"class": "text-warning mr-1", "title": "已标记优先删除"},
                                  "text": "★"})
        title_content.append({"component": "span", "props": {"class": "text-truncate"}, "text": item["title"]})
        ops = [
            self._icon_btn("mdi-check-circle-outline", "标记为已看", "pb_mark_watched",
                           color="success", disabled=item["watched"], k=item["k"]),
            self._icon_btn("mdi-star" if item["prio"] else "mdi-star-outline",
                           "取消优先删除" if item["prio"] else "标记优先删除", "pb_toggle_prio",
                           color="warning" if item["prio"] else "default", k=item["k"]),
            self._icon_btn("mdi-close-circle-outline", "删除这条播放缓存", "del_pb_item",
                           color="error", k=item["k"]),
        ]
        if item["tmdb_id"]:
            media_path = "movie" if item["is_movie"] else "tv"
            ops.append(self._icon_link("mdi-open-in-new", "在 TMDB 中查看",
                                       f"https://www.themoviedb.org/{media_path}/{item['tmdb_id']}"))
        stamp = item["time"]
        return {"component": "div", "props": {"class": "d-flex align-center px-3 py-1 border-t text-body-2"}, "content": [
            {"component": "div",
             "props": {"class": "d-flex align-center", "title": item["title"],
                       "style": "flex: 1 1 auto; min-width: 0; overflow: hidden;"},
             "content": title_content},
            {"component": "div", "props": {"style": "width: 84px;", "class": "text-caption"}, "text": item["se"]},
            {"component": "div", "props": {"style": "width: 120px;", "class": "d-flex align-center ga-2 pr-2"},
             "content": [
                 {"component": "VProgressLinear",
                  "props": {"modelValue": max(0.0, min(100.0, progress)), "color": bar_color, "height": 6,
                            "rounded": True, "style": "min-width: 40px;"}},
                 {"component": "span", "props": {"class": "text-caption text-medium-emphasis"},
                  "text": f"{progress:.0f}%"},
             ]},
            {"component": "div", "props": {"style": "width: 78px;"}, "content": [
                {"component": "VChip",
                 "props": {"size": "x-small", "variant": "tonal", "color": "success" if item["watched"] else "default"},
                 "text": "已看完" if item["watched"] else "未看完"}]},
            {"component": "div",
             "props": {"style": "width: 110px;", "class": "text-caption text-medium-emphasis", "title": stamp},
             "text": stamp[5:16] if len(stamp) >= 16 else stamp},
            {"component": "div", "props": {"style": "width: 150px;", "class": "d-flex align-center"}, "content": ops},
        ]}

    def _page_search_html(self, search: str) -> str:
        """搜索框：详情页事件只支持静态参数，输入值先提交到搜索 API，再触发隐藏按钮刷新页面。"""
        escaped = (search or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")
        token = settings.API_TOKEN
        plugin_id = self.__class__.__name__
        submit_js = (
            "var i=document.getElementById('sc-pb-q');"
            f"fetch('/api/v1/plugin/{plugin_id}/pb_search?q='+encodeURIComponent(i?i.value:'')+'&apikey={token}')"
            ".finally(function(){var b=document.getElementById('sc-pb-refresh');if(b){b.click();}});"
        )
        clear_js = (
            "var i=document.getElementById('sc-pb-q');if(i){i.value='';}"
            f"fetch('/api/v1/plugin/{plugin_id}/pb_search?q=&apikey={token}')"
            ".finally(function(){var b=document.getElementById('sc-pb-refresh');if(b){b.click();}});"
        )
        return (
            '<div style="display:flex;align-items:center;gap:8px;width:100%;">'
            f'<input id="sc-pb-q" type="text" placeholder="搜索标题或季集，回车确认" value="{escaped}" '
            'style="flex:1 1 auto;min-width:100px;padding:5px 10px;border:1px solid rgba(128,128,128,.45);'
            'border-radius:6px;font-size:12px;background:transparent;color:inherit;outline:none;" '
            f'onkeydown="if(event.key===\'Enter\'){{event.preventDefault();{submit_js}}}">'
            '<button type="button" style="padding:5px 14px;border-radius:6px;font-size:12px;border:none;cursor:pointer;'
            'background:rgb(var(--v-theme-primary));color:#fff;white-space:nowrap;" '
            f'onclick="{submit_js}">搜索</button>'
            '<button type="button" style="padding:5px 12px;border-radius:6px;font-size:12px;cursor:pointer;'
            'border:1px solid rgba(128,128,128,.45);background:transparent;color:inherit;white-space:nowrap;" '
            f'onclick="{clear_js}">清除</button>'
            '</div>'
        )

    # ---------- 删除记录 ----------

    def _page_tab_history(self, view: dict, history: List[dict]) -> List[dict]:
        failed_total = sum(1 for h in history if "失败" in h["action"])
        counts = {"all": len(history), "deleted": len(history) - failed_total, "failed": failed_total}
        mode = view["dh_filter"]
        if mode == "deleted":
            items = [h for h in history if "失败" not in h["action"]]
        elif mode == "failed":
            items = [h for h in history if "失败" in h["action"]]
        else:
            items = list(history)

        chips = []
        for key, label in self._HISTORY_FILTERS:
            active = mode == key
            chips.append({"component": "VChip",
                          "props": {"size": "small", "variant": "flat" if active else "tonal",
                                    "color": "primary" if active else "default"},
                          "text": f"{label} {counts.get(key, 0)}",
                          "events": self._page_api("dh_filter", mode=key)})
        latest = history[0]["time"] if history else "-"
        toolbar = {"component": "div",
                   "props": {"class": "d-flex flex-wrap align-center ga-2 px-3 py-3"},
                   "content": [
                       {"component": "div", "props": {"class": "d-flex flex-wrap align-center ga-2"}, "content": chips},
                       {"component": "div", "props": {"style": "flex: 1 1 auto;"}},
                       self._caption(f"最近 {latest} · 最多保留 {self._HISTORY_MAX} 条 · 试运行不写入记录", cls="mr-2"),
                       self._danger_btn(view, "clear_history", "dh_clear", "清空记录", "mdi-notification-clear-all"),
                   ]}
        headers = [{"title": "时间", "key": "time", "width": 170},
                   {"title": "标题", "key": "title"},
                   {"title": "动作", "key": "action", "width": 150}]
        return [toolbar, {"component": "VDivider"},
                self._table(headers, items, "暂无删除记录")]

    # ---------- RSS 记录 ----------

    def _page_tab_rss(self, view: dict, washed: List[dict], seen_count: int) -> List[dict]:
        tiles = [
            self._tile("已处理报文", str(seen_count), f"上限 {self._rss_seen_max} 条"),
            self._tile("已洗版集数", str(len(washed)), f"上限 {self._rss_washed_max} 条"),
            self._tile("执行周期", self._rss_cron or "未设置",
                       f"下次 {self._next_run_text(self._rss_cron)}" if self._rss_on else "未启用"),
            self._tile("下载器", self._rss_dl or "默认",
                       f"规则组 {self._rss_rule_group or '不过滤'}"),
        ]
        sources = self._rss_sources()
        anibt_count = len([1 for _url, flag in sources if flag])
        other_count = len(sources) - anibt_count
        info_chips = [
            self._chip(f"AniBT RSS {anibt_count} 个", icon="mdi-link-variant"),
            self._chip(f"其他 RSS {other_count} 个", icon="mdi-link-variant"),
            self._chip(f"保存路径 {self._rss_save_path or '默认'}", icon="mdi-folder-outline"),
            self._chip(f"体积过滤 {self._rss_sz or '不限'} GB", icon="mdi-scale"),
            self._chip(f"洗版阈值 {self._rss_th}%", icon="mdi-percent-outline"),
        ]
        if self._rss_ep_gap > 0:
            info_chips.append(self._chip(f"集号跨度保护 ≥{self._rss_ep_gap} 集", icon="mdi-skip-forward"))
        if self._rss_anibt_match:
            info_chips.append(self._chip("AniBT 识别补强", color="info", icon="mdi-magnify-scan"))
        if self._rss_ai_identify:
            info_chips.append(self._chip("智能助手兜底（每轮 1 次）", color="info",
                                         icon="mdi-robot-outline"))
        toolbar = {"component": "div",
                   "props": {"class": "d-flex flex-wrap align-center ga-2 px-3 py-2"},
                   "content": [
                       self._btn("立即刷新RSS", "rss_run_once", color="primary", icon="mdi-rss",
                                 disabled=not (self._rss_on and bool(sources))),
                       self._danger_btn(view, "clear_seen", "rss_ca", "清除已处理报文", "mdi-broom"),
                       self._danger_btn(view, "clear_washed", "rss_wash_clear", "清除洗版记录",
                                        "mdi-playlist-remove"),
                   ]}
        headers = [{"title": "媒体", "key": "title"},
                   {"title": "季集", "key": "se", "width": 110},
                   {"title": "TMDB ID", "key": "tmdb", "width": 120}]
        return [
            {"component": "VRow", "props": {"dense": True, "class": "ma-0 pa-2"}, "content": tiles},
            {"component": "div", "props": {"class": "d-flex flex-wrap ga-2 px-3 pb-2"}, "content": info_chips},
            toolbar,
            {"component": "VDivider"},
            {"component": "div", "props": {"class": "px-3 pt-2"},
             "content": [self._caption("洗版记录：已按「一集一个槽位」下载过的剧集，清除后同一集会被重新洗版下载")]},
            self._table(headers, washed, "暂无洗版记录"),
        ]

    # ---------- 识别缓存 ----------

    def _page_cache_row(self, cells: List[dict], key: str, kind: str, tip: str) -> dict:
        """单条识别缓存行：各列 + 行内删除按钮。

        缓存表不能用 VDataTableVirtual 渲染操作列（渲染器只透传 props，无法注入
        单元格插槽），因此与播放缓存一致，用自定义 div 行承载行内图标按钮。
        """
        content = list(cells)
        content.append({"component": "div",
                        "props": {"style": "width: 56px;", "class": "d-flex align-center justify-end"},
                        "content": [self._icon_btn("mdi-close-circle-outline", tip, "del_cache_item",
                                                   color="error", key=key, kind=kind)]})
        return {"component": "div",
                "props": {"class": "d-flex align-center px-3 py-1 border-t text-body-2"},
                "content": content}

    @staticmethod
    def _page_cache_cell(text: str, style: str, title: str = "") -> dict:
        props = {"style": style, "class": "text-truncate"}
        if title:
            props["title"] = title
        return {"component": "div", "props": props, "text": text}

    def _cache_table(self, kind: str, entries: list, limit: int) -> list:
        success = kind == "success"
        label = "识别成功缓存" if success else "识别失败缓存"
        flex = f"flex: 1 1 {140 if success else 200}px; min-width: 0;"
        columns = [("解析名称", "key", flex), ("标题", "title", flex) if success else ("原始名称", "name", flex)]
        if success:
            columns.extend([("年份", "year", "width: 70px;"), ("类型", "media_type", "width: 80px;"),
                            ("TMDB ID", "tmdb_id", "width: 100px;")])
        header = [self._page_cache_cell(title, style) for title, _, style in columns]
        header.append(self._page_cache_cell("操作", "width: 56px; text-align: right;"))
        rows = [{"component": "div", "content": header,
                 "props": {"class": "d-flex align-center px-3 py-1 text-caption text-medium-emphasis border-b"}}]
        for item in reversed(entries):
            cells = []
            for _, field, style in columns:
                value = str(item.get(field) or "")
                if not value and field in ("year", "media_type"):
                    value = "-"
                cells.append(self._page_cache_cell(value, style, value if style == flex else ""))
            rows.append(self._page_cache_row(cells, str(item.get("key") or ""), kind, f"删除这条{label}"))
        if not entries:
            rows.append({"component": "div", "text": f"暂无{label}",
                         "props": {"class": "pa-6 text-center text-body-2 text-medium-emphasis"}})
        toolbar = [
            {"component": "div", "props": {"class": "text-subtitle-2 font-weight-bold"}, "text": label},
            self._chip(f"{len(entries)} / {limit}", color="success" if success else "warning"),
            {"component": "div", "props": {"style": "flex: 1 1 auto;"}},
            self._btn("清空", "cache_clear", color="error", icon="mdi-delete-outline", kind=kind),
        ]
        classes = f"d-flex flex-wrap align-center ga-2 px-3 pt-{3 if success else 2} pb-2"
        return [{"component": "div", "props": {"class": classes}, "content": toolbar},
                {"component": "div", "content": rows}]

    def _page_tab_cache(self, view: dict, success_cache: List[dict], negative_cache: List[dict]) -> List[dict]:
        return [
            *self._cache_table("success", success_cache or [], self._api_recognize_success_cache_max),
            {"component": "VDivider", "props": {"class": "my-2"}},
            *self._cache_table("negative", negative_cache or [], self._api_recognize_cache_max),
            {"component": "div", "props": {"class": "pa-3"}, "content": [
                {"component": "VAlert", "props": {"type": "info", "variant": "tonal", "density": "compact"},
                 "content": [self._caption("识别顺序：MoviePilot 本地缓存 → 识别成功缓存 → 识别失败缓存（命中则跳过）→ "
                                           "TMDB API → AniBT 识别 → 智能助手（每轮最多 1 次）。"
                                           "识别错误时可直接删除对应单条缓存，让该标题重新识别；"
                                           "新增自定义识别词后建议清空识别失败缓存。")]},
            ]},
        ]

    # ==================== 缓存管理 ====================

    def _invalidate_caches(self) -> None:
        self._cached_space_info = None
        self._cached_space_time = 0
        self._all_torrents_cache = None
        self._all_torrents_cache_time = 0
        self._pb_cache = None
        self._pb_cache_time = 0

    def _get_cached_space_info(self) -> Optional[Dict[str, float]]:
        now = time.time()
        if self._cached_space_info is not None and now - self._cached_space_time < self._space_cache_ttl:
            return self._cached_space_info
        info = self._get_space_info()
        if info:
            self._cached_space_info = info
            self._cached_space_time = now
        return info

    @staticmethod
    def _native_torrent(service, name: str, torrent) -> RawTorrent:
        """用宿主的下载器路径映射还原存储路径，保留原始哈希供实际请求使用。"""
        if service.type.lower() == "transmission":
            torrent_hash = torrent.hashString
            title = (torrent.name or "").strip()
            size = torrent.total_size
            directory, content = torrent.download_dir, None
        else:
            torrent_hash = torrent.get("hash")
            title = (torrent.get("name") or "").strip()
            size = torrent.get("total_size") or torrent.get("size")
            directory, content = torrent.get("save_path"), torrent.get("content_path")
        if not CleaningPlanner.hash_key(torrent_hash):
            raise DeletionPlanError("下载器任务缺少哈希")
        if not content and directory and title:
            content = Path(directory) / title

        def mapped(value):
            if not value:
                return ""
            path = service.module.normalize_return_path(Path(value), name)
            if not path:
                raise DeletionPlanError("无法还原下载器路径")
            return str(path)

        return RawTorrent(torrent_hash, title, int(size or 0), mapped(directory), mapped(content), name)

    def _list_raw_torrents(self, downloaders: Optional[List[str]] = None) -> List[RawTorrent]:
        """所有启用实例均参与归属检查。清理范围只限制删除，不能遮蔽冲突。"""
        selected = self._clean_downloader if downloaders is None else downloaders
        try:
            helper = DownloaderHelper()
            services = helper.get_services()
            if not services or not set(selected or []) <= services.keys() or set(helper.get_configs()) != set(services):
                raise DeletionPlanError("下载器未全部就绪")
            result = []
            for name, service in services.items():
                if service.type.lower() not in ("qbittorrent", "transmission", "rtorrent"):
                    raise DeletionPlanError("无法核实下载器的原生任务列表")
                if not service.instance or service.instance.is_inactive():
                    raise DeletionPlanError("下载器未连接")
                torrents, err = service.instance.get_torrents()
                # qbittorrentapi 返回的 TorrentInfoList 基于 UserList。
                if err or not isinstance(torrents, Sequence) or isinstance(torrents, (str, bytes, bytearray)):
                    raise DeletionPlanError("下载器返回的任务列表不完整")
                result.extend(self._native_torrent(service, name, t) for t in torrents)
            return result
        except DeletionPlanError:
            raise
        except Exception as exc:
            raise DeletionPlanError("无法读取下载器的完整原生快照") from exc

    def _get_cached_torrents(self, chain: ChainBase) -> List[Any]:
        now = time.time()
        if self._all_torrents_cache is not None and now - self._all_torrents_cache_time < self._torrents_cache_ttl:
            return self._all_torrents_cache
        start = time.time()
        all_t = self._list_raw_torrents(self._clean_downloader)
        logger.info(f"SC 已获取下载器种子 {len(all_t)} 个（原生接口，耗时 {time.time() - start:.1f}s）")
        self._all_torrents_cache = all_t
        self._all_torrents_cache_time = now
        return all_t

    def _fresh_torrent_index(self, chain: ChainBase, downloaders: list[str]) -> dict:
        """删除前重新读取完整种子集合；无法完整读取时拒绝建立可执行计划。

        本索引只供本次删除单元的预检与删种步骤共用，不复用列表缓存；预览仍可以使用
        缓存快照，但它不会授权之后的真实删除。
        """
        torrents = self._list_raw_torrents(downloaders)
        if torrents is None:
            raise DeletionPlanError("无法确认下载器任务快照")
        return CleaningPlanner.build_torrent_index(torrents)

    def _start_thread(self, target, name: str, *args,
                      stop_event: threading.Event | None = None, **kwargs) -> threading.Thread:
        """登记任务所属代际；停止或过期回调返回已取消线程，不执行任务。"""
        event = stop_event if stop_event is not None else self._stop_event
        lock, threads = self._thread_lock, self._threads

        def _runner():
            """只执行仍然活动的代际，并从原登记容器移除完成的任务。"""
            try:
                if event.is_set() or event is not self._stop_event:
                    return
                target(*args, **kwargs)
            finally:
                with lock:
                    threads.discard(threading.current_thread())

        thread = threading.Thread(target=_runner, daemon=True, name=name)
        with lock:
            threads.add(thread)
            # 登记与启动不可被 stop_service 的线程快照分开。
            thread.start()
        return thread

    def stop_service(self) -> bool:
        """停止调度与后台任务；仍有任务无法收敛时返回 False。"""
        with self._thread_lock:
            self._stop_event.set()
        deadline = time.monotonic() + self._stop_wait_seconds
        if self._scheduler_event:
            self._scheduler_event.set()
        if self._scheduler_thread and self._scheduler_thread.is_alive():
            self._scheduler_thread.join(timeout=min(3, max(0, deadline - time.monotonic())))
        scheduler_alive = bool(self._scheduler_thread and self._scheduler_thread.is_alive())
        if not scheduler_alive:
            self._scheduler_thread = None
            self._scheduler_event = None
        self._shutdown(self._rss_s)
        self._rss_s = None
        self._shutdown(self._rename_s)
        self._rename_s = None
        while True:
            with self._thread_lock:
                alive = [t for t in self._threads if t.is_alive()]
            with self._run_lock:
                busy = self._running or self._rss_busy or self._rename_busy
            remaining = deadline - time.monotonic()
            if (not alive and not busy) or remaining <= 0:
                break
            if alive:
                for thread in alive:
                    if thread is not threading.current_thread():
                        thread.join(timeout=max(0, deadline - time.monotonic()))
            else:
                time.sleep(min(0.05, remaining))
        self._invalidate_caches()
        if alive or busy or scheduler_alive:
            names = ", ".join(t.name for t in alive) or "在途调度任务"
            logger.warning("SC 停止服务时仍有后台任务未退出: " + names)
            return False
        return True

    @staticmethod
    def _shutdown(scheduler):
        if scheduler:
            with suppress(Exception):
                scheduler.shutdown(wait=False)

    # ==================== 空间清理调度 ====================

    def _start_scheduler(self) -> None:
        if self._scheduler_thread and self._scheduler_thread.is_alive():
            return
        event = threading.Event()
        self._scheduler_event = event
        self._scheduler_thread = threading.Thread(target=self._scheduler_loop, args=(event,), daemon=True,
                                                 name="SC-Scheduler")
        self._scheduler_thread.start()

    def _scheduler_loop(self, event: threading.Event) -> None:
        from apscheduler.schedulers.background import BackgroundScheduler
        scheduler = BackgroundScheduler(timezone=settings.TZ)
        cron = (self._check_cron or "").strip() or "0 */6 * * *"
        try:
            self._register_job(scheduler, cron, "0 */6 * * *", self._check_and_clean, "SC-CleanScheduled", "SC")
            # 用本地 event 等待，避免 stop_service 把 _scheduler_event 置 None 后空指针
            event.wait()
        except Exception as e:
            logger.error(f"SC 定时任务启动失败: {str(e)}")
        finally:
            self._shutdown(scheduler)

    def _run_now_task(self) -> None:
        logger.info("SC 开始立即清理...")
        try:
            self._check_and_clean()
            logger.info("SC 立即清理完成")
        except Exception as e:
            logger.error(f"SC 立即清理失败: {str(e)}")

    # ==================== 空间清理核心 ====================

    def _get_chain(self) -> ChainBase:
        if not self._chain:
            self._chain = ChainBase()
        return self._chain

    def _get_playback_pb(self) -> List[Dict[str, Any]]:
        now = time.time()
        if self._pb_cache is not None and now - self._pb_cache_time < self._pb_cache_ttl:
            return self._pb_cache
        with self._pb_lock:
            pb_copy = list(self._pb)
        self._pb_cache = pb_copy
        self._pb_cache_time = now
        return pb_copy

    def _configured_dirs(self) -> List[Path]:
        """读取系统「目录配置」中的下载目录与媒体库目录。

        MoviePilot V2 只有 SystemConfigKey.Directories 一个键，每项内含
        download_path / library_path；早期实现读的 DownloadDirectories /
        LibraryDirectories 并不存在，会让所有目录保护逻辑静默失效。
        """
        dirs: List[Path] = []
        for item in (self.systemconfig.get("Directories") or []):
            if not isinstance(item, dict):
                continue
            for key, storage in (("download_path", "storage"), ("library_path", "library_storage")):
                if (item.get(storage) or "local") != "local":
                    continue
                path = str(item.get(key) or "").strip()
                if path:
                    p = Path(path)
                    if p not in dirs:
                        dirs.append(p)
        return dirs

    def _planner_configured_dirs(self) -> List[Path]:
        """在未装配宿主目录服务的兼容调用中按无配置目录处理。"""
        try:
            return self._configured_dirs()
        except Exception:
            return []

    def _get_space_info(self) -> Optional[Dict[str, float]]:
        try:
            all_dirs = self._configured_dirs()
            if not all_dirs or any(not path.is_dir() for path in all_dirs):
                # 没有配置目录时不能回退到容器配置卷：那会把配置卷的剩余空间当成
                # 媒体盘空间，配置卷紧张时误删资源、宽裕时媒体盘满了也不清理。
                logger.warning("SC 未读取到下载/媒体库目录配置，无法获取磁盘空间，跳过清理")
                return None
            total_space, free_space = SystemUtils.space_usage(all_dirs)
            if not 0 <= free_space <= total_space or total_space <= 0:
                return None
            free_percent = (free_space / total_space) * 100
            return {"total_gb": total_space / (1024 ** 3), "free_gb": free_space / (1024 ** 3),
                    "used_gb": (total_space - free_space) / (1024 ** 3), "free_percent": free_percent}
        except Exception as e:
            logger.error(f"获取磁盘空间失败: {str(e)}")
            return None

    @staticmethod
    def _space_free_percent(space_info: Optional[Dict[str, float]]) -> Optional[float]:
        """零剩余空间有效，缺失、越界和非数值读数都不能用来触发清理。"""
        value = (space_info or {}).get("free_percent")
        return value if type(value) in (int, float) and 0 <= value <= 100 else None

    def _check_and_clean(self) -> None:
        stop_event = self._stop_event
        # 定时任务与「立即运行」可能并发触发，用锁保证「检查+置位」原子，避免双跑
        with self._run_lock:
            if self._running:
                logger.info("SC 上一轮清理仍在进行，跳过本次触发")
                return
            self._running = True
        try:
            if stop_event.is_set():
                logger.info("SC 已收到停止信号，跳过本次清理")
                return
            si = self._get_cached_space_info()
            free_pct = self._space_free_percent(si)
            if stop_event.is_set() or free_pct is None:
                return
            if free_pct >= self._min_free_percent:
                logger.info(f"空间充足 {free_pct:.1f}% >= {self._min_free_percent}%，跳过")
                return
            self._clean_resources(si)
        finally:
            with self._run_lock:
                self._running = False
            self._invalidate_caches()

    def _snapshot_run_options(self) -> dict:
        """快照一轮清理使用的配置，防止运行中保存配置改变删除策略。"""
        return {
            "dry_run": bool(self._dry_run),
            "delete_count": int(self._delete_count),
            "delete_by_target": bool(self._delete_by_target),
            "delete_other_versions": bool(self._delete_other_versions),
            "notify": bool(self._notify),
            "unit_delete_interval": float(self._unit_delete_interval),
            "stop_event": self._stop_event,
            "clean_downloader": list(self._clean_downloader),
            "refresh_torrent_index": False,
        }

    def _clean_resources(self, space_info: Dict[str, float]) -> None:
        opts = self._snapshot_run_options()
        # 预览使用候选收集时的轻量快照；实际删除单元每次都在任何副作用前重新读取。
        opts["refresh_torrent_index"] = not opts["dry_run"]
        stop_event = opts["stop_event"]
        if stop_event.is_set():
            return
        # 先与插件数据对齐：详情页的删除/清空可能由另一个插件实例写库，
        # 调度线程若沿用旧的内存播放缓存会按已删除的记录继续删资源。
        self._sync_pb_from_data()
        if not opts["dry_run"]:
            self._prune_orphan_pb()
        if stop_event.is_set():
            return
        chain = self._get_chain()
        dc = 0
        failed = 0
        # 试运行不会真正释放空间，若按目标百分比删除会遍历全部单元，因此仍按单次数量限制
        md = opts["delete_count"] if (not opts["delete_by_target"] or opts["dry_run"]) else 0
        fr = ""
        # 删除单元的收集与排序逻辑与详情页「试运行」预览共用，保证预览顺序与真实清理一致
        delete_units = self._collect_delete_units(downloaders=opts["clean_downloader"],
                                                  delete_other_versions=opts["delete_other_versions"])
        if not delete_units:
            return

        # 试运行可以复用列表，实际执行逐单元核验下载器和可用空间。
        try:
            torrent_index = (None if opts["refresh_torrent_index"] else
                             self._build_torrent_index(self._get_cached_torrents(chain)))
        except DeletionPlanError as exc:
            logger.warning(f"SC 试运行中止: {exc}")
            return
        for unit in delete_units:
            if stop_event.is_set():
                logger.info("SC 收到停止信号，结束本轮清理")
                fr = "stopped"
                break
            if md and dc >= md:
                fr = "limit"
                break
            # 完全删除上一个资源后强制刷新空间信息，再检查是否达到目标，避免缓存旧值导致多删
            self._cached_space_info = None
            cs = space_info if opts["dry_run"] else self._get_cached_space_info()
            if stop_event.is_set():
                fr = "stopped"
                break
            # 试运行不会真正释放空间，跳过空间达标判断，否则首轮就会误判为已达标
            if not opts["dry_run"]:
                free_pct = self._space_free_percent(cs)
                if free_pct is None:
                    logger.warning("SC 无法确认当前剩余空间，停止本轮清理")
                    fr = "space_unknown"
                    break
                threshold = self._target_free_percent if opts["delete_by_target"] else self._min_free_percent
                if free_pct >= threshold:
                    logger.info(f"SC 剩余空间 {free_pct:.1f}% 已达阈值 {threshold}%，停止清理")
                    fr = "space_ok"
                    break
            # 完整删除一个资源（种子+文件+记录），删除完成后立即使空间缓存失效，
            # 下一次循环重新查询真实剩余空间，达标即停，否则继续删除下一个
            if self._delete_unit(unit, chain, cs, torrent_index, options=opts):
                dc += 1
            else:
                failed += 1
            self._cached_space_info = None
            # 单元之间稍作停顿，把删种/删文件/清目录带来的瞬时占用摊平
            if not opts["dry_run"] and opts["unit_delete_interval"] > 0:
                stop_event.wait(opts["unit_delete_interval"])
        reason = {"limit": "达到单次删除数量上限", "space_ok": "空间已达标", "space_unknown": "空间查询失败",
                  "stopped": "收到停止信号"}.get(fr, "已处理全部候选资源")
        logger.info(f"SC 清理完成，成功 {dc} 个资源，失败或跳过 {failed} 个（{reason}）")

    def _dry_run_preview(self, limit: int = 10) -> dict:
        """试运行预览：按真实清理顺序列出将被删除的资源，全程只读、不删除任何东西。

        与定时清理共用 _collect_delete_units，因此预览结果就是真实清理会处理的资源；
        与空间阈值无关，空间充足时同样给出候选列表，方便随时确认删除顺序是否符合预期。
        """
        space = self._get_space_info() or {}
        free_pct = self._space_free_percent(space)
        opts = self._snapshot_run_options()
        downloaders = opts["clean_downloader"]
        units = self._collect_delete_units(log_skipped=False, downloaders=downloaders,
                                           delete_other_versions=opts["delete_other_versions"])
        items: List[dict] = []
        total = 0
        if units:
            chain = self._get_chain()
            try:
                torrent_index = self._build_torrent_index(self._get_cached_torrents(chain))
            except DeletionPlanError as exc:
                logger.warning(f"SC 试运行中止: {exc}")
                units = []
            for unit in units:
                try:
                    plan = self._deletion_plan(
                        unit, torrent_index, downloaders,
                        delete_other_versions=opts["delete_other_versions"],
                    )
                except (DeletionPlanError, OSError, RuntimeError) as exc:
                    logger.info(f"SC 试运行跳过 {unit['display']}: {exc}")
                    continue
                total += 1
                if total > max(1, limit):
                    continue
                items.append({
                    "title": unit.get("display") or "未知",
                    "records": len(plan.records),
                    "others": len(plan.other_versions),
                    "torrents": len(plan.torrents),
                    "prio": bool(unit.get("prio")),
                    "time": str((unit.get("lib_time") if self._delete_by_record else unit.get("sort_time")) or ""),
                })
        return {
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "free_percent": free_pct,
            "free_gb": space.get("free_gb"),
            "threshold": self._min_free_percent,
            "target": self._target_free_percent,
            "delete_by_target": self._delete_by_target,
            "delete_count": self._delete_count,
            "sort_by": "整理记录最早入库时间" if self._delete_by_record else "播放缓存最早标记时间",
            "needs_cleanup": bool(free_pct is not None and free_pct < self._min_free_percent),
            "space_unknown": free_pct is None,
            "total": total,
            "items": items,
        }

    @staticmethod
    def _tmdbid_of(identity) -> Optional[int]:
        """从带 media_source/media_id 的媒体身份对象解析 TMDB ID。

        MoviePilot v3 起不再使用 tmdbid 字段：TMDB 媒体身份统一为
        media_source='themoviedb' + 数字字符串 media_id 成对存储（整理记录与
        MetaInfo 同理）。非 TMDB 来源（如豆瓣）或身份缺失时返回 None。
        """
        media_id = getattr(identity, "media_id", None)
        if not media_id:
            return None
        source = getattr(identity, "media_source", None)
        source_value = getattr(source, "value", source)
        if str(source_value or "").strip().lower() != "themoviedb":
            return None
        try:
            return int(str(media_id).strip())
        except (TypeError, ValueError):
            return None

    def _record_in_clean_scope(self, record: Any, downloaders: list[str] | None = None) -> bool:
        """将整理记录范围判定委托给清理计划 module。"""
        selected = self._clean_downloader if downloaders is None else downloaders
        return CleaningPlanner.record_in_scope(record, selected)

    @staticmethod
    def _storage_references(records) -> dict[str, str]:
        """对含远端路径的单元冻结一次宿主账号映射，避免核对与删除解析到不同账号。"""
        if not any(key[0] != "local" for row in records for side in ("src", "dest")
                   if (key := CleaningPlanner.record_path_key(row, side))):
            return {}
        try:
            return StorageHelper.get_storage_references().copy()
        except Exception as exc:
            raise DeletionPlanError("无法核对远端存储引用") from exc

    def _file_reference_ids(self, records, storage_ids=None) -> dict:
        """只索引候选文件，包括成功和失败的整理记录，不限下载器。"""
        records = list(records)
        file_ids = CleaningPlanner.index_file_references(records, [])
        if not file_ids:
            return {}
        if storage_ids is None:
            storage_ids = self._storage_references(records)
        from app.db import ScopedSession
        with closing(ScopedSession()) as sess:
            # 路径可能只存在于文件项 JSON，且本地路径需规范化。只分批读取必要列。
            references = sess.query(
                TransferHistory.id, TransferHistory.src, TransferHistory.src_storage, TransferHistory.src_fileitem,
                TransferHistory.dest, TransferHistory.dest_storage, TransferHistory.dest_fileitem,
            ).yield_per(500)
            return CleaningPlanner.index_file_references(records, references, storage_ids)

    def _protected_source_paths(self, records: list[dict], references: dict | None = None) -> set:
        """返回仍被删除单元外记录引用的路径；查询失败由调用方按安全原则阻止删除。"""
        if references is None:
            references = self._file_reference_ids(records)
        return CleaningPlanner.protected_paths(records, references)

    def _deletion_plan(self, unit: dict, index: dict, downloaders: list[str],
                       references: dict | None = None,
                       storage_ids: dict | None = None,
                       delete_other_versions: bool | None = None) -> Any:
        """为预览或实际执行构造同一份安全计划，不执行副作用。"""
        allow_other_versions = (self._delete_other_versions if delete_other_versions is None
                                else delete_other_versions)
        records = unit.get("records") or []
        other_versions = (self._find_other_version_records(records, downloaders=downloaders)
                          if allow_other_versions else [])
        all_records = [*records, *other_versions]
        if references is None:
            references = self._file_reference_ids(all_records, storage_ids)
        return CleaningPlanner.plan_unit(
            unit=unit,
            other_versions=other_versions,
            references=references,
            index=index,
            downloaders=downloaders,
            configured_dirs=self._planner_configured_dirs(),
        )

    @staticmethod
    def _record_snapshot(row, tmdbid: int) -> dict:
        """在关闭会话前固定删除所需的字段，预览、主版本和其他版本使用相同的路径信息。"""
        record = {
            "id": row.id, "title": row.title or "未知", "type": row.type or "",
            "seasons": row.seasons or "", "episodes": row.episodes or "",
            "src": row.src or "", "dest": row.dest or "", "tmdbid": tmdbid,
            "download_hash": row.download_hash or "", "downloader": row.downloader or "",
            "src_storage": getattr(row, "src_storage", None) or "local",
            "dest_storage": getattr(row, "dest_storage", None) or "local",
            "src_fileitem": row.src_fileitem or {}, "dest_fileitem": row.dest_fileitem or {},
            "mode": getattr(row, "mode", None) or "", "date": str(getattr(row, "date", None) or ""),
            "task_id": getattr(row, "transfer_task_id", None),
            "revision": getattr(row, "transfer_settlement_revision", None),
        }
        # 指纹保留原始整理事实。移动后旧源地址可能已被其他下载重新使用，
        # 不参与路径反查、文件删除或父目录清理。
        facts = (record, getattr(row, "origin", None), getattr(row, "registration", None))
        record["identity"] = hashlib.sha256(json.dumps(facts, sort_keys=True).encode()).hexdigest()
        if record["mode"] == "move":
            record.update(src="", src_fileitem={})
        return record

    def _verify_candidate(self, unit: dict, opts: dict) -> None:
        """重新判定观看、版本与归属。即便主键和路径相同，重新结算的记录也必须跳过。"""
        expected = {r["id"]: r["identity"] for r in unit["records"]}
        with self._tmdb_records([unit["tmdbid"]]) as rows:
            records = [self._record_snapshot(row, unit["tmdbid"]) for row in rows]
        if not self._sync_pb_from_data():
            raise DeletionPlanError("无法读取最新观看记录")
        with self._pb_lock:
            playback = list(self._pb)
        current, _ = CleaningPlanner.candidates(
            records, playback, threshold=self._watched_threshold, downloaders=opts["clean_downloader"],
            delete_other_versions=opts["delete_other_versions"], by_record=self._delete_by_record)
        if not any({r["id"]: r["identity"] for r in candidate["records"] if not r["task_id"]} == expected
                   and len(candidate["records"]) == len(expected) for candidate in current):
            raise DeletionPlanError("观看依据、整理身份或版本已变化")

    @staticmethod
    def _local_files(record: dict) -> dict:
        """记录两侧本地文件身份。只处理当前单元，避免对整库逐条访问磁盘。"""
        files = {}
        for side in ("src", "dest"):
            raw = record.get(f"{side}_fileitem") or {}
            storage = raw.get("storage") or record.get(f"{side}_storage") or "local"
            value = raw.get("path") or record.get(side)
            if not value or storage != "local":
                continue
            try:
                info = Path(value).lstat()
            except FileNotFoundError:
                continue
            files[side] = [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]
        return files

    @classmethod
    def _check_local_files(cls, record: dict, expected: dict) -> None:
        # 允许上次已经删掉一侧的情况，拒绝同路径出现新文件。
        if any(expected.get(side) != value for side, value in cls._local_files(record).items()):
            raise DeletionPlanError("本地文件身份已变化")

    def _resume_unit(self, unit: dict, index: dict) -> dict:
        """只对已确认移除且完整快照中已不存在的任务恢复文件清理。"""
        receipts = self.get_data("cleanup_receipts") or {}
        records = []
        for rec in unit["records"]:
            receipt = receipts.get(str(rec["id"]))
            if receipt and receipt["identity"] == rec["identity"]:
                self._check_local_files(rec, receipt["files"])
                if (CleaningPlanner.hash_key(rec["download_hash"]) in index["by_hash"] or
                        self._collect_record_torrent_hashes([dict(rec, download_hash="")], index)):
                    raise DeletionPlanError("中断后出现新的关联下载任务")
                rec = dict(rec, download_hash="", resume_remote=receipt.get("remote", {}))
            records.append(rec)
        return dict(unit, records=records, hash=next((r["download_hash"] for r in records if r["download_hash"]), ""))

    _REMOTE_FIELDS = ("drive_id", "fileid", "parent_fileid", "size", "modify_time", "modify_time_ns")

    @classmethod
    def _remote_fingerprint(cls, item) -> str | None:
        """只保存身份摘要，不将远端文件项的 URL、提取码等写入凭据。"""
        if item is None:
            return None
        fields = [item.type, item.path, *(getattr(item, name) for name in cls._REMOTE_FIELDS)]
        return hashlib.sha256(json.dumps(fields).encode()).hexdigest()

    def _record_removed_tasks(self, records: list[dict], removed: set[str], local_files: dict,
                              remote_files: dict, storage_ids: dict) -> None:
        """记录确实完成的任务，指纹绑定本次整理，停止后也能安全续删。"""
        updates = {}
        for row in records:
            if CleaningPlanner.hash_key(row["download_hash"]) not in removed:
                continue
            remote = {}
            for side in ("src", "dest"):
                key = (row["id"], side)
                if key in remote_files:
                    storage, _ = CleaningPlanner.record_path_key(row, side)
                    remote[side] = [storage_ids.get(storage, storage), self._remote_fingerprint(remote_files[key])]
            updates[str(row["id"])] = {"identity": row["identity"], "files": local_files[row["id"]], "remote": remote}
        if updates:
            receipts = self.get_data("cleanup_receipts") or {}
            receipts.update(updates)
            self.save_data("cleanup_receipts", receipts)

    def _commit_records(self, ds, records: list[dict]) -> None:
        """短事务核对并删除成功历史，保留宿主正在管理的失败任务映射。"""
        if ds.get_bind().dialect.name == "sqlite":
            # SQLite 忽略 FOR UPDATE，在读回核对前先取得写事务。此处还没有执行过查询。
            ds.connection().exec_driver_sql("BEGIN IMMEDIATE")
        for rec in records:
            row = ds.query(TransferHistory).filter(TransferHistory.id == rec["id"]).with_for_update().first()
            if not row or not row.status or row.transfer_task_id or self._tmdbid_of(row) != rec["tmdbid"]:
                raise DeletionPlanError("整理记录已被替换，保留当前记录")
            current = self._record_snapshot(row, rec["tmdbid"])
            if rec.get("identity") and rec["identity"] != current["identity"]:
                raise DeletionPlanError("整理记录已重新结算，保留当前记录")
            ds.delete(row)
        ds.commit()

    @staticmethod
    @contextmanager
    def _tmdb_records(tmdbids):
        """仅查询整理成功的 TMDB 记录，在调用方完成读取后关闭会话。"""
        from app.db import ScopedSession
        with closing(ScopedSession()) as sess:
            yield sess.query(TransferHistory).filter(
                TransferHistory.media_source == "themoviedb",
                TransferHistory.media_id.in_([str(t) for t in tmdbids]),
                TransferHistory.status.is_(True),
            ).all()

    def _collect_delete_units(self, log_skipped: bool = True,
                              downloaders: list[str] | None = None,
                              delete_other_versions: bool | None = None) -> list[dict]:
        """由清理领域模型统一判定观看范围、版本歧义与删除单元顺序。"""
        from sqlalchemy import asc
        from app.db import ScopedSession

        if delete_other_versions is None:
            delete_other_versions = self._delete_other_versions
        if downloaders is None:
            downloaders = self._clean_downloader
        playback = self._get_playback_pb()
        if not playback:
            return []
        with closing(ScopedSession()) as sess:
            records = []
            query = sess.query(TransferHistory).filter(
                TransferHistory.status.is_(True)
            ).order_by(asc(TransferHistory.id)).yield_per(500)
            for row in query:
                tmdbid = self._tmdbid_of(row)
                if not tmdbid:
                    continue
                records.append(self._record_snapshot(row, tmdbid))
            units, skipped = CleaningPlanner.candidates(
                records, playback, threshold=self._watched_threshold,
                downloaders=list(downloaders or []), delete_other_versions=delete_other_versions,
                by_record=self._delete_by_record,
            )
            if skipped and log_skipped:
                skipped.sort(key=lambda item: item[0])
                logger.info(f"SC 以下 {len(skipped)} 个电视剧季不满足删除条件，已跳过：")
                for start in range(0, len(skipped), 5):
                    logger.info("SC   - " + " ｜ ".join(reason for _, reason in skipped[start:start + 5]))
            if not units:
                logger.info("SC 未发现满足条件的资源（已看完且在转移历史中）")
                return []
            logger.info(f"SC 共 {len(units)} 个删除单元满足条件，按优先标记与时间排序")
            return units

    @staticmethod
    def _matches_remote_path(storage: str, expected: str, actual: str) -> bool:
        """只兼容 Windows rclone 严格查询拼出的反斜杠父目录和正斜杠文件名。"""
        if actual == expected:
            return True
        if os.sep != "\\" or not expected.startswith("/") or "\\" in expected:
            return False
        if any(part in ("", ".", "..") for part in expected[1:].split("/")):
            return False
        parent, _, name = expected.rpartition("/")
        return (actual == (parent or "/").replace("/", "\\") + "/" + name
                and StorageHelper().get_storage_type(storage) == "rclone")

    @classmethod
    def _verified_remote_fileitem(cls, expected: schemas.FileItem, storage_chain,
                                  references: dict[str, str]) -> schemas.FileItem | None:
        """查询和删除都绑定同一实例。只有严格查询明确返回空值时才按已不存在处理。"""
        storage = references.get(expected.storage, expected.storage)
        if not storage or storage == "local" or not expected.path:
            raise DeletionPlanError("无法确认远端存储身份或路径")
        current = storage_chain.get_file_item_strict(storage, Path(expected.path))
        if current is None:
            return None
        if (not current.storage or references.get(current.storage, current.storage) != storage
                or not cls._matches_remote_path(storage, expected.path, current.path)):
            raise DeletionPlanError("远端存储实例或文件路径已变化")
        if current.type not in ("file", "dir") or (expected.type and current.type != expected.type):
            raise DeletionPlanError("远端文件类型无法确认或已变化")
        for field in cls._REMOTE_FIELDS:
            value = getattr(expected, field)
            if value not in (None, "") and value != getattr(current, field):
                raise DeletionPlanError(f"远端文件身份字段 {field} 缺失或已变化")
        # 目录探测和精确删除也必须使用稳定 ID，不把旧别名重新交给宿主解析。
        current = current.model_copy(update={"storage": storage, "path": expected.path})
        if current.type == "dir" and (expected.type != "dir" or storage_chain.is_bluray_folder(current) is not True):
            raise DeletionPlanError("无法确认远端目录属于单个蓝光资源")
        return current

    def _preflight_remote_files(self, records: list[dict], storage_chain, *,
                                references: dict[str, str] | None = None,
                                previous: dict | None = None) -> tuple[dict, dict]:
        """先查完整单元，删种后再与首次实际看到的文件核对，避免误删后来出现的同名文件。"""
        checked = {}
        for record in records:
            for side in ("src", "dest"):
                raw = record.get(f"{side}_fileitem") or {}
                column = record.get(f"{side}_storage")
                storage = raw.get("storage") or column or "local"
                path = raw.get("path") or record.get(side)
                if not path or (storage == "local" and column in (None, "", "local")):
                    continue
                if references is None:
                    references = self._storage_references(records)
                if column and references.get(column, column) != references.get(storage, storage):
                    raise DeletionPlanError("整理记录和文件项的存储实例不一致")
                if record.get(side) and record[side] != path:
                    raise DeletionPlanError("整理记录和文件项的远端路径不一致")
                key = (record["id"], side)
                expected = schemas.FileItem(**{**raw, "storage": storage, "path": path})
                if previous is not None and previous[key] is not None:
                    expected = previous[key]
                current = self._verified_remote_fileitem(expected, storage_chain, references)
                if "resume_remote" in record:
                    saved = record["resume_remote"].get(side)
                    if (not saved or saved[0] != references.get(storage, storage)
                            or (current is not None and saved[1] != self._remote_fingerprint(current))):
                        raise DeletionPlanError("中断后远端账号或文件身份已变化，保留整个单元")
                if previous is not None and previous[key] is None and current is not None:
                    raise DeletionPlanError("删种期间远端同路径出现新文件")
                checked[key] = current
        return references or {}, checked

    def _delete_record_file(self, record: dict, side: str, storage_chain,
                            remote_files: dict | None = None) -> Path | None:
        """精确删除记录中的单个文件；确认已不存在也算成功，失败保留重试记录。

        本地目录清理由插件的元数据白名单单独处理，不调用宿主向上删目录的入口。
        远端存储使用严格查询，不能把连接失败当成文件不存在。
        """
        raw = record.get(f"{side}_fileitem") or {}
        storage = raw.get("storage") or record.get(f"{side}_storage") or "local"
        value = raw.get("path") or record.get(side) or ""
        if not value:
            return None
        path = Path(value)
        if storage == "local":
            try:
                path.lstat()
            except FileNotFoundError:
                return path
            if path.is_dir() and not path.is_symlink():
                item = schemas.FileItem(**{**raw, "storage": storage, "path": value, "type": "dir"})
                if self._dir_is_protected(path, self._configured_dirs()) or not storage_chain.is_bluray_folder(item):
                    raise OSError(f"无法确认目录属于单个蓝光资源，保留: {path}")
            if not self._safe_delete_path(path):
                raise OSError(f"文件删除未成功: {path}")
            return path
        if remote_files is None:
            expected = schemas.FileItem(**{**raw, "storage": storage, "path": value})
            current = self._verified_remote_fileitem(expected, storage_chain, StorageHelper.get_storage_references())
        else:
            current = remote_files[record["id"], side]
        if current is None:
            return None
        if storage_chain.delete_file(current) is not True:
            raise OSError(f"远端文件删除未成功: [{storage}] {value}")
        return None

    def _delete_unit(self, unit, chain, space_info, torrent_index=None, options: dict | None = None) -> bool:
        """删除一个删除单元（合集的所有集一起删除）。

        使用预先快照的记录字典，避免跨 Session 访问 ORM 懒加载属性。
        试运行复用预建种子索引，真实清理每个单元都要重新扫描。
        options 为 _clean_resources 开始时快照的配置；不传时现取，兼容单独调用。
        """
        opts = options or self._snapshot_run_options()
        stop_event = opts.get("stop_event") or self._stop_event
        if stop_event.is_set():
            logger.info(f"SC 收到停止信号，跳过删除单元: {unit.get('display', '')}")
            return False
        records = unit["records"]
        display_name = unit["display"]
        downloaders = opts.get("clean_downloader", self._clean_downloader)
        download_hash = unit["hash"]
        tmdbid = unit["tmdbid"]
        season = unit.get("season")
        is_tv = unit.get("is_tv", False)
        try:
            if opts.get("refresh_torrent_index"):
                # 预览可能早于实际删除；重新读取完整下载器状态，拒绝使用过期授权。
                local_files = {rec["id"]: self._local_files(rec) for rec in records}
                torrent_index = self._fresh_torrent_index(chain, downloaders)
                self._verify_candidate(unit, opts)
                unit = self._resume_unit(unit, torrent_index)
                for rec in records:
                    self._check_local_files(rec, local_files[rec["id"]])
            elif torrent_index is None:
                torrent_index = self._build_torrent_index(self._get_cached_torrents(chain))
            storage_ids = self._storage_references(records) if not opts["dry_run"] else None
            plan = self._deletion_plan(
                unit, torrent_index, downloaders,
                storage_ids=storage_ids,
                delete_other_versions=opts["delete_other_versions"],
            )
            other_versions = list(plan.other_versions)
            all_recs = plan.all_records
            planned = list(plan.torrents)
            if opts.get("refresh_torrent_index") and other_versions:
                raise DeletionPlanError("计划生成后新增了版本，留到下轮重新判断")
            if not opts["dry_run"]:
                storage_chain = StorageChain()
                storage_ids, remote_files = self._preflight_remote_files(all_recs, storage_chain, references=storage_ids)
        except Exception as exc:  # noqa: BLE001 - 无法确认引用时必须保留用户文件
            logger.warning(f"SC 删除计划复核失败，保留 {display_name}: {exc}")
            return False
        unit_type = "电视剧整季" if is_tv else "电影"
        summary = f"[{unit_type}] {display_name}：整理记录 {len(records)} 条"
        if other_versions:
            summary += f"，不同版本 {len(other_versions)} 条"
        if opts["dry_run"]:
            cross_cnt = sum(1 for task in planned if task[2])
            cross_info = f"（含辅种 {cross_cnt} 个）" if cross_cnt else ""
            logger.info(f"【试运行】将删除 {summary}，种子 {len(planned) - cross_cnt} 个{cross_info}")
            # 试运行只是预演，不写入删除记录（删除记录只保留真实删除与失败结果）
            return True

        def check_stop():
            if stop_event.is_set():
                raise RuntimeError("收到停止信号，保留整理与播放记录")

        deletion_committed = False
        try:
            logger.info(f"SC 开始删除 {summary}")
            # 1) 先移除种子任务；源文件随后精确删除，不交给下载器异步删除。
            torrents_deleted = 0
            failures: list[str] = []
            if planned:
                check_stop()
                removed = set()
                torrents_deleted += self._delete_downloader_torrents(
                    chain, download_hash, display_name, torrent_index, planned=planned,
                    delete_file=False, failures=failures, removed=removed,
                    downloaders=downloaders, stop_event=stop_event,
                )
                if opts.get("refresh_torrent_index"):
                    self._record_removed_tasks(records, removed, local_files, remote_files, storage_ids)
                # 源文件由下一阶段精确删除；禁用下载器异步删文件，避免失败/停止后仍在删除。
                if failures:
                    raise OSError("种子删除未完成: " + "；".join(failures))
            check_stop()
            if planned and opts.get("refresh_torrent_index"):
                self._verify_candidate(unit, opts)
                for rec in records:
                    self._check_local_files(rec, local_files[rec["id"]])
                if self._protected_source_paths(all_recs, self._file_reference_ids(all_recs, storage_ids)):
                    raise DeletionPlanError("删种期间出现新的文件引用")
            if not planned:
                logger.info(f"SC [{display_name}] 无关联种子（可能为无 hash 记录），跳过删种")
            # 2) 精确删除源文件与媒体库文件；任一步失败均保留数据库和播放依据。
            if planned and remote_files:
                _, remote_files = self._preflight_remote_files(
                    all_recs, storage_chain, references=storage_ids, previous=remote_files,
                )
            download_dirs: set = set()  # 下载侧目录：只清理残留空目录
            library_dirs: set = set()  # 媒体库侧目录：交给 _delete_media_dir 并向上清理剧名根目录
            for rec in all_recs:
                for side, parents in (("src", download_dirs), ("dest", library_dirs)):
                    check_stop()
                    deleted_path = self._delete_record_file(rec, side, storage_chain, remote_files)
                    if deleted_path is not None:
                        parents.add(deleted_path.parent)
            check_stop()
            # 媒体库目录先交给 _delete_media_dir：它会删除季目录并向上清理剧名根目录。
            # 若先跑 _cleanup_download_dir，季目录会被直接删掉，_delete_media_dir 因目录
            # 不存在提前返回，上级剧名目录（tvshow.nfo/poster）就永远残留。
            for d in library_dirs:
                check_stop()
                self._delete_media_dir(d, max_levels=3)
            # 下载侧目录只做残留空目录清理，避免抢删媒体库目录
            for d in download_dirs:
                check_stop()
                if d in library_dirs:
                    continue
                self._cleanup_download_dir(d, protect_subtitles=True)
            leftover_dirs = self._find_residual_dirs(download_dirs | library_dirs)
            check_stop()
            # 用独立 session 删除所有相关转移记录
            from app.db import ScopedSession
            with closing(ScopedSession()) as ds:
                self._commit_records(ds, all_recs)
                deletion_committed = True
                remaining_records = ds.query(TransferHistory).filter(
                    TransferHistory.media_source == "themoviedb",
                    TransferHistory.media_id == str(tmdbid),
                    TransferHistory.status.is_(True),
                    TransferHistory.type == ("电视剧" if is_tv else "电影"),
                ).all()
                has_remaining = any(
                    not is_tv or season is None or CleaningPlanner.season(r.seasons or "") == season
                    for r in remaining_records if not CleaningPlanner.is_subtitle(r)
                )
            if opts.get("refresh_torrent_index") and any(r["download_hash"] for r in records):
                receipts = self.get_data("cleanup_receipts") or {}
                for rec in records:
                    receipts.pop(str(rec["id"]), None)
                self.save_data("cleanup_receipts", receipts)
            # 未选择下载器里的版本仍需观看依据，不能因只删除一个版本而清空进度。
            if not has_remaining:
                self._delete_pb_by_tmdbid(tmdbid, season, is_tv=is_tv)
            logger.info(f"SC 删除完成 {summary}，种子 {torrents_deleted} 个")
            extra = f"，含不同版本 {len(other_versions)} 条" if other_versions else ""
            self._add_delete_history(
                display_name,
                f"已删除（记录 {len(records)} 条{extra}，种子 {torrents_deleted} 个）")
            if opts["notify"]:
                ver_line = f"\n不同版本: {len(other_versions)} 条" if other_versions else ""
                leftover_line = ""
                if leftover_dirs:
                    leftover_line = "\n残留目录:\n" + "\n".join(str(path) for path in leftover_dirs)
                # 传入的 space_info 是删除本资源之前的空间快照，通知里应展示删除后的真实剩余空间：
                # 删种/删文件是异步的，稍等磁盘回收后实时查询一次（失败时回退到快照），避免报出删除前的旧值。
                if not opts["dry_run"]:
                    time.sleep(2)
                fresh = self._get_space_info() or space_info
                self.post_message(title="空间清理器 - 资源已删除",
                                  text=f"资源: {display_name}{ver_line}\n删除种子: {torrents_deleted} 个\n当前剩余空间: {fresh['free_gb']:.2f} GB ({fresh['free_percent']:.1f}%){leftover_line}")
            return True
        except Exception as e:
            if deletion_committed:
                # 文件与整理记录已删除，附属缓存/通知失败不能让本轮继续超额删除。
                logger.warning(f"SC {display_name} 已删除，但更新播放缓存、历史或通知失败: {e}")
                return True
            logger.error(f"删除 {display_name} 失败: {str(e)}")
            self._add_delete_history(display_name, f"删除失败: {str(e)}")
            return False

    def _find_other_version_records(self, unit_records: list[dict],
                                    downloaders: list[str] | None = None) -> list[dict]:
        """检索整理记录，找出同一集/同一部电影的其他发布版本。

        判定标准：
        - 电影：同一 tmdbid 的其他电影记录（不同分辨率、编码、字幕组等）。
        - 电视剧：同一 tmdbid + 同一季，且集号有交集的其他记录。
        排除本删除单元已包含的记录（按记录 id 去重）。返回记录快照字典列表。
        """
        unit_ids = {r["id"] for r in unit_records}
        # 字幕只在候选收集时跟随已选视频，不能反向扩大版本回查的季集范围。
        unit_records = [r for r in unit_records if not CleaningPlanner.is_subtitle(r)]
        # 从本单元记录中提取待匹配的 (tmdbid, 类型, 季, 集集合)
        tmdbids = {r.get("tmdbid") for r in unit_records if r.get("tmdbid")}
        if not tmdbids:
            return []
        # 汇总本单元每个 tmdbid 涉及的 电影/电视剧 季集
        movie_tmdbids = set()
        tv_seasons: Dict[tuple, set] = {}  # (tmdbid, season) -> 集号集合
        for r in unit_records:
            tid = r.get("tmdbid")
            if not tid:
                continue
            if r.get("type") == "电视剧":
                season = CleaningPlanner.season(r.get("seasons", ""))
                if season is None:
                    continue
                eps = CleaningPlanner.episodes(r.get("episodes", ""))
                tv_seasons.setdefault((tid, season), set()).update(eps)
            else:
                movie_tmdbids.add(tid)

        found: Dict[int, dict] = {}
        try:
            with self._tmdb_records(tmdbids) as recs:
                for r in recs:
                    if not self._record_in_clean_scope(r, downloaders) or r.id in unit_ids or r.id in found:
                        continue
                    tid = self._tmdbid_of(r)
                    if not tid:
                        continue
                    if r.type == "电视剧":
                        season = CleaningPlanner.season(r.seasons or "")
                        target_eps = tv_seasons.get((tid, season))
                        # 集号有交集才视为同一集的其他版本。
                        if not target_eps or not (CleaningPlanner.episodes(r.episodes or "") & target_eps):
                            continue
                    elif tid not in movie_tmdbids:
                        continue
                    snapshot = self._record_snapshot(r, tid)
                    if not CleaningPlanner.is_subtitle(snapshot):
                        found[r.id] = snapshot
        except Exception as e:
            logger.error(f"检索其他版本失败: {str(e)}")
            return []
        return list(found.values())

    def _delete_pb_by_tmdbid(self, tmdbid: Optional[int], season: Optional[int] = None, *, is_tv: bool):
        """电影与剧集的 TMDB 编号可重复，只清除本类型、指定季的播放记录。"""
        if not tmdbid:
            return
        if is_tv:
            scope = PlaybackKey.tv_season_prefix(tmdbid, season)
        else:
            scope = PlaybackKey.movie(tmdbid).serialize()

        def _match(key):
            parsed = PlaybackKey.parse(key)
            return bool(parsed and parsed.belongs_to(tmdbid, is_tv=is_tv, season=season))

        with self._pb_lock:
            before = len(self._pb)
            self._pb = [r for r in self._pb if not _match(r.get("k", ""))]
            after = len(self._pb)
        if before != after:
            self._pb_cache = None
            self.save_data("pb", self._pb)
            logger.info(f"从 pb 缓存删除 {scope} 共 {before - after} 条")

    def _prune_orphan_pb(self) -> int:
        """清理在媒体整理记录中已无对应记录的播放缓存条目。

        判定按「季 / 电影」粒度进行（与删除单元一致），不做逐集比对，避免误删：
        - 电视剧键 {tmdbid}:S{季}E{集}：只要整理记录中存在该 tmdbid + 该季的任意记录即视为有对应记录；
        - 电影键 {tmdbid}:M：只要整理记录中存在该 tmdbid 的记录即视为有对应记录。
        仅当整个 tmdbid（或该季）在转移历史中已完全不存在时（资源被彻底删除、
        整理记录被清理但播放缓存残留），才将其判为失效并删除。返回删除条数。
        """
        parsed = [(row, PlaybackKey.parse(row.get("k"))) for row in list(self._pb)]
        tmdbids = {key.tmdb_id for _, key in parsed if key}
        if not tmdbids:
            return 0
        movies = set()
        tv_seasons: dict[int, set[int]] = {}
        try:
            with self._tmdb_records(tmdbids) as recs:
                for row in recs:
                    tid = self._tmdbid_of(row)
                    if not tid:
                        continue
                    if row.type != "电视剧":
                        movies.add(tid)
                        continue
                    seasons = tv_seasons.setdefault(tid, set())
                    season = CleaningPlanner.season(row.seasons or "")
                    if season is not None:
                        seasons.add(season)
        except Exception as e:
            logger.error(f"SC 清理失效播放缓存时查询整理记录失败: {str(e)}")
            return 0

        def is_orphan(key: PlaybackKey) -> bool:
            if key.kind == PlaybackKind.MOVIE:
                return key.tmdb_id not in movies
            # 缺少剧集记录时清除。剧集存在但没有任何可解析季号时保守保留。
            seasons = tv_seasons.get(key.tmdb_id)
            return seasons is None or (bool(seasons) and key.season not in seasons)

        orphans = [row for row, key in parsed if key and is_orphan(key)]
        if not orphans:
            return 0
        orphan_keys = {r.get("k") for r in orphans}
        with self._pb_lock:
            before = len(self._pb)
            self._pb = [r for r in self._pb if r.get("k") not in orphan_keys]
            removed = before - len(self._pb)
        if removed:
            self.save_data("pb", self._pb)
            self._pb_cache = None
            logger.info(f"SC 已清理无对应整理记录的失效播放缓存 {removed} 条")
            for r in orphans[:20]:
                logger.info(f"SC   - 失效缓存: {r.get('n', '')} [{r.get('k', '')}]")
            if len(orphans) > 20:
                logger.info(f"SC   - 其余 {len(orphans) - 20} 条略")
        return removed

    # ==================== 种子索引 ====================

    def _build_torrent_index(self, torrents: List[Any]) -> Dict[str, dict]:
        """构建带下载器归属及冲突状态的统一种子索引。"""
        return CleaningPlanner.build_torrent_index(torrents)

    def _drop_torrents_from_index(self, index: Optional[dict], hashes: set) -> None:
        """从当前索引与缓存移除已处理任务。"""
        hashes = {CleaningPlanner.hash_key(h) for h in hashes}
        CleaningPlanner.drop_torrents_from_index(index, hashes)
        if self._all_torrents_cache:
            self._all_torrents_cache = [torrent for torrent in self._all_torrents_cache
                                        if CleaningPlanner.hash_key(getattr(torrent, "hash", None)) not in hashes]

    def _collect_record_torrent_hashes(self, records: List[dict], index: dict,
                                       downloaders: list[str] | None = None) -> list[tuple[str, bool]]:
        """兼容旧调用入口，集中收集整理记录关联的种子哈希。"""
        selected = self._clean_downloader if downloaders is None else downloaders
        return CleaningPlanner.collect_record_torrent_hashes(
            records, index, downloaders=selected, configured_dirs=self._planner_configured_dirs())

    def _delete_downloader_torrents(self, chain, download_hash, display_name, index,
                                    owner_downloader: str = "",
                                    delete_file: bool = True,
                                    failures: list[str] | None = None,
                                    downloaders: list[str] | None = None,
                                    stop_event: threading.Event | None = None,
                                    removed: set[str] | None = None,
                                    planned: list[tuple] | None = None) -> int:
        """删除主种子及其辅种（cross-seed），返回实际删除的种子数量。

        删除请求按种子实际所属下载器下发：MoviePilot 的 remove_torrents 不带下载器名时
        只作用于默认下载器，其他下载器中的种子既删不掉、qb 又会返回成功，导致漏删被静默。
        扫描范围为「扫描下载器」选中的下载器，其中包含非 MP 管理的种子。
        有限扫描范围下，主种子和辅种必须归属于所选下载器，未知或越界归属拒绝
        删除。failures 收集失败供调用方停止后续文件与记录删除。
        delete_file=False 用于命中上级目录任务（多季合包/合集）的场景：只移除任务，
        不连带删除同包内其他未观看资源。辅种一律只移除任务、不删文件——辅种可能
        是另一下载器/另一路径上的独立副本，无法安全证明文件归属。
        """
        try:
            to_delete = (planned if planned is not None else
                         CleaningPlanner.collect_torrents_to_delete(download_hash, index, owner_downloader))
        except ValueError as exc:
            logger.warning(f"SC 种子归属冲突，保留 {display_name}: {exc}")
            if failures is not None:
                failures.append(str(exc))
            return 0
        selected = self._clean_downloader if downloaders is None else downloaders
        cross_cnt = sum(1 for item in to_delete if item[2])
        main_cnt = len(to_delete) - cross_cnt
        logger.info(f"SC 准备删种 [{display_name}]: 主种子 {main_cnt} 个" +
                    (f"，辅种 {cross_cnt} 个" if cross_cnt else "，无辅种"))
        if selected:
            rejected = [(h, downloader) for h, _name, _cross, downloader in to_delete
                        if not downloader or downloader not in selected]
            for h, downloader in rejected:
                reason = f"{h}: 下载器 {downloader or '未知'} 不在清理范围"
                logger.warning(f"SC 拒绝越界删种: {reason}")
                if failures is not None:
                    failures.append(reason)
            if rejected:
                return 0
        deleted = 0
        deleted_hashes = set()
        event = stop_event if stop_event is not None else self._stop_event
        # 辅种先删，主种最后删；失败时保留主种作为下一轮发现残留辅种的入口。
        for h, name, is_cross, downloader in sorted(to_delete, key=lambda item: not item[2]):
            if event.is_set():
                if failures is not None:
                    failures.append("收到停止信号，种子组尚未完成")
                break
            role = "辅种" if is_cross else "主种子"
            dl_label = f" @{downloader}" if downloader else ""
            # 辅种只移除任务：跨下载器/跨路径的同名同体积副本可能是独立文件，
            # 连带删除会产生不可恢复的数据丢失。
            item_delete_file = bool(delete_file and not is_cross)
            try:
                # remove_torrents 返回布尔，失败时不能计入删除数，否则统计虚高且失败被静默
                if chain.remove_torrents(hashs=h, delete_file=item_delete_file,
                                         downloader=downloader or None):
                    logger.info(f"SC   已删除{role}: {name} ({h}){dl_label}")
                    deleted += 1
                    key = CleaningPlanner.hash_key(h)
                    deleted_hashes.add(key)
                    if removed is not None and not is_cross:
                        removed.add(key)
                else:
                    logger.warning(f"SC   删除{role}未成功: {name} ({h}){dl_label}")
                    if failures is not None:
                        failures.append(f"{h}: 下载器删除未成功")
                    break
            except Exception as e:
                logger.error(f"SC   删除{role}失败 {name} ({h}){dl_label}: {str(e)}")
                if failures is not None:
                    failures.append(f"{h}: {e}")
                break
        # 只从索引与列表缓存中剔除已删种子，避免后续删除单元重新全量拉取种子列表
        self._drop_torrents_from_index(index, deleted_hashes)
        return deleted

    def _safe_delete_path(self, path: Path) -> bool:
        """删除文件或目录，返回是否确实删除成功。"""
        try:
            if path.is_file() or path.is_symlink():
                path.unlink()
            elif path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
            return not path.exists()
        except Exception as e:
            logger.warning(f"SC 删除路径失败 {path}: {e}")
            return False

    # 判定「残留元数据目录」时使用的视频扩展名（目录内含这些文件则不删除）
    _LEFTOVER_VIDEO_EXTS = CleaningPlanner.VIDEO_EXTS
    _LEFTOVER_METADATA_EXTS: ClassVar[set[str]] = {".nfo", ".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp",
                                                  *CleaningPlanner.SUBTITLE_EXTS}
    _LEFTOVER_JUNK_NAMES: ClassVar[set[str]] = {".ds_store", "thumbs.db", "desktop.ini"}

    def _dir_is_leftover_metadata(self, path: Path, ignore_paths: Optional[set] = None, *,
                                  protect_subtitles: bool = True) -> bool:
        """目录是否为「资源删除后残留的元数据目录」——可安全删除。

        目录内不含任何子目录，且只剩明确的刮削元数据或已知系统垃圾时才可清理。
        实际清理时，未精确删除的字幕必须连同目录保留。
        这类目录（如某剧删除全部季后仅剩 tvshow.nfo、poster.jpg 的剧名根目录）
        应连同删除。若目录内仍有子目录（如同类目录下的其他剧集、其他季）
        或仍存在视频文件，则返回 False 以停止上溯，避免误删。

        ignore_paths 为「本次删除单元自己的文件路径」集合：下载器 delete_file
        为异步操作，删种后源文件可能仍短暂存在，这类文件本就属于本次删除范围，
        判定时应视为已删除，否则单文件种子的专属目录会被误判为「仍有视频文件」
        而永久残留。
        """
        try:
            ignore = ignore_paths or set()
            media_extensions = {str(ext).lower() for key in ("RMT_MEDIAEXT", "RMT_AUDIOEXT")
                                for ext in (getattr(settings, key, []) or [])}
            for e in path.iterdir():
                if e.is_dir():
                    return False  # 存在子目录（其他剧集/其他季），保留
                if str(e) in ignore:
                    continue  # 仅本单元明确待删文件可忽略
                if e.is_symlink() or not e.is_file():
                    return False
                suffix = e.suffix.lower()
                if protect_subtitles and suffix in CleaningPlanner.SUBTITLE_EXTS:
                    return False
                if suffix in media_extensions or suffix in self._LEFTOVER_VIDEO_EXTS:
                    return False
                if suffix not in self._LEFTOVER_METADATA_EXTS and e.name.lower() not in self._LEFTOVER_JUNK_NAMES:
                    return False
            return True
        except Exception:
            return False

    def _dir_is_protected(self, path: Path, configured_dirs: List[Path]) -> bool:
        """目录是否受保护（不允许删除）。

        受保护的情况：根目录、挂载点、系统配置中的下载/媒体库目录本身，
        以及这些配置目录的任意上级目录。
        """
        try:
            if not path or path.parent == path:
                return True
            if os.path.ismount(str(path)):
                return True
            for cfg in configured_dirs:
                if path == cfg or cfg.is_relative_to(path):
                    return True
        except Exception:
            return True
        return False

    def _delete_media_dir(self, media_dir: Path, max_levels: int = 3, ignore_paths: Optional[set] = None):
        """删除媒体库中该资源所在目录（MP 软链接/硬链接、重命名、刮削生成的成品目录）。

        MP 通常为每部电影/每季电视剧建立独立目录，目录内除媒体文件外还含
        nfo、海报、fanart 等刮削文件；删除资源时应连同整个目录一并删除。
        电视剧的季目录（如 .../剧名 (2026) {tmdbid=x}/Season 1）删除后，
        若上层剧名目录随之变空，也一并向上清理（最多 max_levels 层），
        遇到仍有内容的目录（如同类目录下的其他剧集）、挂载点或根目录即停止。
        目标目录必须只剩元数据文件，且不能是配置的下载/媒体库目录或其上级目录，
        否则只记录日志并跳过，避免整目录误删。
        """
        try:
            if not media_dir or not media_dir.exists() or not media_dir.is_dir():
                return
            configured_dirs = self._configured_dirs()
            if self._dir_is_protected(media_dir, configured_dirs):
                logger.debug(f"SC 跳过删除目录（挂载点/根目录/配置的下载或媒体库目录）: {media_dir}")
                return
            if not self._dir_is_leftover_metadata(media_dir, ignore_paths):
                logger.info(f"SC 目录仍有子目录或视频文件，跳过删除: {media_dir}")
                return
            if self._safe_delete_path(media_dir):
                logger.info(f"SC 已删除媒体库目录: {media_dir}")
            else:
                logger.warning(f"SC 删除媒体库目录未成功: {media_dir}")
                return
            # 向上清理因删除季目录而残留的空目录（如剧名根目录）
            cur = media_dir.parent
            for _ in range(max_levels):
                if not cur or not cur.exists() or not cur.is_dir():
                    break
                if self._dir_is_protected(cur, configured_dirs):
                    break
                if not self._dir_is_leftover_metadata(cur, ignore_paths):
                    break  # 仍有子目录或视频文件（如同目录下别的剧集），停止上溯
                parent = cur.parent
                if self._safe_delete_path(cur):
                    logger.info(f"SC 已删除残留空目录: {cur}")
                cur = parent
        except Exception as e:
            logger.error(f"SC 删除媒体库目录失败 {media_dir}: {e}")

    def _cleanup_download_dir(self, download_dir: Path, ignore_paths: Optional[set] = None, *,
                              protect_subtitles: bool = False):
        """清理下载目录中残留的空目录。

        下载器删种时 delete_file=True 只删除种子对应的文件，不会删除种子所在的
        父目录（如 qBittorrent 为每个种子创建的独立子目录）。此方法仅删除该目录
        本身（若已空），不向上追溯，避免误删下载根目录或媒体库目录。
        ignore_paths 为本次删除单元自己的文件路径，下载器异步删除尚未完成时
        也视为已删除。
        """
        try:
            if not download_dir or not download_dir.exists() or not download_dir.is_dir():
                return
            if self._dir_is_protected(download_dir, self._configured_dirs()):
                return
            # 检查目录是否为空（或仅剩元数据/垃圾文件、本单元待删文件）
            if not self._dir_is_leftover_metadata(download_dir, ignore_paths, protect_subtitles=protect_subtitles):
                return  # 目录内仍有子目录或其他视频文件，不清理
            if self._safe_delete_path(download_dir):
                logger.info(f"SC 已清理下载残留目录: {download_dir}")
        except Exception as e:
            logger.error(f"SC 清理下载残留目录失败 {download_dir}: {e}")

    def _find_residual_dirs(self, directories: set, ignore_paths: Optional[set] = None) -> List[Path]:
        """检查资源删除后仍存在内容的目录，返回需要在通知中提示的路径。

        只跳过配置的下载/媒体库目录本身及其上级目录；位于配置目录「之内」的
        资源目录才是需要提示的残留对象（旧实现判断方向相反，结果恒为空）。
        ignore_paths 为本次删除单元自己的文件路径，下载器异步删除可能尚未完成，
        不计入残留。
        """
        configured_dirs = self._configured_dirs()
        ignore = ignore_paths or set()
        residual = []
        seen = set()
        for directory in directories:
            path = Path(directory)
            if str(path) in seen or not path.exists() or not path.is_dir():
                continue
            seen.add(str(path))
            if self._dir_is_protected(path, configured_dirs):
                continue
            try:
                if any(str(e) not in ignore for e in path.iterdir()):
                    residual.append(path)
            except OSError:
                continue
        return sorted(residual, key=str)

    def _add_delete_history(self, title: str, action: str):
        h = self._sanitize_history(self.get_data("delete_history"))
        h.append({"time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "title": title, "action": action})
        if len(h) > self._HISTORY_MAX:
            h = h[-self._HISTORY_MAX:]
        self.save_data("delete_history", h)

    def _sanitize_history(self, raw: Any) -> List[Dict[str, str]]:
        """规范化删除记录：丢弃历史遗留的试运行条目，并裁剪到上限条数。"""
        items = []
        for record in raw or []:
            if not isinstance(record, dict):
                continue
            if "试运行" in str(record.get("action") or ""):
                continue
            items.append(record)
        return items[-self._HISTORY_MAX:]

    def _migrate_delete_history(self) -> None:
        """一次性清理旧数据：删除记录不再缓存试运行，上限收敛到 _HISTORY_MAX 条。"""
        raw = self.get_data("delete_history")
        if not isinstance(raw, list) or not raw:
            return
        items = self._sanitize_history(raw)
        if len(items) != len(raw):
            self.save_data("delete_history", items)
            logger.info(f"SC 删除记录已清理：{len(raw)} 条 -> {len(items)} 条（移除试运行记录并限制为 {self._HISTORY_MAX} 条）")

    def _get_delete_history(self) -> List[Dict[str, str]]:
        return self._sanitize_history(self.get_data("delete_history"))

    # ==================== API ====================

    def api_dry_run(self):
        """对外试运行接口：与详情页「试运行」共用同一套删除单元收集逻辑。"""
        preview = self._dry_run_preview()
        if preview["space_unknown"]:
            return {"success": False, "message": "无法获取磁盘空间"}
        space_info = {"total_gb": None, "free_gb": preview["free_gb"], "used_gb": None,
                      "free_percent": preview["free_percent"],
                      "threshold_percent": preview["threshold"],
                      "needs_cleanup": preview["needs_cleanup"]}
        si = self._get_space_info() or {}
        space_info.update({k: v for k, v in si.items() if k in ("total_gb", "free_gb", "used_gb", "free_percent")})
        return {"success": True, "space_info": space_info, "would_delete": preview["items"],
                "total": preview["total"],
                "message": f"试运行完成，共 {preview['total']} 个候选资源"}

    def api_run_now(self):
        try:
            self._check_and_clean()
            return {"success": True, "message": "清理完成"}
        except Exception as e:
            return {"success": False, "message": str(e)}

    def api_delete_history(self):
        return {"success": True, "history": self._get_delete_history()}

    def api_space_info(self):
        si = self._get_space_info()
        if not si:
            return {"success": False, "message": "无法获取磁盘空间"}
        return {"success": True, "space_info": {**si, "threshold_percent": self._min_free_percent, "needs_cleanup": si["free_percent"] < self._min_free_percent}}

    # ==================== RSS 下载 ====================

    def _rss_run(self):
        stop_event = self._stop_event
        if stop_event.is_set():
            return
        sources = self._rss_sources()
        if not sources:
            return
        with self._run_lock:
            if stop_event.is_set():
                return
            if self._rss_busy:
                logger.info("SC-RSS 上一轮刷新仍在进行，跳过本次触发")
                return
            self._rss_busy = True
        refresh_started = False
        try:
            anibt_count = sum(1 for _, is_anibt in sources if is_anibt)
            logger.info(f"SC-RSS 开始运行...（AniBT 源 {anibt_count} 个 / 其他源 {len(sources) - anibt_count} 个）")
            # 每轮开始先与插件数据对齐，停止后不进入下载处理。
            self._sync_pb_from_data()
            self._sync_rss_state_from_data()
            self._rss_begin_refresh()
            refresh_started = True
            self._rss_anibt_calls = 0
            self._rss_ai_calls = 0
            self._rss_ai_failed = {}
            if stop_event.is_set():
                return
            if self._rss_wash_mode:
                # 洗版模式：先收集所有 URL 的条目，统一去重后再下载
                self._rss_run_dedup(sources, _active_refresh=True)
            else:
                # 普通模式：逐个 URL 处理
                for url, _is_anibt in sources:
                    if stop_event.is_set():
                        logger.info("SC-RSS 收到停止信号，结束本轮")
                        break
                    try:
                        self._rss_proc(url, _active_refresh=True)
                    except Exception as e:
                        logger.error(f"RSS url err {url} {e}")
        except Exception as e:
            # 单条报文异常不应让调度线程抛出未处理异常（APScheduler 只会记录堆栈）
            logger.error(f"SC-RSS 本轮刷新异常: {e}")
        finally:
            try:
                # 读取失败时内存可能仍是上轮快照，不能覆盖页面或其他实例的新记录。
                if refresh_started:
                    self._rss_finalize_unknown_and_end()
                    self._rss_save_dedup()
            except Exception as exc:
                logger.error(f"SC-RSS 状态保存失败: {exc}")
            finally:
                with self._run_lock:
                    self._rss_busy = False
                # 运行期间只标记的 AniBT 映射缓存在这里统一落盘
                if refresh_started and getattr(self, "_rss_anibt_dirty", False):
                    self._save_anibt_cache(force=True)
        logger.info("SC-RSS 运行完成")

    def _rss_parse(self, url: str):
        """拉取并解析 RSS 源，返回 RssHelper.parse 的结果（列表 / False / None）。

        优先使用代理：开启且配置了系统代理时先走系统代理——容器直连受限的站点
        （如 mikanani）不再等待 15 秒超时后空跑并刷出「获取RSS失败」错误日志；
        代理刷新失败则关闭代理、回退直连。
        """
        if self._rss_proxy_retry and settings.PROXY:
            try:
                items = RssHelper().parse(url, proxy=True)
            except Exception as e:
                logger.warning(f"SC-RSS 解析 RSS 异常（代理）[{url}]: {e}")
                items = False
            # False 表示请求失败：关闭代理回退直连；None/空列表是有效结果（RSS 过期或无条目），直接返回。
            if items is not False:
                return items
            logger.info(f"SC-RSS 代理刷新失败，回退直连: {url}")
        try:
            return RssHelper().parse(url)
        except Exception as e:
            logger.warning(f"SC-RSS 解析 RSS 异常（直连）[{url}]: {e}")
            return False

    def _make_rss_state(self) -> RssState:
        """构建或复用唯一的 RSS 状态对象，并绑定现有持久化字典。"""
        state = getattr(self, "_rss_state", None)
        if (state is None or state.seen is not getattr(self, "_rss_seen", None)
                or state.washed is not getattr(self, "_rss_washed", None)
                or state.failures is not getattr(self, "_rss_fail", None)):
            state = RssState(
                getattr(self, "_rss_seen", {}), getattr(self, "_rss_washed", {}),
                getattr(self, "_rss_fail", {}), seen_max=self._rss_seen_max,
                washed_max=self._rss_washed_max, failure_max=self._rss_fail_max,
                failure_keep=self._rss_fail_keep,
            )
            self._rss_state = state
        return state

    def _rss_begin_refresh(self) -> None:
        """原子开始一次 RSS 刷新。"""
        with self._rss_lk:
            self._make_rss_state().begin_refresh()

    def _rss_end_refresh(self) -> None:
        """原子释放本轮临时去重预留。"""
        with self._rss_lk:
            self._make_rss_state().end_refresh()

    def _rss_reserve(self, key: str) -> bool:
        """并发安全地取得一条 RSS 报文的本轮处理权。"""
        with self._rss_lk:
            return self._make_rss_state().reserve(key)

    def _rss_finish(self, key: str, outcome: RssOutcome, *, wash_key: str = "",
                    title: str = "") -> bool:
        """并发安全地提交一条 RSS 报文的最终状态。"""
        with self._rss_lk:
            return self._make_rss_state().finish(key, outcome, wash_key=wash_key, title=title)

    def _rss_finalize(self, deferred: set[str] | None = None) -> None:
        """并发安全地完成所有尚未解析结果的 RSS 预留。"""
        with self._rss_lk:
            self._make_rss_state().finalize(deferred)

    def _rss_finalize_unresolved(self) -> None:
        self._rss_defer_reserved(end=False)

    def _rss_finalize_unknown_and_end(self) -> None:
        self._rss_defer_reserved(end=True)

    def _rss_defer_reserved(self, *, end: bool) -> None:
        """异常或取消时延后未决报文；整轮退出时还要在同一把锁内释放预留。"""
        with self._rss_lk:
            state = self._make_rss_state()
            state.finalize(state.reserved - state.resolved)
            if end:
                state.end_refresh()

    def _rss_run_dedup(self, sources: List[Tuple[str, bool]], *, _active_refresh: bool = False):
        self._rss_process(self._rss_run_dedup_impl, sources, _active_refresh)

    def _rss_proc(self, url: str, *, _active_refresh: bool = False):
        self._rss_process(self._rss_proc_impl, url, _active_refresh)

    def _rss_process(self, process, source, active_refresh: bool):
        """独立调用自己管理预留；多源刷新共享预留，每次退出均保存已完成的状态。"""
        if not active_refresh:
            self._rss_begin_refresh()
        try:
            process(source)
        except Exception:
            self._rss_finalize_unresolved()
            raise
        finally:
            try:
                self._rss_save_dedup()
            except Exception as exc:
                logger.warning(f"SC-RSS 状态保存失败: {exc}")
            finally:
                if not active_refresh:
                    self._rss_end_refresh()

    def _rss_entries(self, items, stop_event, *, wash=False):
        """先预留再过滤，拒绝的报文也计入本轮新报文且不重复处理。"""
        for item in items:
            if stop_event.is_set():
                if wash:
                    logger.info("SC-RSS 收到停止信号，结束本轮")
                break
            title = item.get("title", "")
            key = item.get("enclosure") or item.get("link", "")
            if title and key and self._rss_reserve(key):
                yield item, title, key

    def _rss_matches(self, item, title) -> bool:
        if self._rss_inc and not re.search(self._rss_inc, title, re.IGNORECASE):
            return False
        if self._rss_exc and re.search(self._rss_exc, title, re.IGNORECASE):
            return False
        size = item.get("size") or 0
        if self._rss_sz and size > 0:
            lo, hi = 0, float("inf")
            bounds = self._rss_sz.split("-")
            try:
                if bounds[0]:
                    lo = float(bounds[0])
                if len(bounds) > 1 and bounds[1]:
                    hi = float(bounds[1])
            except ValueError:
                pass  # 保留在错误字段之前已解析的下限
            gb = size / (1024 ** 3)
            if gb < lo or gb > hi:
                return False
        return True

    def _rss_skip(self, action, title, reason, notice, text):
        self._rss_log(action, title, reason)
        if self._rss_ntf:
            self.post_message(title=f"SC-RSS{notice}", text=text)

    def _rss_wash_media(self, item, title, key, feed, deferred):
        """AniBT 源先按链接匹配，通用识别失败或缺 TMDB ID 时依次尝试 AniBT 和智能助手。"""
        def recover(reason):
            result = self._rss_anibt_fallback(item, title, reason)
            if result[0] and result[1]:
                return result
            return self._rss_ai_fallback(item, title, reason, deferred=deferred)

        m, meta, name = self._rss_id_anibt(item, title, feed) if feed is not None else (None, None, "")
        if not m or not meta:
            m, meta, name = self._rss_id(item, title)
        if not m or not meta:
            m, meta, name = recover("报文标题识别失败")
            if key in deferred:
                return
            if not m or not meta:
                self._rss_skip("识别失败", title, "", "识别失败", f"资源无法识别: {title}")
                return
        if not m.tmdb_id:
            m, meta, name = recover("TMDB API 未识别到媒体（无 TMDB ID）")
            if key in deferred:
                return
            if not m or not meta:
                self._rss_skip("跳过无TMDB", title, "未识别到 TMDB ID", "跳过", f"未识别到 TMDB ID: {title}")
                return
        is_tv = getattr(m, "type", None) == MediaType.TV or m.season is not None or meta.begin_episode is not None
        if not is_tv:
            return m, meta, None, None, "电影"

        season, episode = self._rss_tv_season_episode(m, meta, name)
        if episode is None:
            m, meta, name = self._rss_ai_fallback(item, title, "电视剧未识别到集号", deferred=deferred)
            if key in deferred:
                return
            if m and meta:
                season, episode = self._rss_tv_season_episode(m, meta, name)
            if episode is None:
                self._rss_skip("跳过无集号", title, "电视剧未识别到集号", "跳过", f"电视剧未识别到集号: {title}")
                return
        return self._rss_review_episode(item, title, key, deferred, m, meta, season, episode)

    def _rss_review_episode(self, item, title, key, deferred, m, meta, season, episode):
        """先复核分季策略，再对最终采用的季集执行跨度保护，避免把绝对集号当季内集号。"""
        def review(reason, cached, *, gap=False):
            media, parsed, name = self._rss_ai_fallback(
                item, title, reason, cached_seasons=cached, deferred=deferred)
            if key in deferred or not media or not parsed:
                return
            s, e = self._rss_tv_season_episode(media, parsed, name)
            if gap:
                if e is None or self._rss_ep_gap_hit(media, s, e) is not None:
                    return
            else:
                known = self._rss_cached_seasons(media.tmdb_id) if media.tmdb_id else []
                if e is None or (known and s not in known):
                    return
            label = f"S{s:02d}E{e:02d}"
            self._rss_log("智能助手复核命中" if gap else "智能助手兜底命中", media.title, f"改用智能助手识别结果 {label}")
            return media, parsed, s, e, label

        label = f"S{season:02d}E{episode:02d}"
        cached = self._rss_cached_seasons(m.tmdb_id)
        if cached and season not in cached:
            seasons = "、".join(f"S{s:02d}" for s in cached)
            detail = f"RSS={label}，播放缓存季={seasons}"
            # 新季尚无播放缓存，TMDB 确认存在时正常放行。
            new_season = season > max(cached) and self._rss_tmdb_season_exists(m.tmdb_id, season)
            if new_season is None:
                deferred.add(key)
                self._rss_log("新一季待确认", m.title, f"{detail}，TMDB 季清单暂不可用，下轮重试")
                return
            if new_season:
                self._rss_log("新一季放行", m.title, f"{detail}，TMDB 存在该季")
            else:
                fixed = review(f"报文季号 {label} 与播放缓存季（{seasons}）不一致", cached)
                if key in deferred:
                    return
                if not fixed:
                    self._rss_skip("跳过季号不一致", m.title, f"{detail}，疑似分季策略不同", "季号不一致",
                                   f"资源: {m.title}\nRSS识别: {label}\n播放缓存季: {seasons}\n疑似分季策略不同，已跳过下载")
                    return
                m, meta, season, episode, label = fixed

        gap = self._rss_ep_gap_hit(m, season, episode)
        if gap is None:
            return m, meta, season, episode, label
        reason, _ = gap
        message = "已跳过下载（未开启智能助手复核）"
        if self._rss_ai_identify:
            fixed = review(reason + "，集号疑似异常，请复核并给出正确的季集", self._rss_cached_seasons(m.tmdb_id), gap=True)
            if fixed or key in deferred:
                return fixed
            message = "智能助手复核后集号仍异常，已跳过下载"
        self._rss_skip("跳过集号跨度异常", m.title, reason, "跳过集号异常",
                       f"资源: {m.title}\n识别: {label}\n{reason}\n{message}")

    def _rss_run_dedup_impl(self, sources: List[Tuple[str, bool]]):
        """洗版模式：播放进度低于阈值时，每集只提交所有源中发布最早的合格版本。"""
        candidates = {}  # dict 保留每个槽位首次出现的顺序，替换版本不改变提交顺序
        deferred = set()  # 本轮仍去重，落盘前撤回尚未获得识别或筛选机会的报文
        total_items = 0
        stop_event = self._stop_event
        for url, is_anibt in sources:
            if stop_event.is_set():
                logger.info("SC-RSS 收到停止信号，结束本轮")
                break
            feed = self._rss_feed_params(url)
            items = self._rss_parse(url)
            if not items:
                logger.info(f"SC-RSS 未获取到新报文: {url}")
                continue
            total_items += len(items)
            for item, title, key in self._rss_entries(items, stop_event, wash=True):
                if not self._rss_matches(item, title):
                    continue
                result = self._rss_wash_media(item, title, key, feed if is_anibt else None, deferred)
                if not result:
                    continue
                m, meta, season, episode, label = result
                progress = self._rss_ck(m, meta, season, episode)
                if episode is not None:
                    latest = self._rss_latest_watched_ep(m.tmdb_id, season)
                    if latest is not None and episode < latest:
                        self._rss_skip("跳过旧集", m.title, f"{label} 已看到 E{latest:02d}，跳过更早的集", "跳过旧集",
                                       f"{m.title} {label} 已看到第{latest}集，跳过旧集")
                        continue
                if progress["s"]:
                    self._rss_skip("跳过", m.title, progress["r"], "跳过", f"{m.title} {label} {progress['r']}")
                    continue
                # 规则筛选必须早于同集版本选择，否则较早的违规版本会挤掉合格版本。
                allowed = self._rss_rule_pass(item, m)
                if allowed is None:
                    deferred.add(key)
                if not allowed:
                    continue
                if stop_event.is_set():
                    break
                if not m.tmdb_id:
                    slot = ("enclosure", key)
                elif episode is None:
                    slot = ("movie", m.tmdb_id)
                else:
                    slot = (m.tmdb_id, season, episode)
                wash_key = self._rss_wash_key(slot)
                if wash_key and wash_key in self._rss_washed:
                    self._rss_log("洗版跳过", m.title, f"{label} 已洗版下载过")
                    continue
                ts = self._rss_pubts(item)
                if slot in candidates:
                    if not self._rss_earlier(ts, candidates[slot][0]):
                        self._rss_log("洗版去重跳过", m.title, f"{label} 已有更早版本")
                        continue
                    self._rss_log("洗版替换", m.title, f"{label} 选用更早发布版本")
                candidates[slot] = ts, item, key, m, meta, label, wash_key
        logger.info(f"SC-RSS 报文处理完成：获取 {total_items} 条，过滤后剩余 {len(candidates)} 条待处理")
        for _, item, key, m, meta, label, wash_key in candidates.values():
            if stop_event.is_set():
                break
            if not self._rss_submit(item, key, meta, stop_event, m, label, wash_key):
                break
        # 停止时仅延后尚未提交的预留；成功和失败的报文已由 finish 标记为 resolved。
        if stop_event.is_set():
            self._rss_finalize_unresolved()
        else:
            self._rss_finalize(deferred)
        self._rss_save_dedup()

    def _rss_submit(self, item, key, meta, stop_event, media=None, label="", wash_key="") -> bool:
        """提交已过规则的资源。仅在取消提交时返回 False，通知异常不影响下载结果。"""
        title = item.get("title", "")
        wash = media is not None
        success = (self._rss_dl_add(item, media, meta, rule_checked=True) if wash
                   else self._rss_add_direct(item, rule_checked=True))
        if success:
            if wash:
                self._rss_finish(key, RssOutcome.SUCCESS, wash_key=wash_key or "",
                                 title=str(getattr(media, "title", "") or ""))
                self._rss_log("下载", media.title)
            else:
                self._rss_log("下载", title)
                self._rss_finish(key, RssOutcome.SUCCESS)
        elif stop_event.is_set():
            self._rss_finish(key, RssOutcome.DEFERRED)
            return False
        else:
            # 下载器离线等失败应撤销去重并重试，达到上限后才永久跳过。
            retry = self._rss_finish(key, RssOutcome.FAILED)
            reason = "推送下载器失败" if wash else "添加下载器失败"
            reason += "，下一轮重试" if retry else f"，已连续失败 {self._rss_fail_max} 次，不再重试"
            self._rss_log("下载失败", title, reason)
        if self._rss_ntf:
            try:
                if success:
                    text = self._rss_notify_text(item, meta, media, label) if wash else self._rss_notify_text(item, meta)
                    self.post_message(title="SC-RSS 已添加下载", text=text)
                else:
                    name = f"{media.title} {label}" if wash else title
                    self.post_message(title="SC-RSS 添加失败", text=f"名称: {name}")
            except Exception as exc:
                logger.warning(f"SC-RSS 下载{'成功' if success else '失败'}后的通知失败: {exc}")
        return True

    @staticmethod
    def _rss_wash_key(dedup_key) -> Optional[str]:
        """生成持久化洗版槽位键。
        电视剧 (tmdb_id, season, episode) -> "{tmdbid}:SxxExx"；
        电影 ("movie", tmdb_id) -> "{tmdbid}:M"；其余返回 None。"""
        if isinstance(dedup_key, tuple) and len(dedup_key) == 3 and not isinstance(dedup_key[0], str):
            return PlaybackKey.tv_episode(*dedup_key).serialize()
        if isinstance(dedup_key, tuple) and len(dedup_key) == 2 and dedup_key[0] == "movie":
            return PlaybackKey.movie(dedup_key[1]).serialize()
        return None

    @staticmethod
    def _rss_pubts(item: dict) -> float:
        """从 RSS 条目解析发布时间戳，无法解析时返回 +inf（视为最晚）。"""
        for key in ("pubdate", "pub_date", "published", "date", "updated"):
            v = item.get(key)
            if not v:
                continue
            if isinstance(v, datetime):
                # RssHelper 解析结果通常已是带时区的 datetime，直接取时间戳
                try:
                    return v.timestamp()
                except (OverflowError, OSError, ValueError):
                    continue
            if isinstance(v, (int, float)):
                return float(v)
            s = str(v).strip()
            for fmt in ("%a, %d %b %Y %H:%M:%S %z", "%a, %d %b %Y %H:%M:%S %Z",
                        "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S",
                        "%Y-%m-%d %H:%M:%S%z", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt).timestamp()
                except (ValueError, TypeError):
                    continue
            # 兜底：ISO 格式（如 2022-10-15 14:02:54+08:00）
            try:
                return datetime.fromisoformat(s).timestamp()
            except (ValueError, TypeError):
                continue
        return float("inf")

    @staticmethod
    def _rss_earlier(ts_a: float, ts_b: float) -> bool:
        """ts_a 是否比 ts_b 更早发布。"""
        return ts_a < ts_b

    @staticmethod
    def _load_rss_fail(raw: Any) -> Dict[str, int]:
        """兼容入口：由 RSS 状态模型清洗失败计数数据。"""
        state = RssState()
        state.load([], {}, raw)
        return state.failures

    @staticmethod
    def _load_rss_washed(raw: Any) -> Dict[str, str]:
        """载入洗版记录，统一成 {tmdbid:SxxExx: 媒体标题}。

        兼容三种历史形态：新版 dict（键 -> 标题）、旧版键列表、以及带 k/t 字段的
        字典列表。旧数据没有标题时存空串，页面展示再回退到识别缓存里的标题。
        """
        state = RssState()
        state.load([], raw, {})
        return state.washed

    def _resolve_washed_titles(self, tmdb_ids: List[str]) -> Dict[str, str]:
        """按 TMDB ID 查询媒体标题，供下载历史缺失的旧洗版记录补标题（最多 10 个）。"""
        result: Dict[str, str] = {}
        try:
            module = self.chain.modulemanager.get_running_module("TheMovieDbModule")
        except Exception:
            module = None
        if not module:
            return result
        for raw in tmdb_ids:
            try:
                tid = int(raw)
            except (TypeError, ValueError):
                continue
            for mtype in (MediaType.TV, MediaType.MOVIE):
                try:
                    info = module.recognize_media(meta=None, mtype=mtype,
                                                  media_source=MediaSource.TMDB,
                                                  media_id=str(tid))
                except Exception:
                    info = None
                title = str(getattr(info, "title", "") or "").strip()
                if title:
                    result[raw] = title
                    break
        return result

    def _backfill_washed_titles(self) -> int:
        """为旧版洗版记录补齐媒体标题。

        旧数据只保存 `tmdbid:SxxExx`，页面只能显示「TMDB 数字」。这里用下载历史
        （下载时已写入 media_id + 标题）反查一次并落盘；查不到的记录保持空标题，
        页面仍回退到识别缓存。只在存在缺标题的记录时执行。
        """
        pending = {str(parsed.tmdb_id) for key, title in self._rss_washed.items()
                   if not str(title or "").strip()
                   and (parsed := PlaybackKey.parse(key)) is not None}
        pending = {item for item in pending if item.isdigit()}
        if not pending:
            return 0
        found: Dict[str, str] = {}
        try:
            from app.db import ScopedSession
            from app.db.models.downloadhistory import DownloadHistory

            sess = ScopedSession()
            try:
                ids = sorted(pending)
                for start in range(0, len(ids), 200):
                    chunk = ids[start:start + 200]
                    rows = sess.query(DownloadHistory.media_id, DownloadHistory.title).filter(
                        DownloadHistory.media_source == "themoviedb",
                        DownloadHistory.media_id.in_(chunk),
                    ).order_by(DownloadHistory.id.desc()).all()
                    for media_id, title in rows:
                        tid = str(media_id or "").strip()
                        text = str(title or "").strip()
                        if tid and text and tid not in found:
                            found[tid] = text
            finally:
                sess.close()
        except Exception as exc:
            logger.warning(f"SC-RSS 洗版记录标题回填失败: {exc}")
            return 0
        # 下载历史里也没有（记录被清理等）时，按 TMDB ID 直接查一次标题；
        # 查不到的记进 miss 列表，避免每次重载都重复请求 TMDB。
        missed = {str(x) for x in (self.get_data("rss_washed_title_miss") or []) if x}
        unresolved = sorted(pending - set(found) - missed)
        if unresolved:
            attempted = unresolved[:10]
            resolved = self._resolve_washed_titles(attempted)
            found.update(resolved)
            failed = [x for x in attempted if x not in resolved]
            if failed:
                self.save_data("rss_washed_title_miss", sorted(missed | set(failed)))
        updated = 0
        with self._rss_lk:
            for key, title in list(self._rss_washed.items()):
                if str(title or "").strip():
                    continue
                parsed = PlaybackKey.parse(key)
                text = found.get(str(parsed.tmdb_id)) if parsed else None
                if text:
                    self._rss_washed[key] = text
                    updated += 1
        if updated:
            self._rss_save_dedup()
            logger.info(f"SC-RSS 已为 {updated} 条洗版记录补齐媒体标题")
        return updated

    def _sync_rss_state_from_data(self) -> None:
        """把内存去重容器与插件数据对齐。

        页面上的「清除已处理报文 / 清除洗版记录」由另一插件实例处理时，调度线程
        里的内存副本不会自动更新，若不重新载入会出现「清了还在跳过」的假象。
        """
        with self._rss_lk:
            self._make_rss_state().load(
                self.get_data("rss_seen") or [], self.get_data("rss_washed"),
                self.get_data("rss_fail_count"))

    def _rss_save_dedup(self, *, save_seen: bool = True, save_washed: bool = True) -> None:
        """裁剪并持久化 RSS 去重容器。

        _rss_seen / _rss_washed 用 dict 保留插入顺序，超限时丢弃最早记录；
        旧实现用 set 转 list 后切片，丢弃的是随机记录，会导致老资源重复下载。
        洗版记录同时保存媒体标题，页面无需再依赖识别缓存即可显示可读标题。
        页面清除操作仅写入指定范围，避免用未载入的内存状态覆盖其他历史。
        """
        while True:
            with self._rss_lk:
                state = self._make_rss_state()
                version = state.version
                snapshots = state.snapshot()
            seen_snapshot, washed_snapshot, fail_snapshot = snapshots
            if save_seen:
                self.save_data("rss_seen", seen_snapshot)
                self.save_data("rss_fail_count", fail_snapshot)
            if save_washed:
                self.save_data("rss_washed", washed_snapshot)
            with self._rss_lk:
                current = self._make_rss_state()
                if current is state and current.version == version:
                    break

    def _rss_proc_impl(self, url: str):
        """普通模式（未开启洗版）：不做 TMDB 识别，直接添加种子到下载器。
        去重由 _rss_seen（enclosure 有序集合，持久化）保证，避免重复添加同一个种子。"""
        stop_event = self._stop_event
        if stop_event.is_set():
            return
        items = self._rss_parse(url)
        if stop_event.is_set():
            return
        if not items:
            logger.info(f"SC-RSS 未获取到新报文: {url}")
            return
        url_new = 0
        url_filtered = 0
        deferred = set()
        for item, title, key in self._rss_entries(items, stop_event):
            url_new += 1
            if not self._rss_matches(item, title):
                continue
            url_filtered += 1
            # 未开启洗版：跳过 TMDB 识别，仅本地解析标题用于通知的类别/质量（不调用 TMDB）
            meta = MetaInfo(title=title)
            if stop_event.is_set():
                deferred.add(key)
                break
            allowed = self._rss_rule_pass(item)
            if allowed is None or stop_event.is_set():
                deferred.add(key)
                continue
            if allowed and not self._rss_submit(item, key, meta, stop_event):
                break
        self._rss_finalize(deferred)
        logger.info(f"SC-RSS [{url}] 获取到 {url_new} 个新报文，过滤后剩余 {url_filtered} 个")
        self._rss_save_dedup()

    def _rss_ck(self, m, meta: MetaInfo, season: Optional[int] = None, episode: Optional[int] = None) -> dict:
        """检查 RSS 资源对应媒体是否已达到洗版跳过条件。"""
        if not m.tmdb_id:
            return {"s": False, "r": "no tmdb"}
        movie = getattr(m, "type", None) != MediaType.TV and season is None and episode is None
        if movie:
            key = PlaybackKey.movie(m.tmdb_id)
        else:
            # 电视剧优先使用 MP 剧集解析结果，缺失时回退 MediaInfo/MetaInfo。
            s = season if season is not None else (m.season or meta.begin_season)
            e = episode if episode is not None else meta.begin_episode
            if not e:
                return {"s": False, "r": "no ep"}
            key = PlaybackKey.tv_episode(m.tmdb_id, s or 1, e)
        with self._pb_lock:
            matches = [r for r in self._pb if PlaybackKey.parse(r.get("k")) == key]
            if not matches:
                return {"s": False, "r": "无记录(触发洗版)"}
            p = max(playback_progress(r.get("p")) for r in matches)
            if not movie and not self._rss_wash_mode:
                return {"s": False, "r": f"{p:.1f}%(洗版关闭)"}
            skip = p >= self._rss_th
            return {"s": skip, "r": f"{'≥' if skip else '<'}{self._rss_th}%({p:.1f}%)"}

    def _rss_latest_watched_ep(self, tmdb_id, season) -> Optional[int]:
        """洗版模式：查找某剧某季在播放缓存中“已有播放记录”的最大集号。

        用于跳过旧集：若缓存中已有第 10 集的播放记录，说明用户已看到第 10 集，
        则该季 1-9 集无需再洗版下载。只要该集存在任意播放记录（不论进度）即计入，
        因为“有记录”本身就代表已获取过更新的集。

        返回最大已观看集号；无任何记录返回 None。"""
        if not tmdb_id or season is None:
            return None
        with self._pb_lock:
            return max((key.episode for key in self._rss_tv_keys(tmdb_id)
                        if key.season == int(season)), default=None)

    def _rss_tv_keys(self, tmdb_id):
        """调用方在持有播放缓存锁期间遍历。"""
        for record in self._pb:
            key = PlaybackKey.parse(record.get("k"))
            if key and key.kind == PlaybackKind.TV and key.tmdb_id == int(tmdb_id):
                yield key

    def _rss_ep_gap_hit(self, media, season: Optional[int], episode: Optional[int]):
        """集号跨度保护判定。

        识别集号比播放缓存中该季最新集数大出 _rss_ep_gap 集（含）时命中，返回
        (风险说明, 该季已缓最新集号)；未命中、未开启（阈值为 0）或无法判定时返回 None。

        用于识别「绝对集号被误当成季内集号」这类异常资源：命中后默认跳过下载，
        开启智能助手识别兜底时先交给智能助手复核。该季在播放缓存中没有任何记录时
        不做判定（新一季可能尚未开始观看）。
        """
        if self._rss_ep_gap <= 0 or season is None or episode is None:
            return None
        tmdb_id = getattr(media, "tmdb_id", None)
        if not tmdb_id:
            return None
        try:
            season = int(season)
            episode = int(episode)
        except (TypeError, ValueError):
            return None
        known = self._rss_latest_watched_ep(tmdb_id, season)
        if known is None:
            return None
        known = int(known)
        if episode >= known + self._rss_ep_gap:
            return (f"识别集号 S{season:02d}E{episode:02d} 超过播放缓存该季最新集 "
                    f"E{known:02d} 达 {episode - known} 集（≥{self._rss_ep_gap} 集）", known)
        return None

    def _rss_cached_seasons(self, tmdb_id: int) -> List[int]:
        """获取指定电视剧在播放缓存中已有记录的季号列表。"""
        if not tmdb_id:
            return []
        with self._pb_lock:
            seasons = {key.season for key in self._rss_tv_keys(tmdb_id)}
        return sorted(seasons)

    @staticmethod
    def _normalize_api_media_name(name: str) -> str:
        """规范化媒体名称，用于让同一媒体的不同集共享缓存。"""
        return re.sub(r"[\W_]+", "", str(name or "").strip().casefold(), flags=re.UNICODE)

    @classmethod
    def _api_recognize_cache_key_from_name(cls, name: str) -> str:
        """根据媒体名称生成标题级独立缓存键。"""
        return cls._normalize_api_media_name(name)

    @classmethod
    def _api_recognize_cache_key(cls, meta: MetaInfo) -> str:
        """根据解析名称生成标题级独立缓存键，忽略媒体类型、季号和集号差异。"""
        return cls._api_recognize_cache_key_from_name(getattr(meta, "name", ""))

    @classmethod
    def _normalize_api_cache_key(cls, key: str, name: str = "") -> str:
        """将旧版带媒体类型、季集字段的缓存键迁移为标题级缓存键。"""
        parts = str(key or "").strip().split("|")
        # 旧键格式为“媒体类型|名称|年份|季号|TMDBID”，仅保留名称，忽略其余字段。
        raw_name = str(name or "").strip() or (parts[1] if len(parts) > 1 else parts[0])
        return cls._api_recognize_cache_key_from_name(raw_name)

    def _load_api_recognize_cache(self) -> List[dict]:
        return self._load_title_cache("api_recognize_cache", self._api_recognize_cache_max, negative=True)

    def _load_api_recognize_success_cache(self) -> List[dict]:
        return self._load_title_cache("api_recognize_success_cache", self._api_recognize_success_cache_max)

    def _load_title_cache(self, storage: str, limit: int, *, negative: bool = False) -> List[dict]:
        """按标题保留首次出现的记录，只迁移负缓存的旧键并清除其中混入的正缓存。"""
        raw = self.get_data(storage) or []
        if not isinstance(raw, list):
            return []
        entries = {}
        required = "negative" if negative else "tmdb_id"
        for item in raw:
            if not isinstance(item, dict) or not item.get(required):
                continue
            key = str(item.get("key") or "").strip()
            if not key:
                continue
            name = str(item.get("name") or "").strip()
            if negative:
                key = self._normalize_api_cache_key(key, name)
                entries.setdefault(key, {"key": key, "name": name, "negative": True})
            elif key not in entries:
                entries[key] = self._success_entry(key, name, item.get("media_type"), item.get("title"),
                                                   item.get("year"), item["tmdb_id"])
        cache = list(entries.values())[-limit:]
        if cache != raw:
            self.save_data(storage, cache)
        return cache

    @staticmethod
    def _success_entry(key, name, media_type, title, year, tmdb_id) -> dict:
        return {"key": key, "name": str(name or "").strip(), "media_type": media_type,
                "title": str(title or "").strip(), "year": str(year or "").strip() or None,
                "tmdb_id": int(tmdb_id)}

    def _store_title_entry(self, storage: str, entry: dict, limit: int) -> int:
        """同键移到末尾，锁内替换列表，锁外持久化独立快照。"""
        attr = "_" + storage
        with self._api_recognize_cache_lock:
            cache = [item for item in getattr(self, attr) if item.get("key") != entry["key"]]
            cache.append(entry)
            snapshot = cache[-limit:]
            setattr(self, attr, list(snapshot))
        self.save_data(storage, snapshot)
        return len(snapshot)

    @classmethod
    def _media_name_candidates(cls, media: Any) -> List[str]:
        """收集 TMDB 结果里可用于比对的全部名称（标题、原名、别名）。"""
        attrs = ("title", "en_title", "original_title", "hk_title", "tw_title", "sg_title", "original_name")
        names = [getattr(media, attr, None) for attr in attrs]
        names.extend(getattr(media, "names", None) or [])
        return [str(value) for value in names if value]

    @classmethod
    def _media_name_matches(cls, parsed_name: str, media: Any) -> bool:
        """判断解析名称与 TMDB 结果是否指向同一部作品。

        智能助手兜底时 LLM 可能给出与资源无关的 TMDB ID（实测把「青之箱」判成
        「华氏风云」258780），一旦写入识别成功缓存，该标题后续所有报文都会持续
        命中错误媒体。这里用「解析名称必须与 TMDB 标题/原名/别名之一互相包含」
        做兜底校验。与缓存键共用 Unicode 规范化，保留假名等文字，名称为空时拒绝。
        """
        target = cls._normalize_api_media_name(parsed_name)
        if not target:
            return False
        names = map(cls._normalize_api_media_name, cls._media_name_candidates(media))
        return any(target in name or name in target for name in names if name)

    def _save_api_success_cache(self, key: str, name: str, media: MediaInfo) -> None:
        """保存一次识别成功结果到独立正缓存，超过 100 条时覆盖最早记录。

        写入前做名称一致性校验：解析名称与 TMDB 结果完全对不上时拒绝写入，
        避免错误识别结果被缓存后长期污染同一标题的所有报文。
        """
        if not key or not media or not media.tmdb_id:
            return
        if not self._media_name_matches(name, media):
            logger.warning(f"SC-RSS 拒绝写入识别成功缓存（名称不一致）: {name} -> "
                           f"TMDB={media.tmdb_id} 《{media.title}》")
            return
        media_type = media.type.value if hasattr(media.type, "value") else str(media.type or "")
        entry = self._success_entry(key, name, media_type, media.title, media.year, media.tmdb_id)
        count = self._store_title_entry("api_recognize_success_cache", entry, self._api_recognize_success_cache_max)
        logger.info(f"SC-RSS 写入识别成功独立缓存（{count}/{self._api_recognize_success_cache_max}）: "
                    f"{name} -> TMDB={media.tmdb_id} 《{media.title}》")

    @staticmethod
    def _cached_media(meta, entry: dict, *, local_type: MediaType | None = None) -> MediaInfo:
        """独立缓存与宿主缓存使用相同的 TMDB 身份，类型缺失时各自指定回退值。"""
        local = local_type is not None
        media_type = (entry.get("type") or local_type) if local else entry.get("media_type")
        if local or isinstance(media_type, str):
            try:
                media_type = MediaType(media_type)
            except (TypeError, ValueError):
                media_type = local_type or MediaType.UNKNOWN
        year = str(entry.get("year") or "") if local else entry.get("year")
        tmdb_id = int(entry["id" if local else "tmdb_id"])
        media = MediaInfo(media_source=MediaSource.TMDB, media_id=str(tmdb_id), tmdb_id=tmdb_id,
                          type=media_type or MediaType.UNKNOWN, title=entry.get("title") or getattr(meta, "name", ""),
                          year=year or None, season=getattr(meta, "begin_season", None))
        media.recognize_cache_hit = True
        return media

    def _get_api_success_cache_media(self, cache_key: str, meta: MetaInfo) -> Optional[MediaInfo]:
        """命中识别成功独立缓存时直接重建媒体信息，不调用 TMDB API。"""
        if not cache_key:
            return None
        with self._api_recognize_cache_lock:
            entry = next((item for item in reversed(self._api_recognize_success_cache)
                          if item.get("key") == cache_key), None)
        if not entry or not entry.get("tmdb_id"):
            return None
        # 同名不同年份（如 Alien 1979 / 2017）不能共用缓存，年份冲突时视为未命中
        meta_year = str(getattr(meta, "year", "") or "").strip()
        entry_year = str(entry.get("year") or "").strip()
        if meta_year and entry_year and meta_year != entry_year:
            return None
        try:
            return self._cached_media(meta, entry)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _get_tmdb_local_cache_media(meta: MetaInfo) -> Optional[MediaInfo]:
        """从 MoviePilot 本地识别缓存直接重建媒体信息，不调用 TMDB API。"""
        original_type = getattr(meta, "type", None)
        try:
            from app.modules.themoviedb.cache import TmdbCache

            candidates = (MediaType.TV, MediaType.MOVIE, MediaType.UNKNOWN)
            cache = TmdbCache()
            for media_type in sorted(candidates, key=lambda mt: mt != original_type):
                meta.type = media_type
                cached = cache.get(meta)
                if isinstance(cached, dict) and cached.get("id"):
                    return SpaceCleaner._cached_media(meta, cached, local_type=media_type)
        except Exception as exc:
            logger.warning(f"SC-RSS 读取 MoviePilot 本地识别缓存失败: {exc}")
        finally:
            meta.type = original_type
        return None

    def _complete_media_by_tmdbid(self, meta: MetaInfo, media: MediaInfo) -> MediaInfo:
        """缓存命中后按 tmdb_id 补全媒体详情，并让 MoviePilot 的季集修正逻辑生效。

        独立正缓存与 MoviePilot 本地识别缓存只保存 tmdb_id、标题、年份等精简字段，
        据此重建的 MediaInfo 缺少 genre_ids、seasons、number_of_seasons 等详情；
        而 MoviePilot 生态里的季集修正（例如把动画的绝对集号 "- 79" 分离成 S04E13
        的插件，通过 TMDB 模块构建 MediaInfo 时的 set_category 钩子生效）依赖这些
        详情字段。若缓存命中后直接返回精简 MediaInfo，季集就会停留在报文解析出的
        绝对集号，与 MoviePilot 入库时的季集不一致。

        因此电视剧命中缓存后，用 tmdb_id 调用 TMDB 模块按 ID 查询一次详情
        （不是按名称搜索识别，开销远小于重新识别），复用 MoviePilot 的标准构建流程，
        同时让季集修正作用在同一个 meta 上。补全失败时保留精简结果，不影响下载。
        """
        try:
            if not media or not getattr(media, "tmdb_id", None):
                return media
            if getattr(media, "type", None) != MediaType.TV:
                # 电影无季集换算需求，无需额外请求详情
                return media
            tmdb_module = self.chain.modulemanager.get_running_module("TheMovieDbModule")
            if not tmdb_module:
                return media
            before = (meta.begin_season, meta.begin_episode)
            # v3 按 ID 查询：原 tmdbid 参数已移除，改为 media_source + media_id 成对传入
            full = tmdb_module.recognize_media(meta=meta, mtype=MediaType.TV,
                                               media_source=MediaSource.TMDB,
                                               media_id=str(int(media.tmdb_id)))
            if not full:
                self._rss_log("详情补全失败", getattr(media, "title", ""),
                              f"TMDB={media.tmdb_id} 未取到详情，沿用缓存精简信息")
                return media
            after = (meta.begin_season, meta.begin_episode)
            if after != before:
                self._rss_log("季集修正", getattr(full, "title", ""),
                              f"缓存命中后按 TMDB 详情修正 "
                              f"S{before[0] or 1:02d}E{before[1] or 0:02d} -> "
                              f"S{after[0] or 1:02d}E{after[1] or 0:02d}")
            return full
        except Exception as exc:
            self._rss_log("详情补全异常", getattr(media, "title", ""), str(exc))
            return media

    def _has_api_negative_cache(self, key: str) -> bool:
        """判断是否已有该解析名称的 TMDB 识别失败缓存。"""
        if not key:
            return False
        with self._api_recognize_cache_lock:
            for index in range(len(self._api_recognize_cache) - 1, -1, -1):
                entry = self._api_recognize_cache[index]
                if entry.get("key") != key or not entry.get("negative"):
                    continue
                self._api_recognize_cache.append(self._api_recognize_cache.pop(index))
                return True
        return False

    def _save_api_negative_cache(self, key: str, name: str) -> None:
        """保存一次 TMDB 官方 API 识别失败结果，负缓存上限 _api_recognize_cache_max 条。"""
        if not key:
            return
        entry = {"key": key, "name": str(name or "").strip(), "negative": True}
        count = self._store_title_entry("api_recognize_cache", entry, self._api_recognize_cache_max)
        logger.info(f"SC-RSS 写入 TMDB API 失败独立缓存（{count}/{self._api_recognize_cache_max}）: {name}")

    # ==================== AniBT 源解析与识别（优先） ====================

    _ANIBT_URL_HINTS = ("anibt.net", "anibt.moe")
    # 番剧标题里的季次标记与年份后缀，识别 TMDB 剧集主条目时先去掉
    _ANIBT_SEASON_SUFFIX = re.compile(
        r"\s*(?:第\s*[0-9一二三四五六七八九十]+\s*[季期部]"
        r"|(?:the\s+)?\d{1,2}\s*(?:st|nd|rd|th)\s+season"
        r"|season\s*\d{1,2}|part\s*\d{1,2}|cour\s*\d{1,2}"
        r"|\(\s*(?:19|20)\d{2}\s*\))\s*$", re.IGNORECASE)
    # AniBT 报文描述首行：<strong>中文名 / 原名</strong> · 集号 · v1
    _ANIBT_DESC_RE = re.compile(
        r"<strong>(?P<titles>.+?)</strong>\s*(?:·\s*(?P<ep>[^·<]+?)\s*·)?",
        re.IGNORECASE | re.DOTALL)

    @classmethod
    def _is_anibt_url(cls, url: str) -> bool:
        """判断 RSS 链接是否属于 AniBT（用于自动分栏与 AniBT 专用识别）。"""
        raw = (url or "").strip()
        try:
            host = (urlsplit(raw).hostname or "").lower()
        except Exception:
            host = ""
        if not host:
            low = raw.lower()
            return any(h in low for h in cls._ANIBT_URL_HINTS)
        return any(host == h or host.endswith("." + h) for h in cls._ANIBT_URL_HINTS)

    @staticmethod
    def _rss_feed_params(url: str) -> dict:
        """解析 RSS 链接里的查询参数。

        AniBT 番剧 RSS 形如 `/rss/anime.xml?bgmId=515759&episode=3`：
        bgmId 锁定番剧（Bangumi 每季一个条目，等于锁定到哪一季），episode 是数字集数精确匹配。
        """
        params: Dict[str, Any] = {}
        try:
            pairs = parse_qs(urlsplit(url or "").query, keep_blank_values=False)
        except Exception:
            return params

        aliases = {"bgmId": ("bgmId", "bangumiId"), "episode": ("episode",),
                   "groupSlug": ("groupSlug", "subgroupSlug", "subgroupid")}
        for key, names in aliases.items():
            values = (pairs[name][0].strip() for name in names if pairs.get(name))
            value = next(filter(None, values), "")
            if key == "groupSlug" and value:
                params[key] = value
            elif value.isdigit():
                params[key] = int(value)
        return params

    def _rss_split_urls(self) -> bool:
        """把「其他 RSS」里残留的 AniBT 链接迁移到「AniBT RSS」栏，返回是否发生迁移。"""
        other = [u.strip() for u in (self._rss_urls or "").split("\n") if u.strip()]
        anibt = [u.strip() for u in (self._rss_urls_anibt or "").split("\n") if u.strip()]
        moved = [u for u in other if self._is_anibt_url(u)]
        if not moved:
            return False
        remain = [u for u in other if not self._is_anibt_url(u)]
        for url in moved:
            if url not in anibt:
                anibt.append(url)
        self._rss_urls = "\n".join(remain)
        self._rss_urls_anibt = "\n".join(anibt)
        logger.info(f"SC-RSS 已把 {len(moved)} 个 AniBT 链接拆分到「AniBT RSS」栏")
        return True

    def _rss_sources(self) -> List[Tuple[str, bool]]:
        """返回 [(RSS 链接, 是否 AniBT 源)]，AniBT 源排在最前（识别优先、先下先洗版）。"""
        return [(url, field_is_anibt or self._is_anibt_url(url))
                for raw, field_is_anibt in ((self._rss_urls_anibt, True), (self._rss_urls, False))
                for line in (raw or "").split("\n") if (url := line.strip())]

    # ---------- 映射缓存 ----------

    def _load_anibt_cache(self) -> None:
        """载入 AniBT/TMDB 映射缓存（番剧包、bgmId→TMDB 剧集、TMDB 季/集清单）。"""
        raw = self.get_data("rss_anibt_cache") or {}
        if not isinstance(raw, dict):
            raw = {}

        def _slice(key: str, limit: int) -> Dict[str, Any]:
            value = raw.get(key)
            if not isinstance(value, dict):
                return {}
            return dict(list(value.items())[-limit:])

        self._rss_anibt_packs = _slice("packs", self._ANIBT_PACK_MAX)
        self._rss_anibt_shows = _slice("shows", self._ANIBT_SHOW_MAX)
        self._rss_tmdb_seasons = _slice("seasons", self._ANIBT_TMDB_SEASON_MAX)
        self._rss_tmdb_episodes = _slice("eps", self._ANIBT_TMDB_EP_MAX)
        self._rss_tmdb_seasons_at = _slice("seasons_at", self._ANIBT_TMDB_SEASON_MAX)
        self._rss_tmdb_episodes_at = _slice("eps_at", self._ANIBT_TMDB_EP_MAX)
        if raw.get("identity_version") != self._ANIBT_IDENTITY_CACHE_VERSION:
            # 旧版 rt: 包混合前三个候选的标题，其派生 shows 已无法追溯来源。
            # 只重建这两类身份缓存，保留直接按 bgmId 查询的资料和用户播放/下载状态。
            self._rss_anibt_packs = {
                key: pack for key, pack in self._rss_anibt_packs.items()
                if key.startswith("bgm:")
            }
            self._rss_anibt_shows = {}
            self._save_anibt_cache(force=True)

    def _save_anibt_cache(self, force: bool = False) -> None:
        """落盘 AniBT/TMDB 映射缓存，超出上限时丢弃最早的条目。

        一轮 RSS 刷新里映射缓存可能被更新几十次，运行中只标记待落盘（避免每条报文
        都写一次插件数据），在 `_rss_run` 结束时统一保存一次。
        """
        self._rss_anibt_dirty = True
        if not force and self._rss_busy:
            return
        try:
            self.save_data("rss_anibt_cache", {
                "identity_version": self._ANIBT_IDENTITY_CACHE_VERSION,
                "packs": dict(list(self._rss_anibt_packs.items())[-self._ANIBT_PACK_MAX:]),
                "shows": dict(list(self._rss_anibt_shows.items())[-self._ANIBT_SHOW_MAX:]),
                "seasons": dict(list(self._rss_tmdb_seasons.items())[-self._ANIBT_TMDB_SEASON_MAX:]),
                "eps": dict(list(self._rss_tmdb_episodes.items())[-self._ANIBT_TMDB_EP_MAX:]),
                "seasons_at": {key: self._rss_tmdb_seasons_at[key]
                               for key in list(self._rss_tmdb_seasons)[-self._ANIBT_TMDB_SEASON_MAX:]
                               if key in self._rss_tmdb_seasons_at},
                "eps_at": {key: self._rss_tmdb_episodes_at[key]
                           for key in list(self._rss_tmdb_episodes)[-self._ANIBT_TMDB_EP_MAX:]
                           if key in self._rss_tmdb_episodes_at},
            })
            self._rss_anibt_dirty = False
        except Exception as exc:
            logger.warning(f"SC-RSS 保存 AniBT 映射缓存失败: {exc}")

    # ---------- AniBT 番剧信息 ----------

    @staticmethod
    def _pack_from_anibt_anime(anime: dict) -> dict:
        """把 AniBT 的番剧对象整理成识别用的番剧包（bgmId/标题/季年份/首播日）。"""
        localized = anime.get("title") if isinstance(anime.get("title"), dict) else {}
        keys = ("chinese", "primary", "chineseTraditional", "japanese", "native", "english", "romaji")
        names = [localized.get(key) for key in keys] + [anime.get("titleRomaji")]
        titles = list(dict.fromkeys(text.strip() for text in names if isinstance(text, str) and text.strip()))
        # 首播日在不同接口里的形态不同：torrent-match 是嵌套 premiere{date,precision}，
        # seasons/anime 是扁平的 premiereDate/premierePrecision，两种都要兼容。
        premiere = anime.get("premiere") if isinstance(anime.get("premiere"), dict) else {}
        premiere_date = premiere.get("date") or anime.get("premiereDate")
        premiere_precision = premiere.get("precision") or anime.get("premierePrecision")
        bgm_raw = str(anime.get("bgmId") or "")
        return {
            "bgmId": int(bgm_raw) if bgm_raw.isdigit() else None,
            "animeId": anime.get("_id"),
            "titles": titles,
            "season": anime.get("season"),
            "seasonYear": anime.get("seasonYear"),
            "premiere": str(premiere_date)[:10] if premiere_date else None,
            "premierePrecision": premiere_precision,
            "episodes": anime.get("episodes"),
            "format": anime.get("format"),
        }

    def _rss_anibt_bgm_pack(self, bgm_id: int) -> Optional[dict]:
        """按 bgmId 查询 AniBT 番剧信息（官方标题、季年份、首播日），结果落缓存。

        Bangumi 每季一个独立条目、各有 bgmId，所以这里的 seasonYear/premiereDate 就是
        「该 bgmId 对应哪一季」的权威依据，用于把番剧锁定到正确的 TMDB 季。
        """
        try:
            bgm_id = int(bgm_id)
        except (TypeError, ValueError):
            return None
        key = f"bgm:{bgm_id}"
        cached = self._rss_anibt_packs.get(key)
        if cached:
            return cached
        base = (self._rss_anibt_base or "").strip().rstrip("/") or "https://anibt.net"
        try:
            resp = RequestUtils(timeout=15).get_json(f"{base}/api/seasons/anime?bgmId={bgm_id}")
        except Exception as exc:  # noqa: BLE001 - 外部站点异常不能中断整轮刷新
            self._rss_log("AniBT 番剧查询异常", str(bgm_id), str(exc))
            return None
        if not isinstance(resp, dict):
            return None
        data = resp.get("data") if isinstance(resp.get("data"), dict) else resp
        anime = next((item for week in data.get("byWeekday") or [] for item in week.get("animes") or []
                      if str(item.get("bgmId")) == str(bgm_id)), None)
        if anime is None:
            self._rss_log("AniBT 番剧未收录", str(bgm_id), "该 bgmId 没有可用的番剧信息")
            return None
        pack = self._pack_from_anibt_anime(anime)
        self._rss_anibt_packs[key] = pack
        self._save_anibt_cache()
        return pack

    def _rss_anibt_match_pack(self, rt: str) -> Optional[dict]:
        """用发布标题调用 AniBT torrent-match 解析番剧，返回番剧包（含 bgmId 与官方标题）。

        AniBT 源的识别优先使用该结果：先解析出番剧身份（bgmId + 官方标题），再交给 TMDB
        识别并按季年份/发布时间锁定季集，而不是等标题识别失败后才兜底。结果按原始标题
        缓存，同一轮内重复询问不再消耗调用次数；未开启、站点不可达、无匹配或已达单轮
        调用上限时返回 None。
        """
        if not self._rss_anibt_match or not rt:
            return None
        cache_key = f"rt:{self._normalize_api_media_name(rt)}"
        cached = self._rss_anibt_packs.get(cache_key)
        if cached:
            return cached
        if self._rss_anibt_calls >= self._rss_anibt_max:
            self._rss_log("AniBT 匹配跳过", rt, f"已达本轮调用上限 {self._rss_anibt_max} 次")
            return None
        base = (self._rss_anibt_base or "").strip().rstrip("/") or "https://anibt.net"
        url = f"{base}/api/animes/torrent-match"
        self._rss_anibt_calls += 1
        try:
            # 必须显式指定 JSON Content-Type：requests 不会用 json= 覆盖已设置的 Content-Type，
            # 而 RequestUtils 默认带的是 form-urlencoded，AniBT 会因此读不到请求体。
            resp = RequestUtils(timeout=15, content_type="application/json").post_json(
                url, json={"rawTitle": rt, "limit": 5})
        except Exception as exc:  # noqa: BLE001 - 外部站点异常不能中断整轮刷新
            self._rss_log("AniBT 匹配异常", rt, str(exc))
            return None
        decision = resp.get("decision") if isinstance(resp, dict) else None
        if not isinstance(decision, dict):
            return None
        # AniBT 的 manual 表示仍需人工确认，不能自动取首个候选。
        if decision.get("kind") != "auto":
            self._rss_log("AniBT 无匹配", rt, f"decision={decision.get('kind')}")
            return None
        candidates = resp.get("candidates") or []
        hit_id = decision.get("animeId")
        if not hit_id or not isinstance(candidates, list):
            return None
        selected = []
        for candidate in candidates:
            if not isinstance(candidate, dict) or not isinstance(candidate.get("anime"), dict):
                continue
            anime = candidate["anime"]
            if candidate.get("animeId") == hit_id or anime.get("_id") == hit_id:
                selected.append(candidate)
        if len(selected) != 1:
            self._rss_log("AniBT 匹配跳过", rt, "自动决策未对应唯一候选，回退通用识别")
            return None
        candidate = selected[0]
        anime = candidate["anime"]
        if any(value and value != hit_id for value in (candidate.get("animeId"), anime.get("_id"))):
            self._rss_log("AniBT 匹配跳过", rt, "候选 animeId 不一致，回退通用识别")
            return None
        bgm_ids = [str(value) for value in
                   (decision.get("bgmId"), candidate.get("bgmId"), anime.get("bgmId"))
                   if value is not None]
        if any(not value.isdigit() or int(value) <= 0 for value in bgm_ids) or len(set(bgm_ids)) > 1:
            self._rss_log("AniBT 匹配跳过", rt, "候选 bgmId 不一致，回退通用识别")
            return None
        # 其它候选是不同作品，不是选中作品的别名，不能参与后续 TMDB 识别。
        pack = self._pack_from_anibt_anime(anime)
        pack["animeId"] = hit_id
        if bgm_ids:
            pack["bgmId"] = int(bgm_ids[0])
        if not pack.get("titles"):
            return None
        self._rss_anibt_packs[cache_key] = pack
        self._save_anibt_cache()
        return pack

    def _rss_anibt_titles(self, rt: str) -> List[str]:
        """用发布标题调用 AniBT torrent-match，返回可用于 TMDB 识别的候选番剧标题。"""
        pack = self._rss_anibt_match_pack(rt)
        return list(pack.get("titles") or [])[:4] if pack else []

    # ---------- 报文提示 / TMDB 识别 / 季集映射 ----------

    @classmethod
    def _rss_anibt_item_hint(cls, item: dict) -> dict:
        """从 AniBT 报文描述里提取番剧标题、集号与 TMDB 链接提示。

        AniBT 描述首行固定为 `<strong>中文名 / 原名</strong> · 集号 · v1`；站点已匹配到
        TMDB 时会附带 `themoviedb.org/tv/<id>` 链接（可直接拿到 TMDB ID）。
        """
        desc = str(item.get("description") or "")
        hint: Dict[str, Any] = {}
        match = cls._ANIBT_DESC_RE.search(desc)
        if match:
            titles = [t.strip() for t in re.split(r"\s*/\s*", match.group("titles") or "") if t.strip()]
            if titles:
                hint["titles"] = titles
            ep_match = re.match(r"^(\d{1,4})", (match.group("ep") or "").strip())
            if ep_match:
                hint["episode"] = int(ep_match.group(1))
        tmdb_match = re.search(r"themoviedb\.org/(tv|movie)/(\d+)", desc, re.IGNORECASE)
        if tmdb_match:
            hint["media_type"] = tmdb_match.group(1).lower()
            hint["tmdb_id"] = int(tmdb_match.group(2))
        return hint

    @classmethod
    def _strip_season_suffix(cls, name: str) -> str:
        """去掉番剧标题里的季次标记与年份后缀，便于 TMDB 按标题识别剧集主条目。"""
        original = text = str(name or "").strip()
        while (base := cls._ANIBT_SEASON_SUFFIX.sub("", text).strip()) != text:
            text = base
        return text or original

    def _rss_tmdb_api(self):
        """取正在运行的 TMDB 模块内部 API（用于查季/集清单）。"""
        try:
            module = self.chain.modulemanager.get_running_module("TheMovieDbModule")
        except Exception:
            module = None
        return getattr(module, "tmdb", None) if module else None

    def _rss_anibt_show(self, bgm_id: Optional[int], titles: List[str],
                        tmdb_id: Optional[int] = None) -> Optional[MediaInfo]:
        """把 AniBT 番剧（bgmId + 官方标题）识别成 TMDB 剧集，结果按 bgmId/标题落缓存。"""
        if not titles and not tmdb_id:
            return None
        if bgm_id:
            key = f"bgm:{int(bgm_id)}"
        elif titles:
            key = f"t:{self._normalize_api_media_name(titles[0])}"
        else:
            key = f"tmdb:{int(tmdb_id)}"
        probe_title = titles[0] if titles else (str(bgm_id) if bgm_id else str(tmdb_id))
        cached = self._rss_anibt_shows.get(key)
        if cached and cached.get("tmdb_id"):
            if not tmdb_id or int(cached["tmdb_id"]) == int(tmdb_id):
                return MediaInfo(media_source=MediaSource.TMDB, media_id=str(int(cached["tmdb_id"])),
                                 type=MediaType.TV, title=cached.get("title") or probe_title,
                                 tmdb_id=int(cached["tmdb_id"]))
            self._rss_log("AniBT 映射冲突", probe_title,
                          f"缓存 TMDB={cached['tmdb_id']} 与报文 TMDB={tmdb_id} 不同，重新按明确 ID 查询")
            self._rss_anibt_shows.pop(key, None)
            self._save_anibt_cache()
        tmdb_module = self.chain.modulemanager.get_running_module("TheMovieDbModule")
        if not tmdb_module:
            self._rss_log("AniBT识别异常", probe_title, "TMDB 官方识别模块未运行")
            return None
        if tmdb_id:
            try:
                media = tmdb_module.recognize_media(meta=MetaInfo(title=probe_title), mtype=MediaType.TV,
                                                    media_source=MediaSource.TMDB,
                                                    media_id=str(int(tmdb_id)), cache=False)
                if media and self._tmdbid_of(media) == int(tmdb_id) and media.type == MediaType.TV:
                    self._rss_anibt_shows[key] = {"tmdb_id": int(media.tmdb_id), "title": media.title}
                    self._save_anibt_cache()
                    return media
            except Exception as exc:
                self._rss_log("AniBT识别异常", probe_title, f"按 TMDB ID 查询失败: {exc}")
            # 明确身份查询失败时交回通用识别，不能改用另一部同名作品覆盖这个映射。
            return None
        for base in dict.fromkeys(filter(None, map(self._strip_season_suffix, titles))):
            try:
                probe = MetaInfo(title=base)
                probe.type = MediaType.TV
                media = tmdb_module.recognize_media(meta=probe, cache=False)
            except Exception as exc:
                self._rss_log("AniBT识别异常", base, f"TMDB 查询失败: {exc}")
                continue
            if media and getattr(media, "tmdb_id", None) and getattr(media, "type", None) == MediaType.TV:
                self._rss_anibt_shows[key] = {"tmdb_id": int(media.tmdb_id), "title": media.title}
                self._save_anibt_cache()
                self._rss_log("AniBT番剧命中", base, f"TMDB={media.tmdb_id} 《{media.title}》")
                return media
        return None

    def _rss_tmdb_cached_list(self, cache: dict, cache_times: dict, key: str) -> list[dict] | None:
        """读取仍在有效期内的清单；旧无时间戳、时钟回退或无效时间戳均重新获取。"""
        cached = cache.get(key)
        stamp = cache_times.get(key)
        if not isinstance(cached, list) or isinstance(stamp, bool):
            return None
        try:
            age = time.time() - float(stamp)
        except (TypeError, ValueError, OverflowError):
            return None
        ttl = self._ANIBT_TMDB_CACHE_TTL if cached else self._ANIBT_TMDB_EMPTY_TTL
        return cached if 0 <= age < ttl else None

    @staticmethod
    def _rss_tmdb_store_list(cache: dict, cache_times: dict, key: str, items: list[dict], limit: int) -> None:
        """保存成功响应的清单和获取时间，内存数据与时间戳一起按上限裁剪。"""
        cache.pop(key, None)
        cache[key] = items
        cache_times[key] = time.time()
        while len(cache) > limit:
            oldest = next(iter(cache))
            cache.pop(oldest)
            cache_times.pop(oldest, None)

    def _rss_tmdb_show_seasons(self, tmdb_id: int) -> List[dict]:
        return self._rss_tmdb_list(int(tmdb_id)) or []

    def _rss_tmdb_season_exists(self, tmdb_id: int, season: int) -> bool | None:
        """TMDB 是否真的存在某一季。无法确认时返回 None，让本轮报文延后。

        用于区分「新一季开播」与「分季策略不同」：只有当 TMDB 剧集确实有该季时，
        才允许报文季号大于播放缓存季的资源继续下载；否则沿用跳过逻辑，
        避免把 Bangumi 的第二季误当成 TMDB 的 S02 入库。
        """
        if not tmdb_id or season is None:
            return False
        try:
            seasons = self._rss_tmdb_list(int(tmdb_id))
            if seasons is None:
                return None
            return any(int(item["season"]) == int(season) for item in seasons)
        except Exception as exc:
            self._rss_log("TMDB 季清单异常", str(tmdb_id), str(exc))
            return None

    def _rss_tmdb_season_episodes(self, tmdb_id: int, season: int) -> List[dict]:
        return self._rss_tmdb_list(int(tmdb_id), int(season)) or []

    def _rss_tmdb_list(self, tmdb_id: int, season: Optional[int] = None) -> list[dict] | None:
        """仅缓存有效清单（含空清单）。模块缺失、请求失败或无效响应返回 None。"""
        if season is None:
            cache, times, limit = self._rss_tmdb_seasons, self._rss_tmdb_seasons_at, self._ANIBT_TMDB_SEASON_MAX
            key, field, label = str(tmdb_id), "season", "季"
        else:
            cache, times, limit = self._rss_tmdb_episodes, self._rss_tmdb_episodes_at, self._ANIBT_TMDB_EP_MAX
            key, field, label = f"{tmdb_id}:{season}", "episode", "季集"
        cached = self._rss_tmdb_cached_list(cache, times, key)
        if cached is not None:
            return cached
        tmdb = self._rss_tmdb_api()
        if not tmdb:
            return None
        try:
            info = (tmdb.get_info(MediaType.TV, tmdb_id) if season is None
                    else tmdb.get_tv_season_detail(tmdb_id, season))
        except Exception as exc:
            self._rss_log(f"TMDB {label}清单异常", key, str(exc))
            return None
        rows = info.get(field + "s") if isinstance(info, dict) else None
        if not isinstance(rows, list):
            return None
        result = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            try:
                number = int(row.get(field + "_number"))
            except (TypeError, ValueError):
                continue
            air_date = str(row.get("air_date") or "")[:10]
            if season is None:
                result.append({"season": number, "air_date": air_date, "episodes": row.get("episode_count") or 0})
            elif air_date:
                result.append({"episode": number, "air_date": air_date})
        # 季清单缺行时无法得出「不存在该季」的结论，不能把残缺清单缓存六小时。
        if season is None and len(result) != len(rows):
            return None
        self._rss_tmdb_store_list(cache, times, key, result, limit)
        self._save_anibt_cache()
        return result

    def _rss_nearest_episode(self, tmdb_id, seasons, date, *, published=False, hint_ep=None):
        """首播锚点按绝对日差排序。按发布日期兜底时优先已播集，最多允许提前三天。"""
        tolerance = self._ANIBT_EP_TOLERANCE_DAYS
        earliest = -3 if published else -tolerance
        best = None
        for info in seasons:
            season = int(info["season"])
            for ep in self._rss_tmdb_season_episodes(tmdb_id, season):
                air = ep.get("air_date") or ""
                try:
                    delta = (date - datetime.strptime(air, "%Y-%m-%d")).days
                except ValueError:
                    continue
                if not earliest <= delta <= tolerance:
                    continue
                if published and hint_ep is not None and int(ep["episode"]) < hint_ep:
                    continue
                rank = (published and delta < 0, abs(delta))
                if best is None or rank < best[0]:
                    best = rank, season, int(ep["episode"]), air
        return best[1:] if best else None

    def _rss_match_premiere(self, tmdb_id: int, main: List[dict], premiere: str,
                            hint_ep: Optional[int]
                            ) -> Optional[Tuple[int, Optional[int], str]]:
        """用「番剧第 1 集首播日」把 AniBT 的 bgmId 锁定到 TMDB 季，并算出集号偏移。

        只在首播年份相近的季里查找（通常 1-2 个季），避免为每季都请求一次逐集清单；
        匹配到最接近 premiere 的 TMDB 集后，偏移 = 该集号 - 1，即 Bangumi 集号 + 偏移
        就是 TMDB 集号。结果不是有效集号时返回 None，由调用方继续用其他策略。
        """
        try:
            pdate = datetime.strptime(str(premiere)[:10], "%Y-%m-%d")
        except ValueError:
            return None
        cands: List[dict] = []
        for season_info in main:
            air = str(season_info.get("air_date") or "")[:4]
            if air.isdigit() and abs(int(air) - pdate.year) <= 1:
                cands.append(season_info)
        if not cands:
            # TMDB 把多季合并进同一季时，该季首播年份会明显早于本 bgmId 的首播年份；
            # 这里放宽为「季首播不晚于本番剧首播」的季，按最近首播优先，最多探测 3 个季。
            earlier = [s for s in main if str(s.get("air_date") or "9999-99-99") <= premiere]
            cands = sorted(earlier, key=lambda item: item.get("air_date") or "", reverse=True)[:3]
        best = self._rss_nearest_episode(tmdb_id, cands[:4], pdate)
        if not best:
            return None
        season_num, tmdb_first, air_date = best
        note = (f"番剧第 1 集首播 {premiere} 对齐 TMDB "
                f"S{season_num:02d}E{tmdb_first:02d}（首播 {air_date}）")
        offset = tmdb_first - 1
        if hint_ep is None:
            return int(season_num), tmdb_first, note
        note += f"，集号偏移 {offset:+d}"
        target = hint_ep + offset
        return (season_num, target, note) if target >= 1 else None

    def _rss_pick_tmdb_season(self, tmdb_id: int, pack: Optional[dict],
                              pub_ts: Optional[float], episode: Optional[int]
                              ) -> Optional[Tuple[int, Optional[int], str]]:
        """把 AniBT 番剧（bgmId 锁定的那一季）映射到 TMDB 的季/集。

        返回 (季号, 集号, 说明)；无法可靠映射时返回 None（此时沿用标题解析出的季集）。

        首选「番剧第 1 集首播日」锚点：AniBT 给出的 premiereDate 就是该 bgmId 第 1 集的首播日，
        在 TMDB 中查到该日期对应的集号即可得到稳定偏移（TMDB 集号 - Bangumi 集号）。这样既处理
        「TMDB 与 Bangumi 一样逐季拆分」的情形，也处理「TMDB 把多季合并进同一季」的情形
        （例如芙莉莲 TMDB S01 有 38 集，Bangumi 第二季的 E01 对应 TMDB S01E29），
        而且不受字幕组延迟发布（同一集几天后才放出）影响。
        首播日缺失或对不上时，退回用资源发布时间对齐，再退回季年份/单季对齐。
        """
        seasons = self._rss_tmdb_show_seasons(tmdb_id)
        main = [s for s in seasons if int(s.get("season") or 0) >= 1]
        if not main:
            return None
        year = str((pack or {}).get("seasonYear") or "").strip()
        hint_ep = int(episode) if episode is not None else None
        season_total = {int(s["season"]): int(s.get("episodes") or 0) for s in main}
        declare_eps = int((pack or {}).get("episodes") or 0)
        # 同一 bgmId 下的资源集号语义不统一：WEB 放送用季内集号（1..N），BD 合集/单集常用
        # 跨季连续编号（如芙莉莲第二季的 29-38）。报文集号超出 AniBT 声明的该季集数时按
        # 连续编号处理，不再叠加偏移，沿用标题解析结果更安全。
        if hint_ep is not None and declare_eps and hint_ep > declare_eps:
            self._rss_log("AniBT集号超出番剧集数", f"bgmId={self._anibt_pack_bgm(pack)}",
                          f"报文集号 E{hint_ep:02d} 超出 AniBT 声明集数 {declare_eps}"
                          "（疑似跨季连续编号），沿用标题解析结果")
            return None

        def _keep(season: int, ep: Optional[int], note: str):
            total = season_total.get(int(season)) or 0
            if ep is not None and total and int(ep) > total:
                self._rss_log("AniBT季映射越界", f"bgmId={self._anibt_pack_bgm(pack)}",
                              f"映射结果 S{int(season):02d}E{int(ep):02d} 超出 TMDB 该季集数 "
                              f"{total}，沿用标题解析结果")
                return None
            return int(season), ep, note

        premiere = str((pack or {}).get("premiere") or "")[:10]
        # 只有精确到日的首播日才用作锚点（AniBT 的 premierePrecision 可能是季/月）
        if premiere and str((pack or {}).get("premierePrecision") or "day").lower() == "day":
            anchored = self._rss_match_premiere(tmdb_id, main, premiere, hint_ep)
            if anchored:
                return _keep(*anchored)

        # _rss_pubts 解析不出发布时间时返回 float("inf")，必须先排除，
        # 否则 datetime.fromtimestamp(inf) 会抛 OverflowError 并中断整轮 RSS。
        pub_date = ""
        if pub_ts and pub_ts != float("inf"):
            try:
                pub_date = datetime.fromtimestamp(float(pub_ts)).strftime("%Y-%m-%d")
            except (OverflowError, OSError, ValueError):
                pub_date = ""
        if pub_date:
            ordered = sorted((s for s in main if s.get("air_date")), key=lambda s: s["air_date"])
            started = [s for s in ordered if s["air_date"] <= pub_date]
            later = [s for s in ordered if s["air_date"] > pub_date]
            best = self._rss_nearest_episode(tmdb_id, started[-2:] + later[:1], datetime.strptime(pub_date, "%Y-%m-%d"),
                                             published=True, hint_ep=hint_ep)
            if best:
                season_num, tmdb_ep, air_date = best
                note = f"按发布时间 {pub_date} 对齐 TMDB S{season_num:02d}E{tmdb_ep:02d}（首播 {air_date}）"
                if hint_ep is not None and 0 <= tmdb_ep - hint_ep <= 200:
                    note += f"，集号偏移 {tmdb_ep - hint_ep:+d}"
                return _keep(season_num, tmdb_ep, note)
        if year:
            same = [s for s in main if str(s.get("air_date") or "")[:4] == year]
            if len(same) == 1:
                season_num = int(same[0]["season"])
                return _keep(season_num, hint_ep, f"番剧季年份 {year} → TMDB S{season_num:02d}")
            if len(same) > 1:
                # 同一年有多个季，无法判定 bgmId 对应哪一季，交给调用方沿用标题解析结果
                return None
        if len(main) == 1:
            season_num = int(main[0]["season"])
            tmdb_eps = int(main[0].get("episodes") or 0)
            # TMDB 只有一季、但集数与该 bgmId 的集数不一致时（常见于 TMDB 把多个 Bangumi
            # 条目合并进同一季），无法可靠推断集号偏移，返回 None 让调用方沿用标题解析结果，
            # 避免按错误季集入库。
            if declare_eps and tmdb_eps and declare_eps != tmdb_eps:
                self._rss_log("AniBT季映射未定", f"bgmId={self._anibt_pack_bgm(pack)}",
                              f"AniBT 声明的集数 {declare_eps} 与 TMDB 单季集数 {tmdb_eps} 不一致，"
                              "沿用标题解析结果")
                return None
            return _keep(season_num, hint_ep, f"TMDB 仅一季 → S{season_num:02d}")
        return None

    @staticmethod
    def _anibt_pack_bgm(pack: Optional[dict]) -> str:
        """取番剧包里的 bgmId 文本，仅用于日志展示。"""
        return str((pack or {}).get("bgmId") or "-")

    def _rss_id_anibt(self, item: dict, rt: str, feed: Optional[dict] = None):
        """AniBT 源专用识别（优先于通用标题识别）。

        识别顺序：RSS 链接参数（bgmId 锁番剧/季、episode 精确集号）→ AniBT 识别补强
        （torrent-match，优先调用取官方标题与 bgmId）→ 报文描述里的番剧标题/集号提示
        → TMDB 识别番剧 → 按季年份/发布时间把番剧锁定到 TMDB 季集。任一步拿不到 TMDB
        媒体时返回 (None, None, "")，由调用方回退到通用标题识别。
        """
        feed = feed or {}
        hint = self._rss_anibt_item_hint(item)
        if hint.get("media_type") == "movie":
            return None, None, ""
        bgm_id = feed.get("bgmId")
        pack = self._rss_anibt_bgm_pack(bgm_id) if bgm_id else None
        if not pack and self._rss_anibt_match:
            # AniBT 识别补强：先用 torrent-match 解析番剧（不再是兜底）
            pack = self._rss_anibt_match_pack(rt)
        if bgm_id and pack and str(pack.get("bgmId") or "") != str(bgm_id):
            self._rss_log("AniBT 身份冲突", rt,
                          f"RSS bgmId={bgm_id} 与候选 bgmId={pack.get('bgmId')} 不同，回退通用识别")
            return None, None, ""
        if pack and pack.get("bgmId") and not bgm_id:
            bgm_id = int(pack["bgmId"])
            bgm_pack = self._rss_anibt_bgm_pack(bgm_id)
            if bgm_pack:
                merged = {**pack, **{k: v for k, v in bgm_pack.items() if v}}
                merged["titles"] = list(dict.fromkeys(list(bgm_pack.get("titles") or [])
                                                      + list(pack.get("titles") or [])))
                pack = merged
        titles = list((pack or {}).get("titles") or [])
        titles.extend(name for name in hint.get("titles") or [] if name not in titles)
        tmdb_hint = hint.get("tmdb_id") if hint.get("media_type") in (None, "tv") else None
        if not titles and not tmdb_hint:
            self._rss_log("AniBT识别跳过", rt, "未取得番剧标题，回退通用识别")
            return None, None, ""
        if bgm_id:
            first_title = ((pack or {}).get("titles") or [""])[0]
            self._rss_log("AniBT识别", rt,
                          f"bgmId={bgm_id}"
                          + (f"，番剧《{first_title}》" if first_title else "")
                          + (f"，季年份 {pack.get('seasonYear')}" if pack and pack.get("seasonYear") else ""))
        media = self._rss_anibt_show(bgm_id, titles, tmdb_hint)
        if not media or not getattr(media, "tmdb_id", None):
            self._rss_log("AniBT识别未命中", rt,
                          f"候选番剧标题未识别到 TMDB 媒体：{' / '.join(titles[:4])}")
            return None, None, ""
        meta = MetaInfo(title=rt)
        episode = feed.get("episode") or hint.get("episode")
        if episode is None:
            meta = self._rss_merge_episode_from_title(meta, rt)
            episode = meta.begin_episode
        pub_ts = self._rss_pubts(item)
        season = None
        note = ""
        mapped = self._rss_pick_tmdb_season(int(media.tmdb_id), pack, pub_ts, episode)
        if mapped:
            season, mapped_ep, note = mapped
            if mapped_ep is not None:
                episode = mapped_ep
        if episode is None:
            self._rss_log("AniBT识别未取到集号", rt, "回退通用识别")
            return None, None, ""
        if season is None:
            season = getattr(meta, "begin_season", None) or 1
        meta.begin_season = int(season)
        meta.begin_episode = int(episode)
        self._rss_log("AniBT识别命中", rt,
                      f"《{media.title}》 TMDB={media.tmdb_id} S{int(season):02d}E{int(episode):02d}"
                      + (f"（{note}）" if note else "（沿用标题解析季号）"))
        return media, meta, rt

    def _rss_anibt_fallback(self, item: dict, rt: str, reason: str):
        """AniBT 标题匹配兜底（用于非 AniBT 源）：用 AniBT 解析出的番剧官方标题重新走一遍
        MoviePilot 识别。

        返回 (media, meta, rt)；未开启、无匹配或候选标题仍识别不到 TMDB 媒体时返回
        (None, None, None)。AniBT 官方标题不含集号，命中后用原始发布标题补回季集。
        """
        titles = self._rss_anibt_titles(rt) if self._rss_anibt_match else []
        if not titles:
            return None, None, None
        self._rss_log("AniBT 匹配兜底", rt, f"{reason}，候选标题：{' / '.join(titles)}")
        for name in titles:
            m, meta, _matched = self._rss_id(item, name)
            if not m or not meta or not getattr(m, "tmdb_id", None):
                continue
            # AniBT 官方标题不含集号，用原始发布标题补回季集
            meta = self._rss_merge_episode_from_title(meta, rt)
            self._rss_log("AniBT 匹配命中", rt,
                          f"改用 AniBT 标题「{name}」→ {getattr(m, 'title', name)}")
            return m, meta, rt
        self._rss_log("AniBT 匹配未命中", rt, "候选标题均未识别到 TMDB 媒体")
        return None, None, None

    # ==================== 智能助手识别兜底 ====================

    def _run_coro(self, coro):
        """在插件线程里同步执行协程；当前线程已有事件循环时另起线程执行。"""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(coro)
        box: Dict[str, Any] = {}

        def _worker():
            try:
                box["value"] = asyncio.run(coro)
            except BaseException as exc:  # noqa: BLE001
                box["error"] = exc

        t = self._start_thread(_worker, "SC-RSS-AI")
        t.join(timeout=getattr(self, "_rss_ai_timeout", 90) + 10)
        if t.is_alive():
            logger.warning("SC-RSS 智能助手调用超时未返回，放弃本次识别")
            raise TimeoutError("智能助手调用超时")
        if "error" in box:
            raise box["error"]
        return box.get("value")

    def _rss_ai_ask(self, prompt: str) -> str:
        """调用「设定-智能助手」中配置的 LLM，返回纯文本回复。"""
        from app.agent.llm.helper import LLMHelper

        async def _call():
            llm = await LLMHelper.get_llm(streaming=False)
            return await asyncio.wait_for(llm.ainvoke(prompt), timeout=self._rss_ai_timeout)

        response = self._run_coro(_call())
        return LLMHelper.extract_text_content(getattr(response, "content", response), fallback_to_string=True).strip()

    @staticmethod
    def _rss_ai_parse_json(text: str) -> Optional[dict]:
        """从 LLM 回复中提取 JSON 对象，兼容 ```json 代码块与前后多余说明文字。"""
        raw = str(text or "").strip()
        # 去掉 ``` 代码块围栏
        fence = re.search(r"```(?:json)?\s*(.+?)\s*```", raw, re.DOTALL | re.IGNORECASE)
        if fence:
            raw = fence.group(1).strip()
        if not raw.startswith("{"):
            start = raw.find("{")
            end = raw.rfind("}")
            if start < 0 or end <= start:
                return None
            raw = raw[start:end + 1]
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            return None
        return data if isinstance(data, dict) else None

    def _rss_ai_prompt(self, rt: str, reason: str, meta, cached_seasons: Optional[List[int]]) -> str:
        """构造智能助手识别提示词：给出原始命名、MoviePilot 解析结果与识别词格式说明。"""
        hint_lines = []
        if meta is not None:
            hint_lines.append(f"解析名称: {getattr(meta, 'name', '') or '（空）'}")
            hint_lines.append(f"解析季号: {getattr(meta, 'begin_season', None)}")
            hint_lines.append(f"解析集号: {getattr(meta, 'begin_episode', None)}")
            hint_lines.append(f"套用的自定义识别词: {getattr(meta, 'apply_words', None) or '无'}")
        cached_text = "、".join(f"S{s:02d}" for s in (cached_seasons or [])) or "无"
        return (
            "你是 MoviePilot 的媒体识别专家。下面是一条 BT/RSS 资源的原始命名，MoviePilot 未能正确识别，请你判断它到底是哪部影视作品的第几季第几集。\n\n"
            f"【原始报文标题】\n{rt}\n\n"
            f"【MoviePilot 当前解析结果】\n" + ("\n".join(hint_lines) or "（无）") + "\n\n"
            f"【本地媒体库/播放缓存中该剧已有的季】\n{cached_text}\n\n"
            f"【触发原因】\n{reason}\n\n"
            "要求：\n"
            "1. 番剧常见的绝对集号（如 “- 91”、“- 19(91)”）需要换算成 TMDB 的季/集编号；若本地已有季信息，结果应与之保持同一分季策略。\n"
            "2. tmdb_id 必须是你确定的真实 TMDB ID，不确定就留空（null），不要编造。\n"
            "3. 额外给出一条 MoviePilot 自定义识别词，使下次同系列命名能被自动识别。识别词格式为 `被替换词 => 替换词`：\n"
            "   - 被替换词是作用在原始标题上的 Python 正则，必须包含该系列的专有片段（英文/罗马字原名、季次标记等），集号用捕获组 (\\d{1,3})；\n"
            "   - 替换词形如 `中文标题.S04E\\1 {[tmdbid=82684;type=tv;]}`，其中 \\1 引用集号捕获组，季号写死两位数；\n"
            "   - 只针对该系列做窄匹配，绝对不要写会命中其他作品的通用规则（例如不要只匹配 `(\\d+)` 或 `\\[(\\d+)\\]`）。\n"
            "4. 只输出 JSON，不要输出解释文字、不要用代码块。\n\n"
            "JSON 字段：\n"
            "{\n"
            '  "title": "中文标题（没有中文用原名）",\n'
            '  "year": "首播年份，如 2024，未知留空",\n'
            '  "media_type": "tv 或 movie",\n'
            '  "tmdb_id": 数字或 null,\n'
            '  "season": 季号数字（电影填 null）,\n'
            '  "episode": 集号数字（电影填 null）,\n'
            '  "word": "被替换词 => 替换词",\n'
            '  "reason": "一句话依据"\n'
            "}"
        )

    @staticmethod
    def _rss_ai_int(value: Any) -> Optional[int]:
        """把 LLM 回复里的数字字段安全转成 int，无效返回 None。"""
        try:
            result = int(str(value).strip())
        except (TypeError, ValueError):
            return None
        return result if result >= 0 else None

    def _rss_ai_build_word(self, rt: str, title: str, season: Optional[int], episode: Optional[int],
                           tmdb_id: Optional[int], is_tv: bool) -> str:
        """兜底自造自定义识别词：把标题中与集号一致的数字换成捕获组，其余原文转义。

        作为 LLM 给出的识别词无效时的保底方案，只匹配该系列本次这种命名，
        不会命中其他作品；正片集号变化时仍能复用。
        """
        if not title or not is_tv or episode is None:
            return ""
        matches = [m for m in re.finditer(r"\d{1,4}", rt) if int(m.group()) == int(episode)]
        if not matches:
            return ""
        # 集号通常出现在标题靠后位置（前面可能有 "4th"、"2024" 等数字）
        target = matches[-1]
        prefix = rt[:target.start()]
        if len(prefix.strip()) < 4:
            return ""
        digits = len(target.group())
        pattern = re.escape(prefix) + r"(\d{%d,%d})" % (digits, max(digits, 3))
        tag = f" {{[tmdbid={int(tmdb_id)};type=tv;]}}" if tmdb_id else ""
        return f"{pattern} => {title}.S{int(season or 1):02d}E\\1{tag}"

    @staticmethod
    def _rss_ai_word_format_ok(word: str) -> bool:
        """校验识别词格式：必须是替换型，且被替换词足够具体、不得使用通配。"""
        text = str(word or "").strip()
        if " => " not in text or text.startswith("#"):
            return False
        replaced, _, replace = text.partition(" => ")
        replaced, replace = replaced.strip(), replace.strip()
        if not replaced or not replace:
            return False
        # 通配符会跨标题匹配，直接把一条规则扩散到无关资源；合法兜底词只需要
        # 字面前缀 + 数字捕获，因此一律拒绝 .* / .+。
        if re.search(r"\.\*|\.\+", replaced):
            return False
        # 拒绝过短或纯数字捕获的空泛规则，避免全局误伤其他资源
        # 去掉正则转义（\d、\s、\ 等）后再提取字面词，避免把转义字母算进关键词。
        literal = re.sub(r"\\.", "", replaced)
        bare = re.sub(r"\d\{[\d,]*\}|\d|[()\[\]{}?*+.^$|]", "", literal)
        tokens = re.findall(r"[A-Za-z0-9\u4e00-\u9fff]{2,}", bare)
        generic = {
            "1080p", "720p", "2160p", "480p", "4k", "8k", "web", "webdl",
            "webrip", "bluray", "bdrip", "brrip", "dvdrip", "hdtv", "remux",
            "x264", "x265", "h264", "h265", "hevc", "avc", "aac", "ac3",
            "flac", "dts", "hdr", "sdr", "proper", "repack", "internal",
            "complete", "vostfr", "subbed", "dubbed",
        }
        if all(token.lower() in generic for token in tokens):
            return False
        try:
            re.compile(replaced)
        except re.error:
            return False
        return True

    def _rss_ai_negative_titles(self, meta, limit: int = 20) -> List[str]:
        """从播放缓存取与本条媒体无关的标题，作为识别词负样本。"""
        target = self._normalize_api_media_name(getattr(meta, "name", "") or "")
        titles: List[str] = []
        with self._pb_lock:
            pb = list(self._pb)
        for record in pb:
            name = str(record.get("n") or "").strip()
            if not name:
                continue
            normalized = self._normalize_api_media_name(name)
            # 同剧不同集/不同季的标题不算负样本，避免把合法窄词误杀。
            if name in titles or (target and (target in normalized or normalized in target)):
                continue
            titles.append(name)
            if len(titles) >= limit:
                break
        return titles

    def _rss_ai_word_verify(self, word: str, rt: str, season: Optional[int], episode: Optional[int],
                            tmdb_id: Optional[int], is_tv: bool) -> bool:
        """用「现有识别词 + 新识别词」解析原始标题，并用无关标题做负样本校验。"""
        def reject(detail, event="识别词校验失败"):
            self._rss_log(event, word, detail)
            return False

        if not self._rss_ai_word_format_ok(word):
            return reject("格式或正则无效")
        try:
            words = list(self._current_custom_words()) + [word]
            meta = MetaInfo(title=rt, custom_words=words)
        except Exception as exc:
            return reject(str(exc), "识别词校验异常")
        if word not in (getattr(meta, "apply_words", None) or []):
            return reject("该识别词未命中原始标题")
        if is_tv:
            got_season = getattr(meta, "begin_season", None)
            got_episode = getattr(meta, "begin_episode", None)
            if episode is not None and got_episode != int(episode):
                return reject(f"解析集号 {got_episode} != 期望 {episode}")
            if season is not None and (got_season or 1) != int(season):
                return reject(f"解析季号 {got_season} != 期望 {season}")
        parsed_tmdbid = self._tmdbid_of(meta)
        if tmdb_id and parsed_tmdbid and parsed_tmdbid != int(tmdb_id):
            return reject(f"解析 TMDB {parsed_tmdbid} != 期望 {tmdb_id}")
        # 负样本：规则命中无关标题时拒绝写入，防止宽泛规则污染全局识别。
        for negative in self._rss_ai_negative_titles(meta):
            try:
                negative_meta = MetaInfo(title=negative, custom_words=words)
            except Exception:
                continue
            if word in (getattr(negative_meta, "apply_words", None) or []):
                return reject(f"规则会命中无关标题「{negative[:80]}」，拒绝写入全局识别词")
        return True

    @staticmethod
    def _current_custom_words() -> List[str]:
        """读取当前生效的自定义识别词列表。"""
        try:
            from app.db.oper.systemconfig import SystemConfigOper
            from app.schemas.types import SystemConfigKey

            return list(SystemConfigOper().get(SystemConfigKey.CustomIdentifiers) or [])
        except Exception as exc:
            logger.warning(f"SC-RSS 读取自定义识别词失败: {exc}")
            return []

    def _rss_ai_save_word(self, word: str) -> bool:
        """把校验通过的识别词追加到「设定-自定义识别词」末尾，立即生效。"""
        try:
            from app.db.oper.systemconfig import SystemConfigOper
            from app.schemas.types import SystemConfigKey

            oper = SystemConfigOper()
            words = list(oper.get(SystemConfigKey.CustomIdentifiers) or [])
            if word in words:
                self._rss_log("识别词已存在", word, "跳过写入")
                return True
            words.append(word)
            oper.set(SystemConfigKey.CustomIdentifiers, words)
            self._rss_log("写入自定义识别词", word, f"当前共 {len(words)} 条")
            return True
        except Exception as exc:
            self._rss_log("写入自定义识别词失败", word, str(exc))
            return False

    def _drop_api_negative_cache_by_title(self, rt: str) -> None:
        """智能助手识别成功后，清掉该标题相关的独立负缓存，避免继续被跳过。"""
        try:
            metas = (MetaInfo(title=cand) for cand in [rt, *self._rss_title_candidates(rt)])
            keys = {self._api_recognize_cache_key(meta) for meta in metas if getattr(meta, "name", "")}
        except Exception:
            return
        if not keys:
            return
        with self._api_recognize_cache_lock:
            kept = [item for item in self._api_recognize_cache if item.get("key") not in keys]
            if len(kept) == len(self._api_recognize_cache):
                return
            self._api_recognize_cache = kept
            snapshot = list(kept)
        self.save_data("api_recognize_cache", snapshot)
        self._rss_log("清除独立负缓存", rt, "智能助手已识别成功")

    def _rss_ai_recognize_media(self, meta, guess: dict) -> Optional[MediaInfo]:
        """按智能助手给出的 TMDB ID（或标题）查询 TMDB，拿到完整媒体信息。"""
        tmdb_module = self.chain.modulemanager.get_running_module("TheMovieDbModule")
        if not tmdb_module:
            self._rss_log("智能助手识别异常", getattr(meta, "name", ""), "TMDB 官方识别模块未运行")
            return None
        mtype = MediaType.TV if str(guess.get("media_type") or "tv").lower() != "movie" else MediaType.MOVIE
        tmdb_id = self._rss_ai_int(guess.get("tmdb_id")) or self._tmdbid_of(meta)
        try:
            if tmdb_id:
                # v3 按 ID 查询：原 tmdbid 参数已移除，改为 media_source + media_id 成对传入
                return tmdb_module.recognize_media(meta=meta, mtype=mtype,
                                                   media_source=MediaSource.TMDB,
                                                   media_id=str(int(tmdb_id)))
            # 未给出 TMDB ID：用智能助手判断的标题+年份重新按名称识别
            title = str(guess.get("title") or "").strip()
            if not title:
                return None
            year = str(guess.get("year") or "").strip()
            probe = MetaInfo(title=f"{title} ({year})" if year else title)
            probe.type = mtype
            if mtype == MediaType.TV:
                probe.begin_season = self._rss_ai_int(guess.get("season")) or 1
            return tmdb_module.recognize_media(meta=probe, cache=False)
        except Exception as exc:
            self._rss_log("智能助手识别异常", getattr(meta, "name", ""), f"TMDB 查询失败: {exc}")
            return None

    def _rss_ai_fallback(self, item: dict, rt: str, reason: str,
                         cached_seasons: Optional[List[int]] = None, *, deferred: set[str] | None = None):
        """智能助手识别兜底。

        触发场景：报文标题识别失败、未识别到 TMDB ID、电视剧无集号、识别出的季号与本地
        播放缓存的分季策略不一致，或识别集号超出播放缓存该季最新集数达到「集号跨度保护」阈值。

        流程：把原始命名、MoviePilot 解析结果、本地已有季交给「设定-智能助手」配置的
        LLM，要求返回 JSON（标题/类型/TMDB ID/季集 + 一条自定义识别词）；随后
        1) 临时套用新词解析一次原始标题，季集/TMDB 必须符合预期；
        2) 按 ID 或标题查询完整媒体信息，以最终身份复核季集与跨度；
        3) 核验通过后写入自定义识别词，清掉该标题的独立负缓存并写入独立正缓存。

        集号跨度保护：智能助手给出的季集若仍比播放缓存中该季最新集数大出阈值，
        说明复核没有得到可信的季集，此时直接拒绝（同时不写入自定义识别词）。

        单轮最多调用一次（`_rss_ai_max` 固定为 1），避免一轮刷新里反复烧 token。
        返回 (media, meta, name)，失败返回 (None, None, "")。
        """
        if not self._rss_ai_identify:
            return None, None, ""
        key = self._normalize_api_media_name(rt)
        if key and key in self._rss_ai_failed:
            self._rss_log("智能助手跳过", rt, f"本轮已失败：{self._rss_ai_failed[key]}")
            return None, None, ""
        if self._rss_ai_calls >= self._rss_ai_max:
            if deferred is not None:
                deferred.add(item.get("enclosure") or item.get("link") or "")
            self._rss_log("智能助手延后", rt, f"已达本轮调用上限 {self._rss_ai_max} 次，下轮重试")
            return None, None, ""
        self._rss_ai_calls += 1
        self._rss_log("智能助手识别", rt, f"{reason}（第 {self._rss_ai_calls}/{self._rss_ai_max} 次调用）")

        def reject(reason: str, detail: str | None = None, event: str = "智能助手识别失败"):
            self._rss_log(event, rt, reason if detail is None else detail)
            if key:
                self._rss_ai_failed[key] = reason
            return None, None, ""

        try:
            base_meta = MetaInfo(title=rt)
        except Exception:
            base_meta = None
        # 在尝试新识别词或调用 TMDB 前独立捕获原名，不能用助手改写后的标题验证它自己的猜测。
        parsed_name = str(getattr(base_meta, "name", "") or "").strip()

        try:
            reply = self._rss_ai_ask(self._rss_ai_prompt(rt, reason, base_meta, cached_seasons))
        except Exception as exc:
            return reject("调用失败", str(exc), "智能助手调用失败")
        guess = self._rss_ai_parse_json(reply)
        if not guess:
            return reject("回复无法解析", (reply or "")[:200], "智能助手回复无效")

        title = str(guess.get("title") or "").strip()
        tmdb_id = self._rss_ai_int(guess.get("tmdb_id"))
        is_tv = str(guess.get("media_type") or "tv").lower() != "movie"
        season = self._rss_ai_int(guess.get("season")) if is_tv else None
        episode = self._rss_ai_int(guess.get("episode")) if is_tv else None
        if is_tv and season is None:
            season = 1
        if is_tv and season < 1:
            return reject("季号无效", "电视剧季号必须大于 0")
        self._rss_log("智能助手结果", rt,
                      f"《{title}》 TMDB={tmdb_id or '无'} "
                      f"{'S%02d' % season if season is not None else ''}"
                      f"{'E%02d' % episode if episode is not None else ''} "
                      f"依据={str(guess.get('reason') or '')[:80]}")
        if not title and not tmdb_id:
            return reject("结果不完整", "未给出标题与 TMDB ID")
        if is_tv and not episode:
            return reject("集号无效", "电视剧集号必须大于 0")
        if cached_seasons and is_tv and season not in cached_seasons:
            cached_text = "、".join(f"S{s:02d}" for s in cached_seasons)
            return reject("季号仍不一致", f"S{season:02d} 仍与播放缓存季（{cached_text}）不一致", "智能助手结果不采用")
        # 集号跨度保护：复核结果仍比该季已缓最新集数大出阈值时不予采用，
        # 避免按异常季集入库，也避免把无效识别词写进「设定-自定义识别词」。
        if is_tv and tmdb_id and self._rss_ep_gap > 0:
            known_ep = self._rss_latest_watched_ep(tmdb_id, season)
            if known_ep is not None and episode >= int(known_ep) + self._rss_ep_gap:
                return reject("集号仍超跨度", f"S{season:02d}E{episode:02d} 仍超过播放缓存该季最新集 "
                              f"E{int(known_ep):02d} 达 {episode - int(known_ep)} 集", "智能助手结果不采用")

        # 生成并校验自定义识别词：优先用智能助手给出的，无效时自造窄匹配规则。
        # 先只做预演，TMDB 查询成功且调用方最终采用后才写入全局识别词。
        word_pending = ""
        if self._rss_ai_add_words:
            candidates = [str(guess.get("word") or "").strip(),
                          self._rss_ai_build_word(rt, title, season, episode, tmdb_id, is_tv)]
            word_pending = next((word for word in candidates if word and self._rss_ai_word_verify(
                word, rt, season, episode, tmdb_id, is_tv)), "")

        # 预演识别词时只在本次解析中临时附加，不写入全局配置。
        meta = None
        if word_pending:
            try:
                meta = MetaInfo(title=rt, custom_words=list(self._current_custom_words()) + [word_pending])
                self._rss_log_meta("识别词预演后重解析", rt, meta)
            except Exception:
                meta = None
        if meta is None:
            try:
                meta = MetaInfo(title=rt)
            except Exception:
                return reject("标题解析异常")
        if is_tv:
            if getattr(meta, "begin_season", None) is None or int(meta.begin_season) != int(season):
                meta.begin_season = int(season)
            if getattr(meta, "begin_episode", None) is None or int(meta.begin_episode) != int(episode):
                meta.begin_episode = int(episode)
            # v3 的 episode_list 为只读派生属性（由 begin_episode/end_episode 生成），
            # 集号已写入 begin_episode，无需（也无法）再单独赋值。

        media = self._rss_ai_recognize_media(meta, guess)
        if not media or not getattr(media, "tmdb_id", None):
            return reject("TMDB 查询失败", "TMDB 未查到对应媒体")
        if tmdb_id and tmdb_id != self._rss_ai_int(media.tmdb_id):
            return reject("TMDB 身份不一致")
        if media.type != (MediaType.TV if is_tv else MediaType.MOVIE):
            return reject("媒体类型不一致")
        # TMDB 详情查询可能重置季集（按 ID 查询会重建 meta 的季信息），这里再兜一次
        if is_tv:
            if getattr(meta, "begin_episode", None) is None:
                meta.begin_episode = int(episode)
            if getattr(meta, "begin_season", None) is None:
                meta.begin_season = int(season)
            # 识别词按助手给出的季集预演过。查询后发生变化时，该词已不适用于最终结果。
            if (self._rss_ai_int(meta.begin_season), self._rss_ai_int(meta.begin_episode)) != (season, episode):
                return reject("TMDB 查询后季集不一致")
            # 按标题找回的 TMDB ID 在调用前可能未知，须用实际 ID 的播放缓存重新判断。
            known = self._rss_cached_seasons(media.tmdb_id)
            if known and season not in known:
                exists = (not cached_seasons and season > max(known)
                          and self._rss_tmdb_season_exists(media.tmdb_id, season))
                if exists is None and deferred is not None:
                    deferred.add(item.get("enclosure") or item.get("link") or "")
                    return None, None, ""
                if not exists:
                    return reject("季号仍不一致")
            gap = self._rss_ep_gap_hit(media, season, episode)
            if gap is not None:
                return reject("集号仍超跨度", gap[0], "智能助手结果不采用")
        # 名称一致性校验：LLM 可能给出与资源无关的 TMDB ID（实测把「青之箱」判成
        # 「华氏风云」258780），此时既不能写识别词，也不能写识别成功缓存，否则
        # 该标题后续所有报文都会持续命中错误媒体。
        if (not self._media_name_matches(parsed_name, media)
                or (word_pending and not self._media_name_matches(getattr(meta, "name", ""), media))):
            return reject("结果与解析名称不一致", f"《{media.title}》(TMDB={media.tmdb_id}) 与解析名称「{parsed_name}」不一致",
                          "智能助手结果不采用")
        # 只有 TMDB 已确认媒体、季集也通过后续校验后才提交全局识别词。
        word_saved = word_pending if word_pending and self._rss_ai_save_word(word_pending) else ""
        self._drop_api_negative_cache_by_title(rt)
        try:
            self._save_api_success_cache(self._api_recognize_cache_key(meta), parsed_name, media)
        except Exception:
            pass
        se_text = f"S{int(meta.begin_season or 1):02d}E{int(meta.begin_episode):02d}" if is_tv else "电影"
        self._rss_log("智能助手识别成功", media.title,
                      f"TMDB={media.tmdb_id} {se_text}"
                      + (f"，已写入识别词：{word_saved}" if word_saved else "，未写入识别词"))
        if self._rss_ntf:
            self.post_message(
                title="SC-RSS 智能助手识别成功",
                text=f"资源: {rt}\n识别: {media.title} {se_text}\nTMDB: {media.tmdb_id}\n"
                     + (f"已添加识别词: {word_saved}" if word_saved else "未添加识别词（校验未通过）")
            )
        return media, meta, rt

    def _recognize_by_name(self, name: str, *, subtitle: str = "", write_cache: bool = True,
                           failed_candidates: Optional[Dict[str, str]] = None,
                           source_label: str = "", log=None) -> Tuple[Optional[MediaInfo], MetaInfo]:
        """按统一缓存顺序识别；RSS 可暂存失败候选，监听可禁写独立缓存。"""
        meta = MetaInfo(title=name, subtitle=subtitle)
        if source_label:
            self._rss_log_meta(source_label, name, meta)
        if not meta.name:
            return None, meta

        log = log or self._rename_log
        rss = failed_candidates is not None
        cache_key = self._api_recognize_cache_key(meta)
        success_media = self._get_api_success_cache_media(cache_key, meta)
        if success_media:
            action = "命中空间清理器识别成功独立缓存" if rss else "命中识别成功缓存"
            log(action, name, f"TMDB={success_media.tmdb_id} 《{success_media.title}》")
            return self._complete_media_by_tmdbid(meta, success_media), meta

        if failed_candidates is not None and cache_key in failed_candidates:
            log("命中本条 RSS 临时负缓存", name, "相同标题已失败，跳过重复 API 调用")
            return None, meta
        if self._has_api_negative_cache(cache_key):
            action = "命中空间清理器独立负缓存" if rss else "命中识别失败缓存"
            log(action, name, "跳过识别和下载" if rss else "跳过识别")
            if failed_candidates is not None:
                failed_candidates[cache_key] = meta.name
            return None, meta

        native_media = self._get_tmdb_local_cache_media(meta)
        if native_media:
            action = "命中TMDB识别缓存" if rss else "命中本地识别缓存"
            log(action, name, f"TMDB={native_media.tmdb_id} 《{native_media.title}》")
            if write_cache:
                self._save_api_success_cache(cache_key, meta.name, native_media)
            return self._complete_media_by_tmdbid(meta, native_media), meta

        tmdb_module = self.chain.modulemanager.get_running_module("TheMovieDbModule")
        if not tmdb_module:
            log("识别异常", name, "TMDB 官方识别模块未运行")
            return None, meta
        try:
            media = tmdb_module.recognize_media(meta=meta, cache=False)
        except Exception as exc:
            log("识别异常", name, f"TMDB 官方 API 调用失败: {exc}")
            return None, meta

        if media:
            if write_cache:
                self._save_api_success_cache(cache_key, meta.name, media)
            log("TMDB官方API识别成功", name, f"TMDB={media.tmdb_id} 《{media.title}》")
            return media, meta

        if failed_candidates is not None:
            failed_candidates[cache_key] = meta.name
        elif write_cache:
            self._save_api_negative_cache(cache_key, meta.name)
        detail = "TMDB 官方 API 未匹配到媒体，暂存失败候选" if rss else "TMDB 官方 API 未匹配到媒体"
        log("识别未命中", name, detail)
        return None, meta

    def _rss_id(self, item: dict, rt: str):
        """洗版模式：用 RSS 报文标题识别（AniBT 源由 _rss_id_anibt 优先处理）。

        识别时统一走 MoviePilot 的 MetaInfo()，它在解析前会自动套用用户在
        “设定-自定义识别词”里配置的识别词（屏蔽/替换/集偏移等），套用结果记录在
        meta.apply_words；随后按空间清理器独立缓存（识别成功正缓存/识别失败负缓存）、
        MoviePilot 本地识别缓存、TMDB 官方 API 的顺序识别。
        独立正缓存命中时直接用缓存重建媒体信息，不再请求 TMDB；独立负缓存命中时直接
        跳过识别和下载；MoviePilot 本地缓存命中时直接重建媒体信息；官方 API 识别成功的
        结果写入独立正缓存（最多 100 条，超出覆盖最早记录），API 识别失败的标题级负缓存
        最多 5 条。

        整个识别过程会写入日志：候选来源、原始串、套用的识别词、解析出的标题/季集、
        以及最终 TMDB 命中结果，便于排查识别错误。

        返回 (media, meta, title_name)，title_name 为用于识别的候选名称。"""
        # 当前 RSS 资源内暂存所有失败候选；所有候选全部失败时才落盘负缓存。
        failed_candidates: Dict[str, str] = {}

        # 直接使用 RSS 报文标题识别：按 "/" 拆分的不同译名逐个作为候选
        # （每个候选 = 译名 + 集号/质量标记，避免多个译名合并识别导致失败）。
        cands = self._rss_title_candidates(rt)
        self._rss_log("识别", rt, f"标题识别，共 {len(cands)} 个候选")
        best_media, best_meta, best_c = None, None, ""
        for c in cands:
            media, meta = self._recognize_by_name(
                c, subtitle=item.get("description", ""), failed_candidates=failed_candidates,
                source_label="标题候选", log=self._rss_log)
            if not media:
                continue
            # 优先选用带集号的识别结果
            if meta.begin_episode is not None:
                return media, meta, c
            if best_media is None:
                best_media, best_meta, best_c = media, meta, c
        if best_media is not None:
            self._rss_log("识别回退", best_c, "所有候选均无集号，从原始标题补充")
            meta = self._rss_merge_episode_from_title(best_meta, rt)
            return best_media, meta, best_c

        # 所有标题候选均失败后，才写入负缓存；同一标题只写一条。
        for failed_key, failed_name in failed_candidates.items():
            self._save_api_negative_cache(failed_key, failed_name)
        return None, None, ""

    @classmethod
    def _rss_title_candidates(cls, rt: str) -> List[str]:
        """把 RSS 报文标题拆分为多个识别候选。

        标题以 "/" 分隔不同译名（如 "[字幕组] 译名A / 译名B / 英文名 [04][1080P]"）时，
        每个译名 + 集号/质量标记组成一个候选，取其中一个译名识别；
        无 "/" 时直接用原始标题作为唯一候选（MetaInfo 能自动跳过【发布组】前缀）。
        """
        if "/" not in rt:
            return [rt]
        # 去掉开头的发布组标记（如 [字幕组]、【字幕组】★07月新番★）
        body = re.sub(r'^[\[【][^\]】\[]+[\]】]\s*(?:★[^★]*★\s*)?', "", rt).strip()
        parts = [p.strip() for p in body.split("/") if p.strip()] or [body]
        last = parts[-1]
        # 提取最后一个译名段末尾的集号/质量标记（[...] 序列）
        tail_match = re.search(r'((?:\[[^\[\]]*\]\s*)+)$', last)
        tail = tail_match.group(1).strip() if tail_match else ""
        cands = []
        for i, p in enumerate(parts):
            if i == len(parts) - 1 and tail:
                name = last[:len(last) - len(tail)].strip()
            else:
                name = p
            # 清理段首尾多余括号与段内其他标记
            name = name.strip('[【').strip('】]').strip()
            name = re.sub(r'\[[^\[\]]*\]', '', name).strip()
            cand = (name + " " + tail).strip()
            if cand and name:
                cands.append(cand)
        return cands or [rt]

    @staticmethod
    def _rss_http_torrent(enc: str, proxies: Optional[dict] = None) -> Tuple[Optional[bytes], str]:
        """请求 .torrent 文件内容，返回 (内容, 错误信息)。"""
        try:
            r = RequestUtils(timeout=30, proxies=proxies).get_res(enc)
        except Exception as exc:
            return None, str(exc)
        if not r or r.status_code != 200:
            return None, f"status={getattr(r, 'status_code', None)}"
        if not r.content:
            return None, "响应内容为空"
        return r.content, ""

    def _rss_fetch_torrent(self, enc: str, tag: str = "") -> Optional[bytes]:
        """下载 .torrent 文件内容。

        优先使用代理：开启且配置了系统代理时先走系统代理（容器直连受限的站点
        不再等待超时）；代理获取失败则关闭代理、回退直连。
        """
        if not enc:
            return None
        if self._rss_proxy_retry and settings.PROXY:
            content, perr = self._rss_http_torrent(enc, proxies=settings.PROXY)
            if content is not None:
                return content
            logger.info(f"SC-RSS 代理获取种子文件失败{tag}: {enc} {perr}，回退直连")
        content, err = self._rss_http_torrent(enc)
        if content is not None:
            return content
        logger.warning(f"SC-RSS 下载种子文件失败{tag}: {enc} {err}")
        return None

    def _rss_merge_episode_from_title(self, meta, rt: str):
        """当 MetaInfo 解析结果缺少集号时，从原始 RSS 标题中重新提取季集信息，
        合并到 meta 中，确保插件识别的季集与 MP 入库时一致。

        MP 入库时 DownloadChain.download_single 使用 context.meta_info 的
        season/episode 写入下载记录，因此此处修改 meta.begin_season/begin_episode
        能直接影响入库季集。"""
        if meta.begin_episode is not None:
            return meta
        # 从原始 RSS 标题重新解析季集（直接用完整标题，MetaInfo 能跳过【发布组】等前缀）
        fallback = MetaInfo(title=rt)
        if fallback.begin_episode is None:
            # MetaInfo 无法解析集号时，兼容 "- 17(89)"（第17话/总第89话）、"E17/EP17"、"第17话" 等格式
            mm = re.search(r'[-_]\s*(\d+)\s*\(\s*\d+\s*\)', rt)
            if not mm:
                mm = re.search(r'(?i)(?:E|EP)\s*(\d+)', rt)
            if not mm:
                mm = re.search(r'第\s*(\d+)\s*[话集]', rt)
            if mm:
                fallback.begin_episode = int(mm.group(1))
        if fallback.begin_episode is not None:
            self._rss_log("季集补充", rt,
                          f"从原始标题提取 S{fallback.begin_season or 1:02d}E{fallback.begin_episode:02d}")
            meta.begin_season = fallback.begin_season if fallback.begin_season is not None else (meta.begin_season or 1)
            meta.begin_episode = fallback.begin_episode
            # 同时更新集号供 MP 下载链使用：v3 的 episode_list 为只读派生属性，
            # 随 begin_episode 自动生成，无需手动赋值。
        return meta

    def _rss_log_meta(self, stage: str, raw: str, meta) -> None:
        """输出 MetaInfo 的解析细节：套用的自定义识别词、解析出的名称与季集。"""
        try:
            parts = []
            name = getattr(meta, "name", "") or ""
            if name:
                parts.append(f"解析名称={name}")
            bs = getattr(meta, "begin_season", None)
            be = getattr(meta, "begin_episode", None)
            if bs is not None:
                parts.append(f"季={bs}")
            if be is not None:
                parts.append(f"集={be}")
            aw = getattr(meta, "apply_words", None)
            if aw:
                parts.append(f"套用识别词={aw}")
            else:
                parts.append("套用识别词=无")
            self._rss_log(stage, raw, "，".join(parts))
        except Exception:
            pass

    def _rss_tv_season_episode(self, m, meta, video_name: str):
        """电视剧洗版：解析季号与集号，用于洗版判重与“是否已看完”判断。

        季/集直接取自 MoviePilot 的识别结果（MetaInfo 已用 MetaVideo 解析并套用自定义
        识别词），不再自行用正则解析文件名，实际下载后的重命名仍由 MP 完成。
        """
        # 取 MP 识别（MetaVideo 解析）出的季/集
        season = meta.begin_season if meta.begin_season is not None else m.season
        episode = meta.begin_episode
        if season is None:
            season = 1
        try:
            season = int(season)
        except (ValueError, TypeError):
            season = 1
        try:
            episode = int(episode) if episode is not None else None
        except (ValueError, TypeError):
            episode = None
        self._rss_log("季集解析", getattr(m, "title", ""),
                      f"MP识别 S{season:02d}" + (f"E{episode:02d}" if episode is not None else "（无集号）"))
        return season, episode

    def _rss_rule_pass(self, item: dict, m=None) -> bool | None:
        """True 放行，False 明确拒绝，None 表示未能执行指定规则，本次不提交且下轮再筛。"""
        group = (self._rss_rule_group or "").strip()
        if not group:
            return True
        try:
            # MP 对缺失或不适用的组会原样返回输入。普通 RSS 没有媒体上下文，
            # 限定媒体类型的组也必须延期，不能把未经过滤的报文当成已通过。
            if not RuleHelper().get_rule_group_by_media(media=m, group_names=[group]):
                logger.warning(f"SC-RSS 优先级规则组「{group}」不存在或不适用于当前媒体，下轮重试")
                return None
            ti = TorrentInfo(title=item.get("title", ""), description=item.get("description", "") or "",
                             enclosure=item.get("enclosure", "") or item.get("link", ""),
                             page_url=item.get("link", ""), size=item.get("size", 0))
            kept = self._get_chain().filter_torrents(rule_groups=[group], torrent_list=[ti], mediainfo=m)
            if kept is None:
                logger.warning(f"SC-RSS 优先级规则组未返回结果（{group}），下轮重试")
                return None
            if not kept:
                self._rss_log("规则组过滤跳过", item.get("title", ""), f"不符合优先级规则组「{group}」")
                return False
            return True
        except Exception as e:
            logger.warning(f"SC-RSS 优先级规则组过滤失败（{group}）: {e}，下轮重试")
            return None

    def _rss_dl_add(self, item: dict, m, meta: MetaInfo, *, rule_checked: bool = False) -> bool:
        """提交单条洗版资源；收集阶段已筛规则时不再重复筛选，独立调用仍检查。"""
        return self._rss_download(item, rule_checked, recognized=(m, meta))

    def _rss_add_direct(self, item: dict, *, rule_checked: bool = False) -> bool:
        """普通 RSS 不做 TMDB 识别，直接通过下载器实例添加。"""
        return self._rss_download(item, rule_checked)

    def _rss_download(self, item, rule_checked, recognized=None) -> bool:
        """共享提交前的停止和规则检查，洗版另带媒体与解析信息。"""
        stop_event = self._stop_event
        try:
            if stop_event.is_set():
                return False
            enc = item.get("enclosure") or item.get("link", "")
            if not enc:
                return False
            if not rule_checked:
                allowed = self._rss_rule_pass(item, recognized[0]) if recognized else self._rss_rule_pass(item)
                if not allowed:
                    return False
            if stop_event.is_set():
                return False
            if not recognized:
                return self._rss_direct_torrent(item, enc, stop_event)
            m, meta = recognized
            ti = TorrentInfo(title=item.get("title", ""), description="",
                             enclosure=enc, page_url=item.get("link", ""), size=item.get("size", 0))
            ctx = Context(meta_info=meta, media_info=m, torrent_info=ti)

            def _do_download(content: Optional[bytes] = None) -> Tuple[Optional[str], Optional[str]]:
                if stop_event.is_set():
                    return None, None
                result = DownloadChain().download_single(
                    context=ctx, torrent_content=content,
                    downloader=self._rss_dl or None,
                    save_path=self._rss_save_path or None,
                    username="SC-RSS", return_detail=True)
                return result if isinstance(result, tuple) else (result, None)

            # 优先使用代理：开启且已配置系统代理时，先用代理取种子文件内容再交下载链；
            # 失败则关闭代理，回退直连（由下载链自行获取种子）再试一次。
            content: Optional[bytes] = None
            if self._rss_proxy_retry and settings.PROXY and not enc.lower().startswith("magnet:"):
                content, perr = self._rss_http_torrent(enc, proxies=settings.PROXY)
                if content is None:
                    logger.warning(f"SC-RSS 代理获取种子文件失败: {m.title} {perr}，回退直连")
            h, err = _do_download(content)
            if not h:
                if stop_event.is_set():
                    return False
                if content is None:
                    if err:
                        logger.warning(f"SC-RSS 下载失败: {m.title} {err}")
                    return False
                logger.warning(f"SC-RSS 下载失败: {m.title} {err}，关闭代理回退直连重试")
                h, err = _do_download()
                if not h:
                    logger.warning(f"SC-RSS 直连重试下载仍失败: {m.title} {err}")
                    return False
                logger.info(f"SC-RSS 直连重试下载成功: {m.title}")
            self._rss_schedule_rename(h, m, meta, item.get("title", ""))
            return True
        except Exception as e:
            logger.error(f"RSS {'dl' if recognized else 'direct add'} err {e}")
            return False

    def _rss_direct_torrent(self, item, enc, stop_event) -> bool:
        """磁链直接传 URL，种子文件先下载内容再添加。"""
        helper = DownloaderHelper()
        if self._rss_dl:
            svc = helper.get_service(name=self._rss_dl)
        else:
            services = (helper.get_services() or {}).values()
            svc = next((s for s in services if s.config and getattr(s.config, "enabled", True)
                        and not s.instance.is_inactive()), None)
        if not svc or not svc.instance:
            logger.warning("SC-RSS 未找到可用下载器，无法直接添加种子")
            return False
        downloader = svc.instance
        content = enc
        if not enc.lower().startswith("magnet:"):
            content = self._rss_fetch_torrent(enc, tag=f"（{item.get('title', '')}）")
            if not content:
                return False
        if stop_event.is_set():
            return False
        result = downloader.add_torrent(content=content, download_dir=self._rss_save_path or None)
        # add_torrent 返回 (是否成功, 新增种子ID列表)，旧版仅返回 bool/str。
        if not isinstance(result, tuple):
            return bool(result)
        ok = bool(result[0])
        if ok and len(result) > 1 and isinstance(result[1], (list, tuple)):
            first = next((str(x) for x in result[1] if x), None)
            if first is not None:
                self._rss_schedule_rename(first, orig_name=item.get("title", ""))
        return ok

    @staticmethod
    def _rss_size_str(item: dict) -> str:
        try:
            sz = float(item.get("size") or 0)
        except (ValueError, TypeError):
            return ""
        if sz <= 0:
            return ""
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if sz < 1024 or unit == "TB":
                return f"{sz:.2f} {unit}"
            sz /= 1024
        return ""

    def _rss_notify_text(self, item: dict, meta: MetaInfo, m=None, se_fmt: str = "") -> str:
        """通知正文：仅含类别、质量、大小、名称（不含描述）。"""
        # 类别：优先 TMDB 识别的媒体类型，否则用本地解析
        category = getattr(m, "type", None) or getattr(meta, "type", None)
        quality = getattr(meta, "resource_pix", "") or getattr(meta, "edition", "")
        fields = (("类别", getattr(category, "value", category)), ("质量", quality), ("大小", self._rss_size_str(item)))
        lines = [f"{key}: {value}" for key, value in fields if value]
        # 名称：TMDB 标题优先，否则用报文标题
        name = f"{m.title} {se_fmt}".strip() if getattr(m, "title", None) else item.get("title", "")
        lines.append(f"名称: {name}")
        return "\n".join(lines)

    def _rss_log(self, a, title, r=""):
        """RSS 处理过程日志。下载历史不持久化，但过程写入 MoviePilot 运行日志，
        便于排查识别与洗版判定。格式：[SC-RSS] 动作 | 标题 | 详情。"""
        try:
            logger.info(" | ".join(str(part) for part in (f"[SC-RSS] {a}", title, r) if part))
        except Exception:
            pass

    # ==================== 种子自动重命名 ====================

    def _rename_log(self, a, title, r=""):
        """种子重命名过程日志，格式：[SC-Rename] 动作 | 名称 | 详情。"""
        try:
            msg = f"[SC-Rename] {a}"
            if title:
                msg += f" | {title}"
            if r:
                msg += f" | {r}"
            logger.info(msg)
        except Exception:
            pass

    def _recognize_media_by_name(self, name: str, write_cache: bool = True) -> Tuple[Optional[MediaInfo], MetaInfo]:
        """按种子名称识别；本地下载监听可只读插件缓存。"""
        return self._recognize_by_name(name, write_cache=write_cache, log=self._rename_log)

    def _rename_season_episode(self, media, meta) -> str:
        """构建季集字符串（S01E01 两位数格式），电影返回空。"""
        is_tv = getattr(media, "type", None) == MediaType.TV or getattr(meta, "type", None) == MediaType.TV
        if not is_tv:
            return ""
        bs = getattr(meta, "begin_season", None)
        try:
            bs = int(bs) if bs is not None else 1
        except (TypeError, ValueError):
            bs = 1
        be = getattr(meta, "begin_episode", None)
        if be is None:
            return f"S{bs:02d}"
        try:
            be = int(be)
        except (TypeError, ValueError):
            return f"S{bs:02d}"
        ee = getattr(meta, "end_episode", None)
        try:
            ee = int(ee) if ee is not None else None
        except (TypeError, ValueError):
            ee = None
        if ee is not None and ee != be:
            return f"S{bs:02d}E{be:02d}-E{ee:02d}"
        return f"S{bs:02d}E{be:02d}"

    def _fallback_rename_dict(self, media, meta, orig_name: str) -> Dict[str, Any]:
        """主程序命名字典不可用时的兜底变量字典（键名与主程序保持一致）。"""
        title = (getattr(media, "title", None) or getattr(meta, "name", "") or "").strip()
        year = str(getattr(media, "year", "") or getattr(meta, "year", "") or "").strip()
        title_year = f"{title} ({year})" if year else title
        return {
            "original_name": orig_name or getattr(meta, "title", "") or "",
            "name": title,
            "title": title,
            "en_name": (getattr(media, "en_title", "") or getattr(meta, "en_name", "") or "").strip(),
            "original_title": (getattr(media, "original_title", "") or "").strip(),
            "year": year,
            "title_year": title_year,
            "season": getattr(meta, "season_seq", "") or "",
            "season_fmt": getattr(meta, "season", "") or "",
            "episode": getattr(meta, "episode_seqs", "") or "",
            "season_episode": self._rename_season_episode(media, meta),
            "part": getattr(meta, "part", "") or "",
            "customization": getattr(meta, "customization", "") or "",
            "edition": getattr(meta, "edition", "") or "",
            "videoFormat": getattr(meta, "resource_pix", "") or "",
            "resourceType": getattr(meta, "resource_type", "") or "",
            "effect": getattr(meta, "resource_effect", "") or "",
            "resource_term": getattr(meta, "resource_term", "") or "",
            "releaseGroup": getattr(meta, "resource_team", "") or "",
            "videoCodec": getattr(meta, "video_encode", "") or "",
            "audioCodec": getattr(meta, "audio_encode", "") or "",
            "fileExt": "",
        }

    @staticmethod
    def _sanitize_torrent_name(name: str) -> str:
        """清理渲染结果：去掉换行与路径分隔符，压缩多余空白。"""
        if not name:
            return ""
        cleaned = re.sub(r"[\r\n\t]+", " ", str(name))
        cleaned = cleaned.replace("/", " ").replace("\\", " ")
        cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
        return cleaned

    def _render_rename(self, fmt: str, meta, media, orig_name: str) -> str:
        """渲染重命名模板。

        参考「路径名称格式化」插件，优先复用主程序 TransHandler 的命名字典
        （变量与主程序整理完全一致，如 title/name/year/title_year/season/
        season_episode(S01E01)/part/videoFormat/releaseGroup/videoCodec 等），
        并通过 get_rename_path 渲染以支持智能重命名事件；主程序链路不可用时
        回退到精简变量字典 + Jinja2 直接渲染。渲染失败返回空串（保持原名）。"""
        handler = None
        try:
            from app.modules.filemanager.transhandler import TransHandler
            handler = TransHandler()
            rename_dict = handler.get_naming_dict(meta=meta, mediainfo=media)
        except Exception as exc:
            self._rename_log("命名字典构建失败", orig_name, f"{exc}，回退精简变量")
            rename_dict = None
        handler_error = None
        if rename_dict:
            try:
                rendered = handler.get_rename_path(template_string=fmt, rename_dict=rename_dict)
                return self._sanitize_torrent_name(str(rendered))
            except Exception as exc:
                handler_error = exc
        else:
            rename_dict = self._fallback_rename_dict(media, meta, orig_name)
        try:
            from jinja2 import Template
            return self._sanitize_torrent_name(Template(fmt).render(**rename_dict))
        except Exception as exc:
            self._rename_log("模板渲染失败", orig_name, str(handler_error or exc))
            return ""

    def _rename_torrent(self, qbc, thash, info, current, tag, stop_event, *,
                        label=None, media=None, meta=None, write_cache=True) -> bool:
        """共用显示名与标签操作。批量扫描没有监听来源，空模板时留待下次处理。"""
        listening = label is not None
        if self._rename_skip_tagged and tag and tag in (t.strip() for t in str(info.get("tags") or "").split(",")):
            return False
        if not listening:
            media, meta = self._recognize_media_by_name(current)
        elif media is None or meta is None:
            media, meta = self._recognize_media_by_name(current, write_cache=write_cache)
        if stop_event.is_set():
            return False
        if not media:
            if listening:
                self._rename_log(label, current, "识别失败，保持原名")
            return False
        new_name = self._render_rename(self._rename_format, meta, media, current)
        if stop_event.is_set() or (not new_name and not listening):
            return False
        changed = bool(new_name and new_name != current)
        if changed:
            qbc.torrents_rename(torrent_hash=thash, new_torrent_name=new_name)
        if not stop_event.is_set() and self._rename_skip_tagged and tag:
            with suppress(Exception):
                qbc.torrents_add_tags(tags=tag, torrent_hashes=thash)
        if changed:
            self._rename_log(f"{label or ''}重命名", current, f"-> {new_name}")
        return changed

    def _rename_run(self) -> None:
        """扫描下载器，按模板重命名种子显示名（仅 qBittorrent）。"""
        stop_event = self._stop_event
        if stop_event.is_set() or not self._rename_on:
            return
        with self._run_lock:
            if stop_event.is_set():
                return
            if self._rename_busy:
                self._rename_log("跳过", "", "上一轮重命名仍在进行")
                return
            self._rename_busy = True
        renamed = skipped = failed = 0
        try:
            try:
                services = DownloaderHelper().get_services(name_filters=self._rename_downloader or None)
            except Exception as exc:
                self._rename_log("结束", "", f"获取下载器失败: {exc}")
                return
            if not services:
                self._rename_log("结束", "", "未找到可用下载器")
                return
            tag = (self._rename_tag or "SC-renamed").strip()
            for name, service in services.items():
                if stop_event.is_set():
                    self._rename_log("结束", name, "收到停止信号")
                    break
                instance = getattr(service, "instance", None)
                stype = (getattr(service, "type", "") or "").lower()
                if not instance:
                    continue
                try:
                    if instance.is_inactive():
                        self._rename_log("跳过下载器", name, "未连接")
                        continue
                except Exception:
                    pass
                if stype != "qbittorrent":
                    self._rename_log("跳过下载器", name, f"类型 {stype} 不支持改显示名（避免改动磁盘文件）")
                    continue
                qbc = getattr(instance, "qbc", None)
                if not qbc:
                    self._rename_log("跳过下载器", name, "qBittorrent 客户端不可用")
                    continue
                try:
                    torrents, err = instance.get_torrents()
                except Exception as exc:
                    self._rename_log("取种失败", name, str(exc))
                    continue
                if err:
                    self._rename_log("取种失败", name, "下载器返回异常")
                    continue
                for t in torrents or []:
                    if stop_event.is_set():
                        self._rename_log("结束", name, "收到停止信号")
                        break
                    try:
                        thash = t.get("hash")
                        cur_name = (t.get("name") or "").strip()
                        if not thash or not cur_name:
                            continue
                        if self._rename_torrent(qbc, thash, t, cur_name, tag, stop_event):
                            renamed += 1
                        elif stop_event.is_set():
                            return
                        else:
                            skipped += 1
                    except Exception as exc:
                        failed += 1
                        self._rename_log("重命名失败", (t.get("name") if isinstance(t, dict) else "") or "", str(exc))
                        continue
            self._rename_log("完成", "", f"重命名 {renamed}，跳过 {skipped}，失败 {failed}")
        except Exception as exc:
            self._rename_log("异常", "", str(exc))
        finally:
            with self._run_lock:
                self._rename_busy = False

    def _rss_schedule_rename(self, thash, media=None, meta=None, orig_name="") -> None:
        """RSS 下载/洗版添加种子成功后，若开启「监听RSS下载」则异步触发一次重命名。

        放到后台线程执行，避免等待种子在下载器中登记（需短暂轮询）阻塞 RSS 刷新主流程。
        """
        if not (self._rename_on and self._rss_rename_listen and thash):
            return
        try:
            self._start_thread(self._rss_rename_after_add, "SC-RSSRename",
                               str(thash).strip(), media, meta, orig_name or "")
        except Exception as exc:
            self._rename_log("RSS监听", orig_name or str(thash), f"启动重命名线程失败: {exc}")

    def _rss_rename_after_add(self, thash: str, media=None, meta=None, orig_name: str = "",
                              write_cache: bool = True, label: str = "RSS监听") -> None:
        """对刚添加的指定 hash 种子触发一次重命名（仅 qBittorrent）。

        种子添加后可能尚未在下载器登记，先短暂轮询取到该种子再改名。已带媒体识别
        结果（洗版链路）时直接复用，否则按种子显示名走缓存优先识别。
        write_cache=False 时（本地搜索/订阅下载）识别结果不写入插件独立缓存。
        """
        stop_event = self._stop_event
        if stop_event.is_set() or not self._rename_on or not thash:
            return
        tag = (self._rename_tag or "SC-renamed").strip()
        try:
            # 与批量重命名保持一致：遵守「扫描下载器」配置，未选中的下载器不改名
            services = DownloaderHelper().get_services(name_filters=self._rename_downloader or None)
        except Exception as exc:
            self._rename_log(label, orig_name or thash, f"获取下载器失败: {exc}")
            return
        if stop_event.is_set():
            return
        qbs = []
        for name, service in (services or {}).items():
            instance = getattr(service, "instance", None)
            stype = (getattr(service, "type", "") or "").lower()
            if not instance or stype != "qbittorrent":
                continue
            qbc = getattr(instance, "qbc", None)
            if qbc:
                qbs.append(qbc)
        if not qbs:
            self._rename_log(label, orig_name or thash, "未找到可用的 qBittorrent 下载器")
            return
        # 轮询外层做一次循环：每轮查询所有 qB，种子在哪个下载器都能被找到，
        # 不会因为顺序在后面的下载器而先白等 12 秒。
        info, qbc = None, None
        for _ in range(8):
            for cand in qbs:
                if stop_event.is_set():
                    return
                try:
                    lst = cand.torrents_info(torrent_hashes=thash)
                except Exception:
                    lst = None
                if stop_event.is_set():
                    return
                if lst:
                    info, qbc = lst[0], cand
                    break
            if info:
                break
            if stop_event.wait(1.5):
                return
        if not info or qbc is None:
            self._rename_log(label, orig_name or thash, "未在 qBittorrent 中找到该种子，跳过重命名")
            return
        try:
            cur_name = (info.get("name") if isinstance(info, dict) else getattr(info, "name", "")) or ""
            cur_name = cur_name.strip()
            if not cur_name:
                return
            self._rename_torrent(qbc, thash, info, cur_name, tag, stop_event, label=label,
                                 media=media, meta=meta, write_cache=write_cache)
        except Exception as exc:
            self._rename_log(f"{label}重命名失败", orig_name or thash, str(exc))

    @eventmanager.register(EventType.DownloadAdded)
    def on_download_added(self, event: Event) -> None:
        """监听 MoviePilot 本地搜索/订阅等添加下载事件，触发种子重命名。

        插件自身 RSS 下载（username=SC-RSS）已由「监听RSS下载」处理，这里跳过避免重复。
        本地下载按下载器中的种子名走缓存优先识别，与批量重命名逻辑一致，但识别结果
        不写入插件独立缓存（write_cache=False）。
        """
        if not (self._rename_on and self._rename_listen_native):
            return
        data = getattr(event, "event_data", None)
        if not data:
            return
        try:
            if isinstance(data, dict):
                thash = data.get("hash")
                username = data.get("username")
                source = data.get("source")
            else:
                thash = getattr(data, "hash", None)
                username = getattr(data, "username", None)
                source = getattr(data, "source", None)
        except Exception:
            return
        if not thash:
            return
        # 跳过插件自身 RSS 下载，避免与「监听RSS下载」重复触发
        if str(username or "") == "SC-RSS":
            return
        label = "本地监听"
        orig_name = str(source or username or "")
        try:
            self._start_thread(self._rss_rename_after_add, "SC-NativeRename",
                               str(thash).strip(), None, None, orig_name,
                               write_cache=False, label=label)
        except Exception as exc:
            self._rename_log(label, orig_name or str(thash), f"启动重命名线程失败: {exc}")
