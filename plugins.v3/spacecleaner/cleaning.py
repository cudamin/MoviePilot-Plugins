"""Planning rules for safe SpaceCleaner deletion.

The planner has no MoviePilot side effects. It consumes record/torrent
snapshots and produces the same validated plan for preview and execution;
callers re-read file references immediately before real deletion.
"""

from __future__ import annotations

import os
import posixpath
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Optional

from .playback import PlaybackKey, PlaybackKind, playback_progress


class RawTorrent:
    """Small torrent snapshot used by the deletion planner."""

    __slots__ = ("hash", "name", "size", "save_path", "content_path", "path", "downloader")

    def __init__(self, torrent_hash: str, name: str, size: int,
                 save_path: str = "", content_path: str = "", downloader: str = ""):
        self.hash = torrent_hash
        self.name = name
        self.size = size
        self.save_path = save_path
        self.content_path = content_path
        self.path = content_path
        self.downloader = downloader


class DeletionPlanError(ValueError):
    """A deletion unit failed a mandatory preflight check."""


@dataclass(frozen=True)
class DeletionPlan:
    """Complete, side-effect-free decision for one watched resource unit."""

    unit: dict
    records: tuple[dict, ...]
    other_versions: tuple[dict, ...]
    torrents: tuple[tuple, ...]

    @property
    def all_records(self) -> list[dict]:
        return [*self.records, *self.other_versions]


class CleaningPlanner:
    """Own file-reference, downloader-scope and cross-seed deletion policy."""

    SUBTITLE_EXTS = frozenset({".srt", ".ass", ".ssa", ".sup", ".sub", ".idx", ".vtt"})
    VIDEO_EXTS = frozenset({".mkv", ".mp4", ".avi", ".ts", ".m2ts", ".mov", ".wmv", ".flv",
                            ".iso", ".rmvb", ".rm", ".mpg", ".mpeg", ".m4v", ".webm", ".vob",
                            ".strm", ".3gp", ".asf", ".tp", ".f4v"})

    @staticmethod
    def season(value: str) -> Optional[int]:
        text = (value or "").strip().upper().replace("S", "")
        return int(text) if text.isdigit() else None

    @staticmethod
    def episodes(value: str) -> set[int]:
        """解析整理记录的集号或区间，例如 E01-E12、E01,E03、01~12。"""
        result = set()
        for part in re.split(r"[,\s]+", (value or "").strip().upper().replace("E", "")):
            if part.isdigit():
                result.add(int(part))
            elif match := re.fullmatch(r"(\d+)[-~](\d+)", part):
                result.update(range(int(match[1]), int(match[2]) + 1))
        return result

    @classmethod
    def file_suffixes(cls, record: Any) -> set[str]:
        """只检查实际会删除的路径，标题及父目录均不能证明是字幕。"""
        return {Path(key[1]).suffix.lower() for side in ("src", "dest")
                if (key := cls.record_path_key(record, side))}

    @classmethod
    def is_subtitle(cls, record: Any) -> bool:
        """任一侧出现字幕后缀就排除出主视频，只有各侧均明确时才允许跟随。"""
        return not cls.SUBTITLE_EXTS.isdisjoint(cls.file_suffixes(record))

    @staticmethod
    def _subtitle_covered(value: str, covered: set[int]) -> bool:
        """字幕范围必须完整可解析，不能像旧集号解析器那样忽略不认识的片段。"""
        for part in re.split(r",\s*|\s+", (value or "").strip().upper()):
            match = re.fullmatch(r"E?(\d+)(?:[-~]E?(\d+))?", part)
            if not match:
                return False
            first, last = int(match[1]), int(match[2] or match[1])
            if first < 1 or last < first or not all(e in covered for e in range(first, last + 1)):
                return False
        return True

    @classmethod
    def matching_subtitles(cls, videos: Iterable[dict], subtitles: Iterable[dict]) -> list[dict]:
        """仅由本单元已选视频提供覆盖范围，同季的多条视频可以共同覆盖字幕。"""
        coverage = {}
        for row in videos:
            kind = row.get("type")
            if kind not in ("电影", "电视剧") or cls.VIDEO_EXTS.isdisjoint(cls.file_suffixes(row)):
                continue
            season = cls.season(row.get("seasons")) if kind == "电视剧" else None
            if not row.get("tmdbid") or (kind == "电视剧" and season is None):
                continue
            key = (row["tmdbid"], kind, season)
            coverage.setdefault(key, set()).update(cls.episodes(row.get("episodes")))

        matched = []
        for row in subtitles:
            suffixes = cls.file_suffixes(row)
            if not suffixes or not suffixes <= cls.SUBTITLE_EXTS:
                continue
            kind = row.get("type")
            season = cls.season(row.get("seasons")) if kind == "电视剧" else None
            key = (row.get("tmdbid"), kind, season)
            if key not in coverage:
                continue
            if kind == "电影" or cls._subtitle_covered(row.get("episodes"), coverage[key]):
                matched.append(row)
        return matched

    @classmethod
    def candidates(cls, records: Iterable[dict], playback: Iterable[dict], *, threshold: int,
                   downloaders: list[str], delete_other_versions: bool, by_record: bool) -> tuple[list, list]:
        """仅根据快照判断观看范围和排序。不同版本的歧义必须在下载器过滤前判定。"""
        progress = {}
        marked = {}
        priority = set()
        for row in playback:
            key = PlaybackKey.parse(row.get("k"))
            if not key:
                continue
            progress[key] = max(progress.get(key, 0.0), playback_progress(row.get("p")))
            scope = (key.tmdb_id, key.kind, key.season)
            marked[scope] = min(marked.get(scope, "9999"), str(row.get("t") or "9999"))
            if row.get("prio"):
                priority.add(scope)

        groups = {}
        subtitles = {}
        for row in records:
            tid = row["tmdbid"]
            if cls.is_subtitle(row):
                if cls.record_in_scope(row, downloaders):
                    subtitles.setdefault(tid, []).append(row)
                continue
            tv = row["type"] == "电视剧"
            season = cls.season(row["seasons"]) if tv else None
            if not tid or (tv and season is None):
                continue
            groups.setdefault((tid, season), []).append(row)

        units, skipped = [], []
        shows = {}
        movies = []
        for (tid, season), rows in groups.items():
            if not delete_other_versions and len(rows) > 1 and cls._ambiguous_versions(rows):
                skipped.append(("9999", f"未开启删除不同版本，无法确认观看版本，保留 {rows[0]['title']} {rows[0]['seasons']}"))
                continue
            eligible = [row for row in rows if cls.record_in_scope(row, downloaders)]
            if not eligible:
                continue
            if season is None:
                if progress.get(PlaybackKey.movie(tid), -1) >= threshold:
                    movies.append((tid, eligible))
            else:
                shows.setdefault(tid, {})[season] = eligible

        def add_unit(tid, rows, seasons):
            tv = bool(seasons)
            scopes = [(tid, PlaybackKind.TV, s) for s in seasons] if tv else [(tid, PlaybackKind.MOVIE, None)]
            season = seasons[0] if len(seasons) == 1 else None
            display = rows[0]["title"]
            if tv:
                episode_sets = [cls.episodes(row["episodes"]) for row in rows]
                rep = max(range(len(rows)), key=lambda i: max(episode_sets[i], default=0))
                count = len(set().union(*episode_sets))
                label = f" S{season:02d}（整季" if season is not None else f"（整剧 {len(seasons)} 季"
                display = f"{rows[rep]['title']}{label} {count} 集）"
            # 观看、版本、标题、排序和主种子仅由原记录决定。附属记录仍须经过全套删除复核。
            attached = cls.matching_subtitles(rows, subtitles[tid]) if tid in subtitles else []
            units.append({
                "records": [*rows, *attached],
                "hash": next((r["download_hash"] for r in rows if r["download_hash"]), ""),
                "tmdbid": tid, "season": season, "is_tv": tv, "display": display,
                "sort_time": min(marked.get(scope, "9999") for scope in scopes),
                "lib_time": min(str(r.get("date") or "").strip() or "9999" for r in rows),
                "prio": any(scope in priority for scope in scopes),
            })

        for tid, seasons in shows.items():
            watched = []
            for season in sorted(seasons):
                rows = seasons[season]
                last = max((e for row in rows for e in cls.episodes(row["episodes"])), default=0)
                key = PlaybackKey.tv_episode(tid, season, last)
                if last > 0 and progress.get(key, -1) >= threshold:
                    watched.append(season)
                    continue
                reason = ("无法解析季/集号" if not last else
                          f"最后一集 {key.label} " + ("未看完" if key in progress else "无播放记录"))
                skipped.append((marked.get((tid, PlaybackKind.TV, season), "9999"),
                                f"{rows[0]['title']} S{season:02d}: {reason}，整季跳过"))
            if len(watched) == len(seasons):
                add_unit(tid, [row for group in seasons.values() for row in group], watched)
            else:
                for season in watched:
                    add_unit(tid, seasons[season], [season])
        for tid, rows in movies:
            add_unit(tid, rows, [])
        sort_key = "lib_time" if by_record else "sort_time"
        units.sort(key=lambda unit: (not unit["prio"], unit[sort_key]))
        return units, skipped

    @classmethod
    def _ambiguous_versions(cls, rows: list[dict]) -> bool:
        seen = set()
        for row in rows:
            episodes = cls.episodes(row["episodes"]) if row["type"] == "电视剧" else set()
            if not episodes or seen.intersection(episodes):
                return True
            seen.update(episodes)
        return False

    @staticmethod
    def record_value(record: Any, name: str, default: Any = None) -> Any:
        return record.get(name, default) if isinstance(record, dict) else getattr(record, name, default)

    @classmethod
    def record_in_scope(cls, record: Any, downloaders: Optional[list[str]]) -> bool:
        if not downloaders:
            return True
        owner = str(cls.record_value(record, "downloader", "") or "").strip()
        return bool(owner and owner in downloaders)

    @classmethod
    def record_path_key(cls, record: Any, side: str = "src") -> Optional[tuple[str, str]]:
        fileitem = cls.record_value(record, f"{side}_fileitem", {}) or {}
        path = cls.record_value(fileitem, "path") or cls.record_value(record, side)
        if not path:
            return None
        storage = (cls.record_value(fileitem, "storage")
                   or cls.record_value(record, f"{side}_storage") or "local")
        storage = str(storage)
        # 共享引用检查取保守并集，不能因宿主混用分隔符而漏掉其他记录。实际删除另行严格核验。
        normalized = (os.path.normcase(os.path.normpath(str(path))) if storage == "local"
                      else posixpath.normpath(re.sub(r"[/\\]+", "/", str(path))))
        return storage, normalized

    @classmethod
    def index_file_references(cls, candidates: Iterable[Any], references: Iterable[Any],
                              storage_ids: Optional[dict[str, str]] = None) -> dict:
        """保留记录原键给计划核对，同一账号的别名和稳定 ID 共用引用集合。"""
        def resolve(key):
            storage, path = key
            return (storage_ids or {}).get(storage, storage), path

        file_ids = {}
        resolved = {}
        for record in candidates:
            for side in ("src", "dest"):
                if key := cls.record_path_key(record, side):
                    file_ids[key] = resolved.setdefault(resolve(key), set())
        if not file_ids:
            return {}
        for reference in references:
            reference_id = cls.record_value(reference, "id")
            for side in ("src", "dest"):
                key = cls.record_path_key(reference, side)
                if key and (ids := resolved.get(resolve(key))) is not None:
                    ids.add(reference_id)
        return file_ids

    @classmethod
    def protected_paths(cls, records: list[dict], references: dict) -> set:
        unit_ids = {record["id"] for record in records if record.get("id") is not None}
        return {
            key
            for record in records
            for side in ("src", "dest")
            if (key := cls.record_path_key(record, side))
            and not references.get(key, set()) <= unit_ids
        }

    @staticmethod
    def hash_key(value: Any) -> str:
        """索引与凭据统一用规范键，实际删除仍用下载器返回的原值。"""
        return str(value or "").strip().casefold()

    @staticmethod
    def torrent_size(torrent: Any) -> int:
        if torrent is None:
            return 0
        for attr in ("size", "total_size", "totalSize"):
            value = getattr(torrent, attr, None)
            if value:
                try:
                    return int(value)
                except (ValueError, TypeError):
                    continue
        return 0

    @staticmethod
    def torrent_name(torrent: Any) -> str:
        if torrent is None:
            return ""
        return (getattr(torrent, "name", None) or getattr(torrent, "title", None) or "").strip()

    @staticmethod
    def torrent_downloader(torrent: Any) -> str:
        if torrent is None:
            return ""
        return str(getattr(torrent, "downloader", None) or "").strip()

    @classmethod
    def torrent_paths(cls, torrent: Any) -> list[str]:
        paths = []
        for attr in ("content_path", "path"):
            value = getattr(torrent, attr, None)
            if value:
                paths.append(str(value))
        save_path = getattr(torrent, "save_path", None)
        name = cls.torrent_name(torrent)
        if save_path and name and not paths:
            paths.append(str(Path(str(save_path)) / name))
        return paths

    @classmethod
    def build_torrent_index(cls, torrents: Iterable[Any], downloader: Optional[str] = None) -> dict:
        index = {
            "by_hash": {}, "by_owner": {}, "by_content": {}, "by_path": {},
            "by_content_path": {}, "by_save_path": {},
        }
        for torrent in torrents or []:
            torrent_hash = cls.hash_key(getattr(torrent, "hash", None))
            if not torrent_hash:
                raise DeletionPlanError("下载器返回无有效哈希的任务")
            owner = cls.torrent_downloader(torrent) or str(downloader or "").strip()
            index["by_hash"].setdefault(torrent_hash, torrent)
            previous_owner = index["by_owner"].setdefault(torrent_hash, owner)
            if previous_owner != owner:
                # Keep path/content indexes but make an ambiguous hash un-deletable.
                index["by_hash"][torrent_hash] = None
                index["by_owner"][torrent_hash] = None
            size = cls.torrent_size(torrent)
            name = cls.torrent_name(torrent)
            if size and name:
                index["by_content"].setdefault((size, name), []).append(torrent_hash)
            for path in cls.torrent_paths(torrent):
                index["by_path"].setdefault(str(Path(path)), torrent_hash)
            for attr, bucket in (("content_path", "by_content_path"),
                                 ("save_path", "by_save_path")):
                value = str(getattr(torrent, attr, None) or "").strip()
                if value:
                    index[bucket].setdefault(str(Path(value)), []).append(torrent_hash)
        return index

    @classmethod
    def drop_torrents_from_index(cls, index: Optional[dict], hashes: set) -> None:
        if not hashes or not index:
            return
        hashes = {cls.hash_key(h) for h in hashes}
        for torrent_hash in hashes:
            index["by_hash"].pop(torrent_hash, None)
            index.get("by_owner", {}).pop(torrent_hash, None)
        for bucket in ("by_content", "by_content_path", "by_save_path"):
            for key, torrent_hashes in list((index.get(bucket) or {}).items()):
                kept = [torrent_hash for torrent_hash in torrent_hashes if torrent_hash not in hashes]
                if kept:
                    index[bucket][key] = kept
                else:
                    index[bucket].pop(key, None)
        for key, torrent_hash in list(index["by_path"].items()):
            if torrent_hash in hashes:
                index["by_path"].pop(key, None)

    @classmethod
    def collect_record_torrent_hashes(cls, records: list[dict], index: dict,
                                      downloaders: Optional[list[str]] = None,
                                      configured_dirs: Optional[list[Path]] = None) -> list[tuple[str, bool]]:
        hashes: list[tuple[str, bool]] = []
        order: dict[str, int] = {}

        def add(torrent_hash: str, delete_files: bool = True) -> None:
            torrent_hash = cls.hash_key(torrent_hash)
            if not torrent_hash:
                return
            if torrent_hash in order:
                index_in_list = order[torrent_hash]
                if delete_files and not hashes[index_in_list][1]:
                    hashes[index_in_list] = (torrent_hash, True)
                return
            order[torrent_hash] = len(hashes)
            hashes.append((torrent_hash, delete_files))

        by_path = (index or {}).get("by_path") or {}
        protected = {str(Path(path)) for path in (configured_dirs or [])}
        for record in records:
            if not cls.record_in_scope(record, downloaders):
                continue
            download_hash = cls.hash_key(record.get("download_hash"))
            if download_hash:
                add(download_hash, False)
            fileitem = record.get("src_fileitem") or {}
            source = fileitem.get("path") or record.get("src", "")
            if not source or not by_path:
                continue
            storage = fileitem.get("storage") or record.get("src_storage") or "local"
            if storage != "local" and not str(source).startswith(f"{storage}:"):
                source = f"{storage}:{source}"
            source_path = Path(source)
            for level, candidate in enumerate((source_path, *source_path.parents)):
                key = str(candidate)
                if key in protected or level > 3:
                    break
                torrent_hash = by_path.get(key)
                if not torrent_hash:
                    continue
                add(torrent_hash, key == str(source_path))
                break
        return hashes

    @classmethod
    def collect_torrents_to_delete(cls, download_hash: str, index: dict,
                                   owner: str = "") -> list[tuple]:
        result = []
        download_hash = cls.hash_key(download_hash)
        if not download_hash:
            return result
        by_hash = (index or {}).get("by_hash") or {}
        if download_hash not in by_hash:
            raise DeletionPlanError(f"下载器快照中没有任务 {download_hash}")
        main_torrent = by_hash.get(download_hash)
        if main_torrent is None:
            raise DeletionPlanError(f"{download_hash} 在多个下载器中存在")
        actual_owner = (index.get("by_owner", {}).get(download_hash)
                        or cls.torrent_downloader(main_torrent))
        if not actual_owner:
            raise DeletionPlanError(f"{download_hash} 的下载器归属无法确认")
        if owner and owner != actual_owner:
            raise DeletionPlanError(
                f"{download_hash} 整理记录归属 @{owner}，任务归属 @{actual_owner or '未知'}"
            )
        main_name = cls.torrent_name(main_torrent)
        main_size = cls.torrent_size(main_torrent)
        result.append((main_torrent.hash, main_name or download_hash, False, actual_owner))
        if not main_size:
            return result
        candidates = set(((index or {}).get("by_content") or {}).get((main_size, main_name), []))
        value = str(getattr(main_torrent, "content_path", None) or "").strip()
        if value:
            key = str(Path(value))
            for torrent_hash in ((index or {}).get("by_content_path") or {}).get(key, []):
                torrent = by_hash.get(torrent_hash)
                if torrent is None or cls.torrent_size(torrent) == main_size:
                    candidates.add(torrent_hash)
        for torrent_hash in candidates:
            if torrent_hash == download_hash:
                continue
            torrent = by_hash.get(torrent_hash)
            if torrent is None:
                raise DeletionPlanError(f"辅种 {torrent_hash} 的下载器归属不明")
            owner = index.get("by_owner", {}).get(torrent_hash) or cls.torrent_downloader(torrent)
            if not owner:
                raise DeletionPlanError(f"辅种 {torrent_hash} 的下载器归属无法确认")
            result.append((torrent.hash, cls.torrent_name(torrent) or torrent_hash, True, owner))
        return result

    @classmethod
    def plan_torrents(cls, records: list[dict], index: dict,
                      downloaders: Optional[list[str]], fallback_hash: str,
                      configured_dirs: Optional[list[Path]] = None) -> list[tuple]:
        owners = {}
        for record in records:
            torrent_hash = cls.hash_key(record.get("download_hash"))
            owner = str(record.get("downloader") or "").strip()
            if torrent_hash and owner and owners.setdefault(torrent_hash, owner) != owner:
                raise DeletionPlanError(f"{torrent_hash} 的整理记录归属多个下载器")
        hashes = cls.collect_record_torrent_hashes(records, index,
                                                  downloaders=downloaders,
                                                  configured_dirs=configured_dirs)
        fallback_hash = cls.hash_key(fallback_hash)
        if not hashes and fallback_hash:
            hashes = [(fallback_hash, False)]
        planned = {}
        for torrent_hash, _safe_files in hashes:
            for task in cls.collect_torrents_to_delete(torrent_hash, index, owners.get(torrent_hash, "")):
                if downloaders and task[3] not in downloaders:
                    raise DeletionPlanError(
                        f"{task[0]} 的下载器 {task[3] or '未知'} 不在清理范围"
                    )
                key = cls.hash_key(task[0])
                if not task[2] or key not in planned:
                    planned[key] = task
        return list(planned.values())

    @classmethod
    def plan_unit(cls, unit: dict, other_versions: list[dict], references: dict,
                  index: dict, downloaders: Optional[list[str]],
                  configured_dirs: Optional[list[Path]] = None) -> DeletionPlan:
        records = tuple(unit.get("records") or ())
        others = tuple(other_versions or ())
        all_records = [*records, *others]
        if not records or any(record.get("id") is None for record in all_records):
            raise DeletionPlanError("缺少可核验的整理记录")
        if any(not cls.record_in_scope(record, downloaders) for record in all_records):
            raise DeletionPlanError("单元含有扫描范围外的整理记录")
        subtitles = [row for row in records if cls.is_subtitle(row)]
        if subtitles:
            videos = [row for row in records if not cls.is_subtitle(row)]
            if len(cls.matching_subtitles(videos, subtitles)) != len(subtitles):
                raise DeletionPlanError("字幕没有匹配的主视频或季集范围")
        if any(cls.is_subtitle(row) for row in others):
            raise DeletionPlanError("字幕不能作为其他版本删除")
        for record in all_records:
            for side in ("src", "dest"):
                key = cls.record_path_key(record, side)
                if key and record["id"] not in references.get(key, ()):
                    raise DeletionPlanError("整理记录已变化或无法确认文件引用")
        protected = cls.protected_paths(all_records, references)
        if protected:
            raise DeletionPlanError("文件仍被其他整理记录引用")
        torrents = cls.plan_torrents(all_records, index, downloaders,
                                     unit.get("hash", ""), configured_dirs)
        return DeletionPlan(unit, records, others, tuple(torrents))
