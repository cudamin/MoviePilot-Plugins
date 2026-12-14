"""RSS seen, washed and retry state transitions.

The module is independent of MoviePilot persistence. Its ordered dictionaries
preserve the existing saved formats while reservations prevent a single
refresh from processing one release more than once.
"""

from __future__ import annotations

from enum import Enum
from typing import Any

from .playback import PlaybackKey


class RssOutcome(str, Enum):
    """Final disposition of one RSS release in a refresh."""

    COMPLETE = "complete"
    DEFERRED = "deferred"
    FAILED = "failed"
    SUCCESS = "success"


class RssState:
    """Coordinate release reservations and bounded persistent RSS state."""

    def __init__(self, seen: dict | None = None, washed: dict | None = None,
                 failures: dict | None = None, *, seen_max: int = 2000,
                 washed_max: int = 3000, failure_max: int = 3,
                 failure_keep: int = 500):
        self.seen = seen if seen is not None else {}
        self.washed = washed if washed is not None else {}
        self.failures = failures if failures is not None else {}
        self.seen_max = seen_max
        self.washed_max = washed_max
        self.failure_max = failure_max
        self.failure_keep = failure_keep
        self.reserved: set[str] = set()
        self.resolved: set[str] = set()
        self.version = 0

    def begin_refresh(self) -> None:
        """Start a refresh and discard only transient reservation data."""
        self.reserved.clear()
        self.resolved.clear()

    def clear_seen(self) -> None:
        """清除报文与失败计数，保留本轮的预留和处理结果。"""
        self.seen.clear()
        self.failures.clear()
        self.version += 1

    def clear_washed(self) -> None:
        """只清除洗版历史，并使待写回的旧快照失效。"""
        self.washed.clear()
        self.version += 1

    def reserve(self, key: str) -> bool:
        """Reserve an unseen enclosure or link once for the current refresh."""
        if not key or key in self.seen or key in self.reserved:
            return False
        self.reserved.add(key)
        return True

    def finish(self, key: str, outcome: RssOutcome, *, wash_key: str = "",
               title: str = "") -> bool:
        """Apply one definitive outcome; return whether a failed release retries."""
        if not key:
            return True
        retry = True
        if outcome == RssOutcome.DEFERRED:
            self.seen.pop(key, None)
        elif outcome == RssOutcome.FAILED:
            count = self.failures.get(key, 0) + 1
            self.failures[key] = count
            self._trim(self.failures, self.failure_keep)
            retry = count < self.failure_max
            if retry:
                self.seen.pop(key, None)
            else:
                self.seen[key] = None
        else:
            self.seen[key] = None
            if outcome == RssOutcome.SUCCESS:
                self.failures.pop(key, None)
                if wash_key:
                    canonical = (parsed.serialize() if (parsed := PlaybackKey.parse(wash_key))
                                 else wash_key)
                    self.washed[canonical] = title.strip()
        self._trim(self.seen, self.seen_max)
        self._trim(self.washed, self.washed_max)
        self.resolved.add(key)
        self.version += 1
        return retry

    def finalize(self, deferred: set[str] | None = None) -> None:
        """Resolve untouched reservations as completed or explicitly deferred."""
        deferred = deferred or set()
        for key in tuple(self.reserved):
            if key not in self.resolved:
                self.finish(key, RssOutcome.DEFERRED if key in deferred else RssOutcome.COMPLETE)

    def end_refresh(self) -> None:
        """Release transient reservations after all sources have been processed."""
        self.reserved.clear()
        self.resolved.clear()

    def load(self, seen: Any, washed: Any, failures: Any) -> None:
        """Reload historical lists, dictionaries and key/title records safely."""
        self.seen.clear()
        if isinstance(seen, list):
            self.seen.update((str(key), None) for key in seen if key)
        self.washed.clear()
        if isinstance(washed, dict):
            rows = washed.items()
        elif isinstance(washed, list):
            rows = ((item.get("k") or item.get("key"), item) if isinstance(item, dict)
                    else (item, "") for item in washed)
        else:
            rows = ()
        for raw_key, value in rows:
            key = str(raw_key or "").strip()
            if not key:
                continue
            parsed = PlaybackKey.parse(key)
            canonical = parsed.serialize() if parsed else key
            title = (value.get("t") or value.get("title") or "" if isinstance(value, dict)
                     else value or "")
            title = str(title).strip()
            if title or canonical not in self.washed:
                self.washed[canonical] = title
        self.failures.clear()
        if isinstance(failures, dict):
            for key, value in failures.items():
                text = str(key or "").strip()
                try:
                    count = int(value)
                except (TypeError, ValueError):
                    continue
                if text and count > 0:
                    self.failures[text] = count
        self._trim(self.seen, self.seen_max)
        self._trim(self.washed, self.washed_max)
        self._trim(self.failures, self.failure_keep)
        self.version += 1

    def snapshot(self) -> tuple[list[str], dict[str, str], dict[str, int]]:
        """Return independently stored snapshots in the legacy data shape."""
        return list(self.seen), dict(self.washed), dict(self.failures)

    @staticmethod
    def _trim(values: dict, limit: int) -> None:
        """Keep the newest ordered entries without changing existing aliases."""
        while len(values) > limit:
            values.pop(next(iter(values)))
