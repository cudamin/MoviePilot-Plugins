"""供应商模板的脱敏迁移和本地版本历史。备份不保存、导入或回滚密钥。"""

import base64
import hashlib
import json
import math
import os
import re
import uuid
from copy import deepcopy
from functools import lru_cache
from urllib.parse import urlsplit

_HISTORY = "profile_history_v1"
_FORMAT = "mp-switch-profiles"
_MAX_SIZE = 2 * 1024 * 1024
_MAX_ITEMS = 1000
_ENCRYPTION = b"mp-switch-profiles-v1"


def _require(condition, message="备份中的模板字段无效"):
    if not condition:
        raise ValueError(message)


def _cipher(password, salt):
    """按备份独立派生密钥，未安装可选依赖时仍可使用普通 JSON。"""
    _require(isinstance(password, str) and 10 <= len(password) <= 1024, "加密备份密码需为 10 至 1024 个字符")
    try:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    except ImportError:
        raise ValueError("当前环境缺少 cryptography，无法使用密码备份") from None
    key = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, 600_000, dklen=32)
    return AESGCM(key)


def _pack(rows, password):
    data = {"format": _FORMAT, "version": 1, "profiles": rows}
    raw = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    if password:
        salt, nonce = os.urandom(16), os.urandom(12)
        sealed = _cipher(password, salt).encrypt(nonce, raw, _ENCRYPTION)
        raw = json.dumps({"encrypted_v1": base64.b64encode(salt + nonce + sealed).decode()}).encode()
    _require(len(raw) <= _MAX_SIZE, "备份超过 2 MiB，请分批导出")
    return raw.decode()


def _unpack(text, password):
    _require(isinstance(text, str) and len(text.encode()) <= _MAX_SIZE, "备份需为不超过 2 MiB 的 JSON")
    try:
        data = json.loads(text)
    except (ValueError, RecursionError):
        raise ValueError("无法读取备份 JSON") from None
    if isinstance(data, dict) and "encrypted_v1" in data:
        _require(password, "请输入备份密码")
        try:
            blob = base64.b64decode(data["encrypted_v1"], validate=True)
        except (ValueError, TypeError):
            raise ValueError("备份密文损坏") from None
        _require(len(blob) >= 44, "备份密文损坏")
        cipher = _cipher(password, blob[:16])
        from cryptography.exceptions import InvalidTag

        try:
            data = json.loads(cipher.decrypt(blob[16:28], blob[28:], _ENCRYPTION))
        except (InvalidTag, ValueError, RecursionError):
            raise ValueError("密码不正确或备份已损坏") from None
    elif password:
        raise ValueError("这是明文备份，请清空密码后再导入")
    if isinstance(data, dict):
        _require(data.get("format", _FORMAT) == _FORMAT and data.get("version", 1) == 1, "不支持的备份格式或版本")
        data = data.get("profiles")
    # 2.x/3.x 直接存储的模板数组也可导入。旧 id、密钥和健康状态一律不继承。
    _require(isinstance(data, list) and len(data) <= _MAX_ITEMS, "每次最多导入 1000 个模板")
    return data


def _safe_endpoint(url):
    if not url:
        return True
    try:
        parsed = urlsplit(url)
        return (parsed.scheme in ("http", "https") and parsed.hostname and parsed.username is None
                and parsed.port != 0 and "?" not in url and "#" not in url
                and not re.search(r"[\s\\\x00-\x1f]", url))
    except (ValueError, TypeError):
        return False


class BackupMixin:
    """迁移只操作模板表，不导入权限、代理指针、运行记录或系统设置。"""

    def _redacted_rows(self, profiles, *, local=False, wanted=None):
        secrets = {self._identity_text(self._profile_llm(p).get("LLM_API_KEY")) for p in profiles}
        secrets = sorted((s for s in secrets if len(s) >= 4), key=len, reverse=True)

        @lru_cache(maxsize=256)
        def clean_text(value):
            text = self._sanitize(value)
            for secret in secrets:
                text = text.replace(secret, "***")
            return text

        def clean(value):
            if isinstance(value, str):
                return clean_text(value)
            return value if isinstance(value, (int, float)) else None

        rows = []
        for profile in profiles:
            if wanted is not None and profile["id"] not in wanted:
                continue
            original = self._profile_llm(profile)
            llm = {key: clean(original[key]) for key in self._LLM_SETTING_KEYS
                   if key in original and key not in self._SENSITIVE_SETTING_KEYS}
            address = llm.get("LLM_BASE_URL")
            unsafe = not _safe_endpoint(address) or address != original.get("LLM_BASE_URL")
            if unsafe:
                _require(local, "地址包含凭据、参数或格式无效，请检查端点后再导出")
                llm.pop("LLM_BASE_URL", None)
            row = {"name": clean(profile.get("name")), "snapshot": {"llm": llm},
                   "favorite": bool(profile.get("favorite")), "in_failover_queue": self._in_failover_queue(profile)}
            if local:
                row.update(id=profile["id"], created_at=profile.get("created_at"), unsafe=unsafe)
                if profile.get("source") in ("discover", "import"):
                    row["source"] = profile["source"]
            rows.append(row)
        return rows

    def _export_profiles(self, password: str = "", ids: list[str] | None = None) -> str:
        """选择性导出模板。明文和密码保护模式均不携带 API Key。"""
        with self._lock:
            profiles = self._load_profiles()
        wanted = None
        if ids is not None:
            _require(isinstance(ids, list) and all(isinstance(i, str) for i in ids), "选择的模板无效")
            wanted = set(ids)
            _require(wanted <= {p["id"] for p in profiles}, "所选模板已经发生变化")
        _require(len(profiles if wanted is None else wanted) <= _MAX_ITEMS, "每次最多导出 1000 个模板，请分批选择")
        return _pack(self._redacted_rows(profiles, wanted=wanted), password)

    def _validate_backup_row(self, item):
        _require(isinstance(item, dict) and isinstance(item.get("snapshot"), dict))
        raw = self._profile_llm(item)
        _require(isinstance(raw, dict) and not raw.keys() - set(self._LLM_SETTING_KEYS))
        llm = {k: v for k, v in raw.items() if k not in self._SENSITIVE_SETTING_KEYS}
        for key, value in llm.items():
            if key in ("LLM_TEMPERATURE", "LLM_MAX_CONTEXT_TOKENS"):
                _require(value is None or (type(value) in (int, float) and -100 <= value <= 10**9 and math.isfinite(value)))
                if key == "LLM_MAX_CONTEXT_TOKENS" and value is not None:
                    _require(type(value) is int and value >= 0)
            elif key == "LLM_USE_PROXY" or key.startswith("LLM_SUPPORT_"):
                _require(type(value) is bool or value is None)
            else:
                _require(value is None or (isinstance(value, str) and len(value) <= 2048 and value.isprintable()))
        _require(self._identity_text(llm.get("LLM_MODEL")) and self._identity_text(llm.get("LLM_PROVIDER")))
        for key, options in (("LLM_API_PROTOCOL", self._API_PROTOCOL_OPTIONS),
                             ("LLM_WEB_SEARCH_MODE", self._WEB_SEARCH_MODE_OPTIONS),
                             ("LLM_THINKING_LEVEL", self._THINKING_LEVEL_OPTIONS)):
            _require(not llm.get(key) or llm[key] in dict(options))
        _require(_safe_endpoint(llm.get("LLM_BASE_URL")), "不支持的端点地址，请检查协议、凭据和参数")
        name = item.get("name")
        _require(isinstance(name, str) and name.strip() and name.isprintable() and len(name) <= 512)
        _require(all(type(item.get(key, False)) is bool for key in ("favorite", "in_failover_queue")))
        return {"name": name.strip(), "snapshot": {"llm": llm}, "favorite": item.get("favorite", False),
                "in_failover_queue": False}

    def _import_profiles(self, text: str, password: str = "", *, confirm: bool = False) -> str:
        """完整校验后按端点和名称合并。预览无副作用，确认时按最新状态重新计算。"""
        items = [self._validate_backup_row(item) for item in _unpack(text, password)]
        with self._apply_lock, self._lock:
            profiles = list(self._load_profiles())
            names = {p["name"].casefold() for p in profiles}
            identities = {self._endpoint_identity(self._profile_llm(p)) for p in profiles}
            matched = conflicts = added = 0
            for item in items:
                identity = self._endpoint_identity(self._profile_llm(item))
                name = item["name"].casefold()
                if identity in identities:
                    matched += 1
                elif name in names:
                    conflicts += 1
                else:
                    identities.add(identity)
                    names.add(name)
                    added += 1
                    profiles.append({**self._new_profile(item["name"]), **item, "source": "import"})
            if confirm is True and added:
                self._save_queue(profiles)
        prefix = "已合并" if confirm is True else "预览"
        return f"{prefix}：新增 {added} 个，跳过重复 {matched} 个、同名冲突 {conflicts} 个。不导入密钥，新模板不加入自动切换队列。"

    def _history_entries(self):
        data = self.get_data(_HISTORY)
        if not isinstance(data, list):
            return []
        # 异常条目不得阻止用户进入设置页。这里只读取，不修写历史。
        return [entry for entry in data if isinstance(entry, dict)
                and isinstance(entry.get("id"), str) and re.fullmatch("[0-9a-f]{32}", entry["id"])
                and isinstance(entry.get("created_at"), str)
                and isinstance(entry.get("profiles"), list) and entry.get("count") == len(entry["profiles"])][:20]

    def _remember_profiles(self, profiles):
        """在状态锁内先保存旧版本，忽略探活、更新时间和无效写入。"""
        previous = self._load_profiles()

        def relevant(rows):
            return [{k: v for k, v in p.items() if k not in ("health", "updated_at")} for p in rows]

        if relevant(previous) == relevant(profiles):
            return
        rows = self._redacted_rows(previous, local=True)
        entry = {"id": uuid.uuid4().hex, "created_at": self._now(), "count": len(rows), "profiles": rows}
        previous_history = self._history_entries()
        self.save_data(_HISTORY, [entry, *previous_history[:19]])
        return previous_history

    def _write_profiles_with_history(self, profiles):
        """模板写入失败时撤回本次预先登记的历史，避免挤掉旧版本。"""
        previous_history = self._remember_profiles(profiles)
        try:
            self.save_data(self.DATA_KEY_PROFILES, profiles)
        except Exception:
            if previous_history is not None:
                self.save_data(_HISTORY, previous_history)
            raise

    def _backup_versions(self) -> list[dict]:
        with self._lock:
            return [{k: entry[k] for k in ("id", "created_at", "count")} for entry in self._history_entries()]

    def _restore_profiles(self, version: str, *, confirm: bool = False) -> str:
        """回滚保留正在使用的模板及其密钥。其他模板只从自身同端点继承当前密钥。"""
        with self._apply_lock, self._lock:
            entry = self._find_by_id(self._history_entries(), version)
            _require(entry, "历史版本不存在或已过期")
            current = self._load_profiles()
            by_id = {p["id"]: p for p in current}
            state = self._mode_state()
            protect = {state["direct_id"], state["route_id"], *state["stack_members"], self._selected_stack_id()}
            direct = state.get("direct_snapshot") if self._mode_active() != "direct" else self._raw_llm_config()
            protected = [p for p in current if p["id"] in protect or (direct and self._profile_is_active(p, direct))]
            protected_ids = {p["id"] for p in protected}
            reserved = {p["name"] for p in protected}
            restored = []
            for row in entry["profiles"]:
                pid = row["id"]
                if pid in protected_ids:
                    restored.append(by_id[pid])
                    continue
                _require(not row.get("unsafe"), "历史版本含无法安全恢复的端点，未做更改")
                _require(row["name"] not in reserved, "模板名称与正在使用的配置冲突，未做更改")
                profile = deepcopy(row)
                profile.pop("unsafe", None)
                llm = self._profile_llm(profile)
                old = self._profile_llm(by_id.get(pid))
                key = old.get("LLM_API_KEY")
                if key and self._include_credentials and self._endpoint_identity(llm) == self._endpoint_identity(old):
                    llm["LLM_API_KEY"] = key
                else:
                    profile["in_failover_queue"] = False
                profile.update(updated_at=self._now(), health={"status": "unknown", "fail_count": 0})
                restored.append(profile)
            restored_ids = {p["id"] for p in restored}
            restored.extend(p for p in protected if p["id"] not in restored_ids)
            removed = len(set(by_id) - restored_ids - protected_ids)
            if confirm is True:
                self._save_queue(restored)
        prefix = "已回滚" if confirm is True else "回滚预览"
        return (f"{prefix}：共 {len(restored)} 个模板，保留在用 {len(protected)} 个，移除 {removed} 个。"
                "历史不含密钥，已删除或更改端点的模板需重新配置。")
