"""统一搜索已存模板和发现目录，所有批量操作在提交时重新解析选择。"""

import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor


def _token(kind, *identity):
    """选择值不含地址、密钥和模型名，目录换端点后旧表单不能误选同名项。"""
    data = json.dumps(identity, ensure_ascii=False, separators=(",", ":")).encode()
    return kind + hashlib.sha256(data).hexdigest()[:32]


class CatalogMixin:
    """收藏独立于排序和切换队列，已存模板的收藏随模板备份。"""

    _DISCOVERY_STARS = "catalog_stars"

    def _favorite_ids(self) -> set[str]:
        return {p["id"] for p in self._load_profiles() if p.get("id") and p.get("favorite") is True}

    def _toggle_favorite(self, profile_id: str) -> str:
        with self._lock:
            profiles = self._load_profiles()
            profile = self._find_by_id(profiles, profile_id)
            if not profile:
                return "收藏失败：模板不存在"
            profile["favorite"] = not profile.get("favorite")
            self._save_profiles(profiles)
            return "已收藏" if profile["favorite"] else "已取消收藏"

    def _directory_stars(self):
        stored = self.get_data(self._DISCOVERY_STARS)
        return {s for s in stored if isinstance(s, str)} if isinstance(stored, list) else set()

    def _catalog_index(self, profiles, discovery):
        """收藏使用稳定的端点标识，动作标识同时绑定发现轮次。"""
        index = {}
        for p in profiles:
            if p.get("id"):
                value = _token("p", p["id"], self._endpoint_identity(self._profile_llm(p)), p.get("updated_at"))
                index[value] = p
        url = discovery.get("base_url")
        if url and discovery.get("status") not in ("running", "error"):
            for provider, info in (discovery.get("providers") or {}).items():
                if provider not in self._DISCOVER_PROVIDERS or not info.get("ok"):
                    continue
                for model in info.get("models") or []:
                    if isinstance(model, dict) and model.get("id"):
                        star = _token("d", url, provider, model["id"])
                        value = _token("d", star, discovery.get("started_at"))
                        index[value] = (provider, model, star)
        return index

    def _catalog_items(self) -> list[dict]:
        """VAutocomplete 在本地筛选标题，不回传查询内容。"""
        with self._lock:
            profiles, discovery = self._load_profiles(), self._load_discovery()
            stars = self._directory_stars()
        clean = self._page_cleaner(profiles)
        favorites, others = [], []
        for value, entry in self._catalog_index(profiles, discovery).items():
            if value.startswith("p"):
                llm = self._profile_llm(entry)
                provider = llm.get("LLM_PROVIDER") or "-"
                model, name = llm.get("LLM_MODEL"), entry.get("name")
                kind, favorite = "模板", entry.get("favorite") is True
            else:
                provider, item, star = entry
                model, name = item["id"], item.get("name")
                kind, favorite = "发现", star in stars
            label = self._DISCOVER_PROVIDERS.get(provider, provider)
            identity = f"{model} · {label}"
            title = f"{'★ ' if favorite else ''}{kind} · {identity}"
            if name and name != model and name != identity:
                name = str(name).removeprefix(f"{identity} · ")
                title += f" · {name}"
            (favorites if favorite else others).append({"title": clean(title), "value": value})
        return favorites + others

    def _catalog_batch(self, operation: str, selection, confirmed=False) -> str:
        if isinstance(selection, str):
            selection = [selection]
        if not isinstance(selection, list) or not selection or not all(isinstance(v, str) and v for v in selection):
            return "请先选择模型"
        values = list(dict.fromkeys(selection))
        if operation == "apply" and len(values) != 1:
            return "使用模型时请只选一项"
        if operation == "delete" and confirmed is not True:
            return "删除前请勾选确认"
        with self._apply_lock, self._lock:
            profiles, discovery = self._load_profiles(), self._load_discovery()
            index = self._catalog_index(profiles, discovery)
            if any(v not in index for v in values):
                return "模型目录已变化，请刷新后重新选择，本次未修改"
            saved = [index[v] for v in values if v.startswith("p")]
            found = [index[v] for v in values if v.startswith("d")]
            if operation in ("favorite", "unfavorite"):
                return self._catalog_star(profiles, saved, found, operation == "favorite")
            if operation in ("apply", "add") and found:
                return self._catalog_add(profiles, discovery, found, operation == "apply")
            if operation == "add":
                return "所选模型均为已有模板"
            if found:
                return "此操作只支持已存模板，请先添加发现的模型"
            if operation == "apply":
                return self._do_apply(saved[0]["id"])
            if operation == "delete":
                direct_id = self._mode_state().get("direct_id")
                current = self._raw_llm_config()
                if any(p["id"] == direct_id or self._deletion_blocker(p["id"]) or self._profile_is_active(p, current)
                       for p in saved):
                    return "包含当前直连、路由或聚合选中模板，请先切换，本次未删除"
                self._remove_profiles(profiles, {p["id"] for p in saved})
                return f"已删除 {len(saved)} 个模板"
            if operation in ("enqueue", "dequeue"):
                enable = operation == "enqueue"
                changed = [p for p in saved if self._in_failover_queue(p) != enable]
                for p in changed:
                    p["in_failover_queue"] = enable
                if changed:
                    self._save_queue(profiles)
                return f"已将 {len(changed)} 个模板{'加入' if enable else '移出'}自动切换队列"
            if operation != "probe":
                return "请选择有效的模型操作"
            if (self._runtime.get("probe_all") or {}).get("status") == "running":
                return "探活正在进行中，请稍后重试"
            targets = [(p["id"], self._fingerprint(self._effective_llm(self._profile_llm(p)))) for p in saved]
            progress = dict(status="running", total=len(targets), done=0, ok=0, fail=0,
                            current="所选模板", started_at=self._now(), finished_at="")
            self._runtime["probe_all"] = progress
            self._save_runtime()
            generation = self._generation
            args = targets, progress, generation, self._stop_event
        try:
            threading.Thread(target=self._probe_selected_worker, args=args, daemon=True).start()
        except RuntimeError:
            message = "所选模板探活启动失败，请稍后重试"
            self._finish_selected_probes(progress, generation, "error", message)
            return message
        return f"已开始探活所选 {len(targets)} 个模板，刷新页面查看进度"

    def _probe_selected_worker(self, targets, progress, generation, stop_event):
        """与全量探活共用进度槽，重载后旧线程不得写入新一轮的结果。"""
        def active():
            return (not self._is_cancelled(generation, stop_event)
                    and self._runtime.get("probe_all") is progress and progress["status"] == "running")

        def step(target):
            pid, fingerprint = target
            if not active():
                return
            ok, _ = self._probe_profile(pid, generation, stop_event, expected_fingerprint=fingerprint)
            with self._lock:
                if active():
                    progress["ok" if ok else "fail"] += 1
                    progress["done"] += 1
                    self._save_runtime()

        try:
            with ThreadPoolExecutor(max_workers=min(self._PROBE_WORKERS, len(targets))) as pool:
                list(pool.map(step, targets))
            status, message = "done", f"所选模板探活完成：正常 {progress['ok']} 个，失败 {progress['fail']} 个"
        except Exception:
            status, message = "error", "所选模板探活出现异常，请稍后重试"
        if self._is_cancelled(generation, stop_event):
            status, message = "error", "所选模板探活已停止"
        self._finish_selected_probes(progress, generation, status, message)

    def _finish_selected_probes(self, progress, generation, status, message):
        with self._lock:
            if (self._generation != generation or self._runtime.get("probe_all") is not progress
                    or progress["status"] != "running"):
                return
            progress.update(status=status, message=message, current="", finished_at=self._now())
            self._add_log(message)
            self._save_runtime()

    def _catalog_star(self, profiles, saved, found, enable):
        old = self._directory_stars()
        selected = {star for _, _, star in found}
        stars = old | selected if enable else old - selected
        changed = [p for p in saved if bool(p.get("favorite")) != enable]
        if old != stars:
            self.save_data(self._DISCOVERY_STARS, sorted(stars))
        if changed:
            for profile in changed:
                profile["favorite"] = enable
            try:
                self._save_profiles(profiles)
            except Exception:
                if old != stars:
                    self.save_data(self._DISCOVERY_STARS, sorted(old))
                raise
        return f"已{'收藏' if enable else '取消收藏'} {len(changed) + len(old ^ stars)} 项"

    def _catalog_add(self, profiles, discovery, found, apply):
        """显式选中的条目不受批量导入过滤器影响，仍沿用同端点密钥和查重规则。"""
        url = discovery["base_url"]
        key = self._resolve_discovery_key(url)
        if not key and any(self._provider_needs_api_key(provider) for provider, _, _ in found):
            return "添加失败：探测密钥已失效，请重新探测或填写 API Key"
        stars = self._directory_stars()
        current = self._current_llm_config()
        temperature = current.get("LLM_TEMPERATURE")
        added = 0
        for provider, model, star in found:
            # “使用”优先核对同端点已有模板的实际账号，不能绕过无密钥模板检查而另建带密钥副本。
            if apply:
                target = self._model_endpoint(provider, url, key, model)
                if any(self._profile_is_active(p, target) for p in profiles):
                    continue
            created, _ = self._append_discovered(profiles, provider, model, url, key, temperature)
            if created:
                added += 1
                if star in stars:
                    profiles[-1]["favorite"] = True
        if apply:
            provider, model, _ = found[0]
            endpoint = self._model_endpoint(provider, url, key, model)
            matches = [p for p in profiles if self._profile_is_active(p, endpoint)]
            # 查重允许无密钥模板。切换却不能因为省略密钥而误用同一地址的另一个账号。
            if key:
                exact = [p for p in matches if self._effective_llm(self._profile_llm(p)).get("LLM_API_KEY") == key]
                matches = exact or matches
            if len(matches) != 1:
                return "有多个相同端点模板，请选择具体模板使用"
            target = matches[0]
            llm = self._effective_llm(self._profile_llm(target))
            if self._mode_active() == "direct":
                if not self._profile_key_compatible(llm, current):
                    return "使用失败：模板未保存 API Key，无法沿用其他端点的密钥"
                actual_key = llm.get("LLM_API_KEY") or current.get("LLM_API_KEY")
            else:
                try:
                    actual_key = self._profile_candidate(target, profiles)["llm"].get("LLM_API_KEY")
                except ValueError as error:
                    return f"使用失败：{self._sanitize(error)}"
            if key and self._identity_text(actual_key) != key:
                return "使用失败：模板实际使用的 API Key 与探测不同，请选择具体模板"
        if added:
            self._save_profiles(profiles)
        if apply:
            return self._do_apply(target["id"])
        return f"已添加 {added} 个模板，跳过 {len(found) - added} 个已有模型"
