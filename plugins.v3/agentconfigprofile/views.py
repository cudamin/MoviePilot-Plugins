"""MP Switch 供应商详情与仪表盘。浏览和启用模式分别走不同的宿主动作。"""

from functools import cache, partial, partialmethod

from .forms import WRAP, build_form, group, node, read_modes
from .mode_icons import mode_svg
from .modes import MODE_NAMES
from .page_style import PAGE_STYLE

SOURCE_URL = "https://github.com/farion1231/cc-switch?tab=readme-ov-file"
_DESCRIPTIONS = {
    "direct": "在列表中选择配置，直接连接供应商。",
    "route": "通过本地网关连接供应商，可开启故障转移。",
    "stack": "将供应商加入聚合后，在目录中选择模型。",
}
_wrap = partial(group, "ms-wrap")
_heading = partial(group, "ms-section-heading")
_actions = partial(group, "ms-actions")


def _text(value, classes="ms-muted"):
    return node("div", value, classes=classes, style=WRAP)


def _tag(value, primary=False):
    return node("span", value, classes="ms-tag ms-tag-primary" if primary else "ms-tag")


def _icon(name):
    return {**node("span", classes="ms-icon", **{"aria-hidden": "true"}), "html": mode_svg(name)}


def _tool(icon, title, subtitle, *children):
    heading = group("ms-tool-heading", _icon(icon), _wrap(node("strong", title), _text(subtitle)), tag="summary")
    return group("ms-tool", heading, group("ms-tool-body", *children), tag="details")


def _confirm(title, warning, button):
    # 首次展开只显示影响范围。只有明确点击确认按钮才触发宿主动作。
    return group("ms-confirm", node("summary", title), group("ms-confirm-body", _text(warning), button), tag="details")


class ViewMixin:
    def get_form(self) -> tuple[list[dict], dict]:
        return build_form(self)

    def _api_btn(self, text: str, path: str, params: dict, color="primary", variant="text", size="small",
                 title="", *, icon="", disabled=False, attrs=None) -> dict:
        """保留旧按钮签名。鉴权参数仅放入 PageRender 的 GET 请求。"""
        query = {**(params or {}), "apikey": self._settings.API_TOKEN}
        props = {"color": color, "variant": variant, "size": size, "class": "ms-button", "disabled": disabled,
                 "aria-label": title or text, "title": title or text, "style": "text-transform: none; letter-spacing: 0;"}
        if icon:
            props["prepend-icon"] = icon
        props.update(attrs or {})
        click = {"api": f"plugin/{type(self).__name__}/{path}", "method": "get", "params": query}
        return {"component": "VBtn", "props": props, "text": text, "events": {"click": click}}

    _button = partialmethod(_api_btn, params=None, color="default")

    def _page_cleaner(self, profiles):
        """同一轮渲染共用已保存密钥列表，优先遮盖较长的密钥。"""
        secrets = sorted({str(self._profile_llm(p).get("LLM_API_KEY") or "") for p in profiles} - {""},
                         key=len, reverse=True)

        def clean(value):
            text = str(value or "")
            for secret in secrets:
                text = text.replace(secret, "***")
            return self._sanitize(text)

        return clean

    def _health_label(self, profile: dict) -> tuple[str, str]:
        state = self._circuit_for(self._effective_llm(self._profile_llm(profile))).get_state().value
        if state == "open":
            return "熔断冷却中", "error"
        if state == "half_open":
            return "恢复确认中", "warning"
        health = profile.get("health") or {}
        if health.get("status") == "fail":
            return "探活失败", "error"
        if self._health_is_fresh(profile):
            return f"正常 · {self._to_int(health.get('duration_ms'), 0)} ms", "success"
        return ("检查已过期" if health.get("status") == "ok" else "未探活"), "muted"

    def _page_modes(self, profiles, current):
        modes = read_modes(self)
        ready = getattr(self, "_mode_ready", None)
        modes["ready"] = bool(modes["available"] and callable(ready) and ready())
        modes["legacy"] = modes["active"] == modes["view"] == "direct" and not any(
            modes.get(key) for key in ("explicit_mode", "direct_id", "route_id"))
        if not modes.get("direct_id"):
            modes["direct_id"] = next((p.get("id") for p in profiles if self._profile_is_active(p, current)), "") or ""
        modes["route_id"] = modes.get("route_id") or ""
        modes["stack_default_id"] = modes.get("stack_default_id") or modes["route_id"]
        modes["stack_members"] = modes.get("stack_members") or []
        return modes

    def _mode_tabs(self, modes):
        tabs = []
        for mode, name in MODE_NAMES.items():
            selected, active = modes["view"] == mode, modes["active"] == mode
            classes = f"ms-mode-tab ms-mode-{mode}" + (" is-selected" if selected else "") + (" is-current" if active else "")
            tab = self._button(name, "mode_view", params={"mode": mode}, size="default", title=f"查看{name}模式",
                               attrs={"class": classes, "aria-pressed": selected})
            del tab["text"]
            tab["content"] = [_icon(mode), node("span", name)]
            if active:
                tab["content"].append(node("span", classes="ms-mode-dot", role="img", **{"aria-label": "当前生效"}))
            tabs.append(tab)
        return group("ms-mode-tabs", *tabs, role="group", **{"aria-label": "供应商模式"})

    def _mode_activation(self, modes, has_profiles):
        view, active = modes["view"], modes["active"]
        name = MODE_NAMES[view]
        running = view == active and (active == "direct" or modes["ready"])
        reason = ""
        if view != "direct" and not self._enabled:
            reason = "请先在设置中启用 MP Switch。"
        elif view != "direct" and not has_profiles:
            reason = "请先保存或导入供应商配置。"
        status = f"预览{name} · {MODE_NAMES[active]}仍在生效" if view != active else f"{name}网关尚未就绪"
        info = _text(_DESCRIPTIONS[view]) if running else _wrap(
            _text(status, "ms-preview"), _text(reason or _DESCRIPTIONS[view]))
        controls = []
        if view == "route":
            on = bool(self._auto_failover)
            title = ("关闭故障转移" if on else "开启故障转移") if running else "请先启用路由模式"
            controls.append(self._button("故障转移", "toggle_failover", title=title, disabled=not running,
                                         attrs={"role": "switch", "aria-checked": on, "class": "ms-failover"}))
        action = "重新启用" if view == active else f"启用{name}"
        controls.append(self._button("已生效" if running else action, "mode_activate", params={"mode": view},
                                     variant="text" if running else "flat", disabled=running or bool(reason) or not modes["available"],
                                     attrs={"class": "ms-mode-activate is-running" if running else "ms-mode-activate"},
                                     title=f"{name}模式已生效" if running else reason or f"启用{name}模式"))
        return group(f"ms-activation ms-mode-{view}", self._mode_tabs(modes), info, _actions(*controls),
                     tag="section", **{"aria-label": "连接模式"})

    def _stack_catalog(self, modes, clean, catalog):
        selected = str(modes.get("selected_model") or "")
        entry = self._find_by_id(catalog, selected) or {}
        label = clean(entry.get("model") or selected) if selected else f"默认 · {clean(modes.get('default_model') or '尚未配置模型')}"
        running = modes["active"] == "stack" and modes["ready"]
        rows = []
        for item in catalog:
            alias = str(item.get("id") or "")
            if not alias:
                continue
            chosen, name = alias == selected, clean(item.get("name") or alias)
            description = clean(item.get("provider_name") or "默认供应商")
            model = clean(item.get("model") or name)
            description = description.removeprefix(f"{model} · ")
            button = self._button("已选择" if chosen else "选择模型", "stack_model", params={"model": alias},
                                  variant="tonal" if chosen else "outlined", disabled=chosen or not running,
                                  title=f"选择聚合模型 {name}" if running else "请先启用聚合模式")
            rows.append(group("ms-catalog-row" + (" is-selected" if chosen else ""),
                              _wrap(_text(model, "ms-catalog-name"), _text(description)), button))
        return group("ms-catalog ms-mode-stack", _heading(node("h2", "聚合模型目录"), _tag(f"{len(rows)} 个模型")),
                     _text(f"当前选择：{label}"), group("ms-catalog-list", *rows) if rows else
                     _text("加入聚合成员后，已配置的模型会出现在这里。", "ms-muted mt-3"), tag="section")

    def _endpoint(self, llm, provider_label):
        provider = self._identity_text(llm.get("LLM_PROVIDER"))
        label = provider_label(provider)
        address = f"{label} · {self._host_of(llm.get('LLM_BASE_URL') or '')}"
        return label, address

    def _provider_card(self, profile, index, total, current, clean, modes, provider_label, *, primary, queued, health):
        pid, name = profile.get("id"), clean(profile.get("name") or "未命名配置")
        view, running = modes["view"], modes["view"] == modes["active"]
        target = pid == modes.get("stack_default_id" if view == "stack" else f"{view}_id")
        if view == "direct" and not modes["available"]:
            target = self._profile_is_active(profile, current)
        active = target and running and (view == "direct" or modes["ready"])
        show_queue = (view == "route" and self._auto_failover) or modes.get("legacy")
        button = partial(self._button, params={"pid": pid})
        tags, actions, more = [], [], []
        favorite = profile.get("favorite") is True
        if favorite:
            tags.append(_tag("★ 收藏", True))
        more.append(button("取消收藏" if favorite else "收藏", "favorite", title=f"{'取消收藏' if favorite else '收藏'} {name}"))
        if show_queue and primary:
            tags.append(_tag("首选", True))
        if target and not active and view != "stack":
            tags.append(_tag("直连时使用" if view == "direct" else "路由目标"))
        variant = "tonal" if active else "flat"
        if view == "direct":
            title = f"{'正在使用' if active else '使用'} {name}" if running else "请先启用直连模式"
            actions.append(button("使用中" if active else "使用", "apply", variant=variant, color="primary",
                                  disabled=active or not running, title=title))
        elif view == "route" and not self._auto_failover:
            label = "路由中" if active else "已选择" if target else "路由到此"
            locked = not running or not modes["ready"]
            actions.append(button(label, "route_select", variant=variant, color="primary", disabled=target or locked,
                                  title="请先启用路由模式" if locked else f"路由到 {name}"))
        elif view == "stack":
            member = target or pid in modes.get("stack_members", [])
            tags.append(_tag("默认成员" if target else "聚合成员" if member else "未加入聚合", target))
            key = next((k for k, owner in (modes.get("stack_keys") or {}).items() if owner == pid), "")
            selected = running and key and str(modes.get("selected_model") or "").startswith(f"ccs-{key}/")
            label = "移出聚合" if member else "加入聚合"
            title = "默认成员不能移出聚合，请先设置其他默认成员" if target else f"{label}：{name}"
            if selected:
                title = "请先选择其他模型，再移出当前模型所属供应商"
                tags.append(_tag("正在使用" if modes["ready"] else "已选择", True))
            active = bool((selected and modes["ready"]) or (active and not modes.get("selected_model")))
            actions.append(button(label, "stack_toggle", variant="outlined", disabled=bool(target or selected), title=title))
            if not target:
                locked = modes["active"] == "route"
                more.append(button("设为默认", "stack_default", disabled=locked,
                                   title="路由运行中不能更改聚合默认成员" if locked else f"将 {name} 设为聚合默认成员"))
        if show_queue:
            if active and view == "route":
                tags.append(_tag("路由中", True))
            if not primary:
                tags.append(_tag("队列中" if queued else "仅手动"))
            verb = "移出" if queued else "加入"
            destination = more if modes["legacy"] and not self._auto_failover else actions
            destination.append(button(f"{verb}队列", "toggle_queue", title=f"{verb}自动切换队列：{name}"))
        actions.insert(0, button("探活", "probe", variant="outlined", title=f"检查 {name} 的连接"))
        llm = self._effective_llm(self._profile_llm(profile))
        label, address = self._endpoint(llm, provider_label)
        avatar = {"openai": "O", "anthropic": "A", "deepseek": "D"}.get(str(llm.get("LLM_PROVIDER")), str(label or "M")[:1])
        model = clean(llm.get("LLM_MODEL") or "未设置模型")
        # 自动命名已经包含模型和端点，拆成两行显示，动作仍使用原名和 ID。
        address = clean(address)
        generated = profile.get("source") == "discover" and name == f"{model} · {address}"
        heading = group("ms-provider-title", node("h3", model if generated else name, style=WRAP), *tags)
        meta = address if generated or name in (model, f"{llm.get('LLM_PROVIDER')} / {model}") else f"{model} · {address}"
        main = group("ms-provider-head", node("div", avatar, classes="ms-avatar", **{"aria-hidden": "true"}),
                     _wrap(heading, _text(meta)))
        state, tone = health
        bottom = group("ms-provider-bottom", node("span", state, classes=f"ms-status ms-tone-{tone}"), _actions(*actions))
        checked = profile.get("health") or {}
        summary = f"协议：{llm.get('LLM_API_PROTOCOL') or 'auto'} · 最近检查：{checked.get('checked_at') or '尚未检查'}"
        for label, direction, edge in (("上移", "up", 0), ("下移", "down", total - 1)):
            more.append(button(label, "move", params={"pid": pid, "dir": direction}, disabled=index == edge))
        more.append(button("发现此端点模型", "discover"))
        overwrite = _confirm("覆盖配置", f"将用当前系统配置替换「{name}」的内容。",
                             button("确认覆盖", "save_current", params={"name": profile.get("name")}, color="warning",
                                    disabled=not profile.get("name"), title=f"用当前配置覆盖 {name}"))
        blocker = self._deletion_blocker(pid) if modes["available"] else ""
        delete = _confirm("删除配置", blocker or f"将删除「{name}」，历史版本不能恢复已删除的密钥。",
                          button("确认删除", "delete", color="error", disabled=bool(blocker), title=blocker or f"删除配置 {name}"))
        details = group("ms-more", node("summary", "更多操作", **{"aria-label": f"{name} 的更多操作"}),
                        group("ms-more-body", _text(clean(summary)), _text(clean(checked.get("message"))),
                              _actions(*more), overwrite, delete), tag="details", key=pid)
        return group(f"ms-provider ms-mode-{view}" + (" is-active" if active else ""), main, bottom, details, tag="article", key=pid)

    def _queue_panel(self, queue, clean, health):
        items = []
        for index, (position, profile) in enumerate(queue[:8], 1):
            status, tone = health(position)
            name = _text(clean(profile.get("name") or "未命名配置"), "ms-queue-name")
            state = node("span", "首选" if index == 1 else status, classes=f"ms-muted ms-tone-{tone}")
            items.append(group("", node("span", index, classes="ms-queue-index"), _wrap(name, state), tag="li"))
        if len(queue) > 8:
            items.append(node("li", f"另有 {len(queue) - 8} 个配置，顺序见供应商列表", classes="ms-muted"))
        heading = _heading(node("h2", "故障转移"), _tag("已开启" if self._enabled and self._auto_failover else "未开启"))
        listing = group("ms-queue", *items, tag="ol") if items else _text("暂无备选配置，在供应商列表中点击“加入队列”。")
        check = self._button("立即检查", "failover_now", variant="outlined", disabled=not self._enabled,
                             title="检查当前配置，必要时执行故障转移")
        return group("ms-queue-panel", heading, _text(f"分配策略：{self._strategy_label()}。可在自动切换页调整。"), listing, check, tag="section")

    def _strategy_label(self):
        return dict(self._ROUTE_OPTIONS).get(getattr(self, "_route_strategy", ""), "按队列顺序")

    def _benchmark_panel(self, clean):
        report = self._route_overview()
        rows = report["rows"]
        labels = {"open": "熔断冷却", "half_open": "恢复确认"}
        summary = [node("strong", "队列延迟"), _text("最近 30 分钟内的 20 次样本。测速将调用所有可用队列模板，可能产生费用。")]
        if report["message"]:
            summary.append(_text(clean(report["message"])))
        for row in rows[:20]:
            parts = []
            if row["state"] in labels:
                parts.append(labels[row["state"]])
            for field, name in (("first_token_ms", "首段"), ("elapsed_ms", "全程")):
                if row[field] is not None:
                    parts.append(f"{name} {row[field]} ms")
            if not row["samples"]:
                parts.append("暂无样本")
            else:
                parts.append(f"失败 {row['failures']}/{row['samples']}")
            parts.append(f"在途 {row['inflight']}")
            if getattr(self, "_route_strategy", "") == "weighted":
                parts.append(f"权重 {row['weight']}")
            summary.append(group("ms-log", _text(clean(row["name"]), "ms-wrap"), _text(" · ".join(parts))))
        if len(rows) > 20:
            summary.append(_text(f"仅显示前 20 项，测速包含全部 {len(rows)} 项。"))
        summary.append(self._button("测速中" if report["running"] else f"测量队列延迟（{len(rows)}）", "benchmark",
                                    variant="outlined", disabled=report["running"] or not self._enabled or not rows))
        return group("ms-measure", *summary)

    def _policy_panel(self, clean):
        rules = [("失败阈值", f"连续 {self._fail_threshold} 次"), ("探活周期", self._check_cron)]
        rules.append(("路由分配", self._strategy_label()))
        for label, enabled in (("即时接管", self._enabled and self._takeover), ("恢复首选", self._enabled and self._auto_recover),
                               ("全局参数", self._apply_global)):
            rules.append((label, "开启" if enabled else "关闭"))
        rows = [group("ms-rule", node("span", label, classes="ms-muted"), node("span", value, classes="ms-rule-value"))
                for label, value in rules]
        return _tool("policy", "运行策略", f"连续失败 {self._fail_threshold} 次触发切换" if self._enabled and self._auto_failover
                     else "自动切换未开启", *rows, self._benchmark_panel(clean))

    def _discovery_card(self, discovery, clean):
        providers = discovery.get("providers") or {}
        count = sum(len(info.get("models") or []) for info in providers.values())
        running = discovery.get("status") == "running"
        host = self._host_of(discovery.get("base_url") or self._discover_base_url)
        try:
            pattern = self._catalog_filter()
            warning = ""
        except ValueError as error:
            pattern, warning = None, str(error)
        blocked = running or bool(warning)
        buttons = _actions(self._button("发现模型", "discover", color="primary", variant="tonal", disabled=running),
                           self._button("导入全部", "import_discovered", variant="outlined", disabled=blocked or not count),
                           self._button("清除结果", "clear_discovery", disabled=running or not providers))
        body = [_text(clean(host) if host != "-" else "沿用当前端点"), buttons,
                _text("到设置 → 模型发现，搜索完整目录、收藏或批量添加模型。")]
        if warning:
            body.append(_text(warning))
        if not providers:
            body.append(_text("还没有发现模型。先在插件设置的“模型发现”中填写端点，再开始发现。"))
        body.extend(_text(clean(discovery[key])) for key in ("message", "import_message") if discovery.get(key))
        if self._whitelist:
            status = self.whitelist_status(discovery)
            body.append(_text(f"白名单命中 {len(status.get('hit') or [])} 个；尚未发现 {len(status.get('miss') or [])} 个"))
        for provider, label in self._DISCOVER_PROVIDERS.items():
            info = providers.get(provider)
            if not info:
                continue
            models = info.get("models") or []
            add_group = self._button("导入此组", "import_discovered", params={"provider": provider}, disabled=blocked or not models)
            visible = ((str(m["id"]), clean(m["id"])) for m in self._catalog_preview(models, pattern) if m.get("id"))
            buttons = [self._button(name, "add_model", params={"provider": provider, "model": model},
                                    variant="outlined", title=f"添加模型 {name}") for model, name in visible]
            content = [_heading(node("h3", f"{label} · {len(models)} 个模型"), add_group),
                       _text(clean(info.get("message")), "ms-muted mb-3"), _actions(*buttons)]
            if len(models) > 60:
                content.append(_text("显示前 60 个模型，优先展示白名单或正则命中项。“导入此组”按完整目录筛选。", "ms-muted mt-3"))
            body.append(group("ms-model-group", *content))
        return _tool("discover", "模型发现", f"已发现 {count} 个模型" if count else "从端点导入供应商配置", *body)

    def _progress_rows(self, probe, discovery, clean, *, dashboard=False):
        """两个入口共用任务顺序和计数。仅详情页限制进度范围。"""
        rows = []

        def add(label, done, total, color):
            percent = round(done * 100 / total)
            value = percent if dashboard else min(100, max(0, percent))
            rows.append(node("div", label, classes="text-body-2 mb-1") if dashboard else _text(clean(label), "ms-muted mb-2"))
            rows.append(node("VProgressLinear", rounded=True, height=6 if dashboard else 4, **{"model-value": value},
                             color=color if dashboard else "primary", classes="mb-2" if dashboard else "mb-3"))

        if probe.get("status") == "running":
            total = max(1, self._to_int(probe.get("total"), 1))
            done = self._to_int(probe.get("done"), 0)
            label = clean(f"探活中 {done}/{total}：{probe.get('current') or ''}") if dashboard else f"正在检查配置 · {done}/{total}"
            add(label, done, total, "info")
        if discovery.get("status") == "running":
            total, done = max(1, len(self._discover_providers)), len(discovery.get("providers") or {})
            label = f"模型探测中 {done}/{total} 个协议：{self._host_of(discovery.get('base_url') or '')}" if dashboard else "正在发现端点模型"
            add(label, done, total, "success")
        return rows

    def _current_card(self, profiles, current, modes, catalog, clean, provider_label):
        active, selected = modes["active"], modes.get("selected_model")
        pid = modes["direct_id"] if active == "direct" else modes["route_id"]
        if active == "stack":
            entry = self._find_by_id(catalog, selected) or {}
            pid = entry.get("provider_id") or pid
        profile = self._find_by_id(profiles, pid)
        llm = self._effective_llm(self._profile_llm(profile)) if profile else current
        name = clean(profile.get("name")) if profile else "当前系统配置"
        model = clean(llm.get("LLM_MODEL") or "尚未配置模型")
        _, address = self._endpoint(llm, provider_label)
        if profile and profile.get("source") == "discover" and name == f"{model} · {clean(address)}":
            name = "模型发现导入"
        if active == "stack":
            model = clean(entry.get("model") or selected) if selected else f"默认 · {model}"
            members = (set(modes["stack_members"]) | {modes["stack_default_id"]}) - {""}
            name = f"{name} · {len(members)} 家供应商"
        label = group("ms-current-label", group("ms-current-mode", _icon(active), node("span", f"当前生效 · {MODE_NAMES[active]}")),
                      node("span", name, style=WRAP))
        protocol = llm.get("LLM_API_PROTOCOL") or "auto"
        protocol = dict(self._API_PROTOCOL_OPTIONS).get(protocol, protocol)
        info = [label, node("h2", model, style=WRAP), _text(clean(f"{address} · {protocol}"))]
        if active != "direct":
            gateway = (modes.get("gateway") or {}).get("base_url")
            info.append(_text(clean(f"本地网关 · {gateway}") if modes["ready"] and gateway else "本地网关尚未就绪"))
        runtime = self._runtime or {}
        checked = runtime.get("last_check_ok")
        if active != "direct" and not modes["ready"]:
            status, tone = "网关未连接", "warning"
        elif checked or (checked is None and profile and self._health_is_fresh(profile)):
            duration = runtime.get("last_check_duration") or ((profile or {}).get("health") or {}).get("duration_ms") or 0
            status, tone = f"连接正常 · {duration} ms", "success"
        elif checked is False:
            status, tone = "探活失败", "error"
        else:
            status, tone = "尚未检查连接", "muted"
        auto_name = f"{current.get('LLM_PROVIDER') or 'llm'} / {current.get('LLM_MODEL') or 'model'}"
        existing = self._find_by_name(profiles, auto_name)
        save = self._button("确认覆盖" if existing else "保存当前配置", "save_current", variant="flat",
                            icon="mdi-plus" if not existing else "", attrs={"class": "ms-save"})
        if existing:
            save = _confirm("保存当前配置", f"将更新同名配置「{clean(auto_name)}」。", save)
        side = group("ms-current-side", node("span", status, classes=f"ms-status ms-tone-{tone}"),
                     _actions(self._button("检查连接", "probe", variant="outlined"), save))
        return group(f"ms-current ms-mode-{active}", _wrap(*info), side, tag="section", **{"aria-label": "当前生效配置"})

    def _provider_list(self, profiles, current, modes, clean, provider_label):
        # 按本次列表位置复用卡片和队列的健康状态，不跨页缓存，也不依赖配置 ID 唯一。
        @cache
        def health(index):
            return self._health_label(profiles[index])

        queue = [(i, p) for i, p in enumerate(profiles) if self._in_failover_queue(p)]
        queued = {i for i, _profile in queue}
        primary = queue[0][1].get("id") if queue else ""
        total = len(profiles)
        page, pages = self._current_page(total), self._total_pages(total)
        offset = (page - 1) * self._PAGE_SIZE
        cards = [self._provider_card(p, i, total, current, clean, modes, provider_label,
                                     primary=p.get("id") == primary, queued=i in queued, health=health(i))
                 for i, p in enumerate(profiles[offset:offset + self._PAGE_SIZE], offset)]
        if not cards:
            cards.append(group("ms-empty", _icon("manage"), _text("添加第一个供应商配置", "ms-empty-title"),
                               _text("保存当前配置，或从“模型发现”批量导入。")))
        busy = ((self._runtime or {}).get("probe_all") or {}).get("status") == "running"
        check = self._button("检查中" if busy else "检查全部", "probe_all", variant="outlined", disabled=not total or busy)
        content = [_heading(node("h2", f"供应商配置（{total}）"), check), group("ms-provider-list", *cards)]
        if pages > 1:
            buttons = [self._button(title, "set_page", params={"p": target}, disabled=target == page)
                       for title, target in (("上一页", max(1, page - 1)), ("下一页", min(pages, page + 1)))]
            content.append(group("ms-pagination", node("span", f"第 {page} / {pages} 页"), _actions(*buttons),
                                 tag="nav", **{"aria-label": "供应商列表分页"}))
        queue_panel = None
        if modes["view"] == "route" and self._auto_failover:
            queue_panel = self._queue_panel(queue, clean, health)
        return _wrap(*content, tag="section"), queue_panel

    def _management(self):
        return _tool("manage", "配置管理", "备份、命名与清理",
                     _text("在设置 → 基础 → 模板备份与恢复中复制 JSON、预检导入或回滚历史版本。"),
                     self._button("规范配置名称", "normalize_names", params={"scope": "discover"}),
                     _confirm("应用全局参数", "将更新所有配置，同时写入系统设置。",
                              self._button("确认应用", "apply_global", color="warning")),
                     _confirm("清理名单外配置", "将移除白名单外的发现配置。" if self._whitelist else "请先填写模型白名单。",
                              self._button("确认清理", "prune_offlist", color="error", disabled=not self._whitelist)))

    def get_page(self) -> list[dict]:
        profiles, current = self._load_profiles(), self._current_llm_config()
        modes, clean = self._page_modes(profiles, current), self._page_cleaner(profiles)
        discovery = self._load_discovery()
        provider_label = cache(self._provider_label)
        catalog = []
        reader = getattr(self, "_gateway_catalog", None)
        if "stack" in (modes["active"], modes["view"]) and modes["available"] and callable(reader):
            catalog = reader() or []
        content = [{"component": "style", "html": PAGE_STYLE},
                   self._current_card(profiles, current, modes, catalog, clean, provider_label),
                   self._mode_activation(modes, bool(profiles))]
        if not self._enabled:
            content.append(_text("插件已停用，仍可管理配置。启用后可使用网关和定时检查。", "ms-notice"))
        message = (self.get_config() or {}).get("last_action_message")
        if message and not (discovery.get("finished_at") and message.startswith("已开始探测")):
            content.append(_text(f"上次保存 · {clean(message)}", "ms-notice"))
        progress = self._progress_rows((self._runtime or {}).get("probe_all") or {}, discovery, clean)
        if progress:
            refresh = self._button("刷新进度", "noop")
            content.append(group("ms-progress", *progress, refresh, role="status", **{"aria-live": "polite"}))
        providers, queue = self._provider_list(profiles, current, modes, clean, provider_label)
        main = []
        if modes["view"] == "stack":
            default = self._find_by_id(profiles, modes["route_id"])
            modes["default_model"] = self._profile_llm(default).get("LLM_MODEL") or ""
            main.append(self._stack_catalog(modes, clean, catalog))
        main.append(providers)
        logs = (self._runtime or {}).get("log") or []
        rows = [group("ms-log", _text(item.get("time") or "—"), _text(clean(item.get("text")), "ms-wrap")) for item in logs[:20]]
        history = _tool("history", "运行记录", "用量、费用与供应商健康", node("strong", "网关用量"), self._usage_panel(),
                        node("strong", f"最近 {len(rows)} 条记录" if rows else "暂无运行记录"), *rows,
                        _confirm("清空记录", f"将清空全部 {len(logs)} 条记录。",
                                 self._button("确认清空", "clear_log", color="error", disabled=not rows)))
        tools = [queue] if queue else []
        tools.extend([_heading(node("h2", "工具"), self._button("刷新", "noop", icon="mdi-refresh")),
                      self._discovery_card(discovery, clean), self._policy_panel(clean), history, self._management()])
        content.append(group("ms-workspace", group("ms-main", *main), group("ms-tools", *tools, tag="aside")))
        link = node("a", "CC Switch 源码", href=SOURCE_URL, target="_blank", rel="noopener noreferrer")
        content.append(group("ms-footer", node("span", f"{self.plugin_name} {self.plugin_version} · " +
                             ("已启用" if self._enabled else "已停用")), link, tag="footer"))
        return [group("mp-switch", *content, style=WRAP)]

    def get_dashboard_meta(self) -> list[dict]:
        return [{"key": "progress", "name": f"{self.plugin_name} · 任务进度"}] if self.get_state() else []

    def get_dashboard(self, key: str = "", **kwargs) -> tuple[dict, dict, list[dict]]:
        clean = self._page_cleaner(self._load_profiles())
        runtime = self._runtime or {}
        probe = runtime.get("probe_all") or {}
        rows = self._progress_rows(probe, self._load_discovery(), clean, dashboard=True)
        options = {"refresh": 5 if rows else 30, "border": True, "title": self.plugin_name, "subtitle": "探测与探活进度"}
        current = self._current_llm_config()
        mode = MODE_NAMES[read_modes(self)["active"]]
        model = clean(current.get('LLM_MODEL') or '尚未配置模型')
        host = clean(self._host_of(current.get("LLM_BASE_URL") or ""))
        header = group("mb-3", group("d-flex flex-wrap align-center ga-2", node("VChip", f"{mode}模式", size="small",
                       color="primary", variant="tonal"), _text(model, "text-subtitle-1 font-weight-bold")),
                       _text(clean(f"{current.get('LLM_PROVIDER') or '-'} · {host}"), "text-caption text-medium-emphasis"))
        if not rows:
            checked = runtime.get("last_check_ok")
            if checked is None:
                text = "尚未检查连接"
            elif checked:
                text = f"上次检查正常 · {runtime.get('last_check_duration') or 0} ms · {runtime.get('last_check_at') or '-'}"
            else:
                text = f"上次探活失败：{clean(runtime.get('last_check_message'))[:60]}"
            rows.append(_text(clean(text), "text-body-2" + (" text-error" if checked is False else "")))
            if probe.get("finished_at"):
                ok, fail = self._to_int(probe.get("ok"), 0), self._to_int(probe.get("fail"), 0)
                summary = f"上次全量探活 {probe['finished_at']}：正常 {ok} 个，失败 {fail} 个"
                rows.append(node("div", summary, classes="text-caption text-medium-emphasis"))
        return {"cols": 12, "md": 6}, options, [group("pa-3", header, *rows)]
