"""MP Switch 设置页及两种宿主渲染器共用的节点与只读模式状态。"""

from .modes import MODE_NAMES
from .presets import get_user_agent_presets

WRAP = "min-width: 0; overflow-wrap: anywhere;"
_CAPTION = "text-caption text-medium-emphasis"
_FORM_STYLE = """
.mp-switch-form { --line: rgba(var(--v-theme-on-surface),.13); --muted: rgba(var(--v-theme-on-surface),.68);
  min-width: 0; container: ms-settings / inline-size; }
.mp-switch-form .ms-context { display: flex; align-items: center; flex-wrap: wrap; gap: 4px 16px;
  padding: 12px 16px; background: rgba(var(--v-theme-primary),.07); border-radius: 12px; margin-bottom: 16px; }
.mp-switch-form .ms-context strong { font-weight: 600; font-size: 14px; color: rgb(var(--v-theme-primary)); }
.mp-switch-form .ms-tabs { border: 1px solid var(--line); border-radius: 12px; padding: 4px;
  background-color: rgba(var(--v-theme-on-surface),.035); height: auto; }
.mp-switch-form .ms-tabs .v-tab.v-btn { min-width: 0; flex: 1 1 0; padding-inline: 2px; letter-spacing: 0;
  height: 38px; border-radius: 8px; color: var(--muted); font-weight: 550; }
.mp-switch-form .ms-tabs .v-tab[aria-selected=true] { background-color: rgb(var(--v-theme-surface));
  color: rgb(var(--v-theme-primary)); box-shadow: 0 1px 5px #19193426; }
.mp-switch-form .ms-section { padding-block: 20px 10px; }
.mp-switch-form .ms-section + .ms-section { border-top: 1px solid var(--line); }
.mp-switch-form .ms-caption { color: var(--muted); font-size: 13px; line-height: 1.55; }
.mp-switch-form .ms-section-head { display: flex; align-items: baseline; flex-wrap: wrap; gap: 4px 14px; margin: 0 0 16px; }
.mp-switch-form .ms-section-head h3 { color: rgb(var(--v-theme-on-surface)); font-size: 16px; font-weight: 650; margin: 0; }
.mp-switch-form .ms-section > .v-row { margin-inline: -7px; }
.mp-switch-form .ms-section .ms-field { padding: 5px 7px 12px; }
.mp-switch-form .ms-section .v-switch { background: rgba(var(--v-theme-on-surface),.035); border-radius: 12px;
  padding: 10px 14px; min-height: 100%; }
.mp-switch-form .ms-section .v-switch .v-label { opacity: 1; font-size: 14px; font-weight: 550; }
.mp-switch-form .v-field { border-radius: 10px; }
.mp-switch-form .v-autocomplete .v-chip { max-width: 100%; }
.mp-switch-form .v-autocomplete .v-chip__content { overflow: hidden; display: block; text-overflow: ellipsis; }
.mp-switch-form .ms-export { font: 12px/1.6 monospace; white-space: pre-wrap; word-break: break-all;
  max-height: 210px; overflow-y: auto; user-select: all; border: 1px solid var(--line); padding: 12px; border-radius: 10px; }
.mp-switch-form .v-input__details { opacity: 1; color: var(--muted); padding-inline: 1px; }
.mp-switch-form .v-messages { line-height: 1.5; font-size: 12px; opacity: 1; }
.mp-switch-form .ms-credits { margin-top: 12px; font-size: 11px; color: var(--muted); }
.mp-switch-form .ms-credits summary { cursor: pointer; width: fit-content; }
@container ms-settings (max-width: 600px) {
  .mp-switch-form .ms-context { margin-bottom: 12px; padding: 10px 12px; }
  .mp-switch-form .ms-context strong { font-size: 13px; }
  .mp-switch-form .ms-section { padding-block: 15px 8px; }
  .mp-switch-form .ms-section-head { margin-bottom: 10px; display: grid; }
  .mp-switch-form .ms-tabs .v-tab.v-btn { font-size: clamp(11px,3.65cqi,14px); }
  .mp-switch-form .ms-section .ms-field { padding-bottom: 6px; }
  .mp-switch-form .ms-section .v-switch { padding: 8px 12px; }
}
"""


def node(component: str, text="", *, classes="", children=None, **props) -> dict:
    """动态文字只放进文本插槽，避免被宿主当作 HTML。"""
    if classes:
        props["class"] = classes
    result = {"component": component, "props": props}
    if text != "":
        result["text"] = str(text)
    if children is not None:
        result["content"] = children
    return result


def group(classes, *children, tag="div", **props):
    return node(tag, classes=classes, children=list(children), **props)


def read_modes(plugin) -> dict:
    """兼容尚未初始化的实例，未知页签回退到生效模式。"""
    reader = getattr(plugin, "_mode_status", None)
    available = getattr(plugin, "_lock", None) is not None and callable(reader)
    status = (reader() or {}) if available else {}
    active = status.get("active") if status.get("active") in MODE_NAMES else "direct"
    view = status.get("view") if status.get("view") in MODE_NAMES else active
    return {**status, "active": active, "view": view, "available": available}


def _text(text, classes=_CAPTION):
    return node("div", text, classes=classes, style=WRAP)


def _row(*fields, widths=None):
    widths = widths or [12 // len(fields)] * len(fields)
    columns = [group("ms-field", field, tag="VCol", cols=12, md=md, style=WRAP)
               for md, field in zip(widths, fields, strict=True)]
    return node("VRow", children=columns, dense=True)


def _section(title, description, *rows):
    heading = group("ms-section-head", node("h3", title), _text(description, "ms-caption"))
    return group("ms-section", heading, *rows, tag="section")


def _panel(*sections):
    return group("ms-panel", *sections, style=WRAP)


def _when(name, value, *children):
    return group("ms-conditional", *children, **{"v-show": f"{name} === '{value}'"})


def _transfer_section(plugin, field, ready):
    versions, document = [], "暂无模板"
    if ready:
        for position, version in enumerate(plugin._backup_versions(), 1):
            label = f"{position}. {version['created_at']} · {version['count']} 个模板"
            versions.append((version["id"], label))
        try:
            document = plugin._export_profiles()
        except ValueError as err:
            document = plugin._sanitize(err)
    choices = [("none", "不操作"), ("export", "复制脱敏 JSON"), ("import", "合并导入"), ("restore", "历史版本回滚")]
    return _section("模板备份与恢复", "保留最近 20 个版本，不备份密钥。不会覆盖当前正在使用的模板。",
                    _row(field("backup_action", "备份操作", options=choices)),
                    _when("backup_action", "export", _text("点选下方内容，复制并保存为 JSON 文件。无需保存设置。"),
                          node("pre", document, classes="ms-export", tabindex=0)),
                    _when("backup_action", "import", _row(field("backup_input", "粘贴脱敏 JSON", "跳过重复或同名模板。请勿粘贴密钥。",
                                                               component="VTextarea", rows=4, spellcheck=False))),
                    _when("backup_action", "restore", _row(field("backup_version", "选择要恢复的版本", "已删除的密钥不能恢复。",
                                                                  options=versions, **{"no-data-text": "暂无历史版本"}))),
                    group("ms-conditional", _row(field("backup_confirm", "确认修改模板", "关闭时保存只作预检，结果见数据详情页。")),
                          **{"v-show": "backup_action === 'import' || backup_action === 'restore'"}))


def build_form(plugin) -> tuple[list[dict], dict]:
    """临时输入只在表单中存在。搜索项和备份只读，不在表单模型里复制模板。"""
    defaults = dict(plugin._DEFAULTS, _active_tab="basic", action="none", new_profile_name="", whitelist="",
                    onboard_preset="openai", onboard_key="", onboard_model="", batch_selection=[], batch_action="none",
                    batch_confirm=False, backup_input="", backup_version="", backup_confirm=False, backup_action="none",
                    check_cron=plugin._DEFAULT_CRON, discover_providers=list(plugin._DISCOVER_PROVIDERS))
    ready = getattr(plugin, "_lock", None) is not None
    models = plugin._catalog_items() if ready else []

    def field(model, label, hint="", *, options=None, component="VTextField", **props):
        if isinstance(defaults[model], bool):
            component = "VSwitch"
            props.update(density="compact", inset=True)
        else:
            props.update(variant="outlined", density="comfortable")
        if options is not None:
            component = "VSelect"
            props["items"] = [{"title": title, "value": value} for value, title in options]
        elif model in plugin._MINIMUM:
            props.update(type="number", min=plugin._MINIMUM[model])
        if hint:
            props.update({"hint": hint, "persistent-hint": True})
        return node(component, model=model, label=label, color="primary", style=WRAP, **props)

    actions = [("none", "不执行"), ("save", "保存当前配置"), ("discover", "发现模型并导入"), ("onboard", "从供应商预设接入")]
    intervals = [(0, "不启用"), *((h, f"{h} 小时") for h in plugin._JOB_INTERVAL_OPTIONS)]
    basic = _panel(
        _section("运行与凭据", "管理智能助手的连接、密钥与通知。",
                 _row(field("enabled", "启用 MP Switch", "运行定时检查与配置接管。"),
                      field("include_credentials", "保存 API Key", "API Key 随配置以明文保存。"),
                      field("notify", "切换通知", "切换完成后发送插件通知。")),
                 _text("不保存 API Key 时，仅相同供应商与端点可复用当前密钥。跨端点配置需提供独立密钥。")),
        _section("保存时的动作", "日常切换、排序与探活在数据详情页操作。",
                 _row(field("action", "执行动作", "仅在本次保存插件时执行一次。", options=actions),
                      group("ms-profile-name", field("new_profile_name", "配置名称", "留空自动命名，同名会更新原配置。"),
                            **{"v-show": "action === 'save'"})),
                 node("div", "请先在“模型发现”设置端点和导入范围。", classes="ms-caption",
                      **{"v-show": "action === 'discover'"}),
                 _when("action", "onboard",
                       _row(field("onboard_preset", "供应商预设", options=plugin._PRESET_OPTIONS),
                            field("onboard_key", "该供应商的 API Key", "请填写新密钥，固定本机预设可留空。", type="password", autocomplete="new-password")),
                       _row(field("onboard_model", "指定模型 ID（选填）", "指定后直接保存并在直连模式应用。留空则发现模型，按模型发现设置导入。")),
                       _text("接入会更换模型发现端点。启用保存 API Key 时，该端点和模板会保存新密钥。"))),
        _transfer_section(plugin, field, ready))
    failover = _panel(
        _section("切换策略", "仅尝试自动切换队列中的配置，按列表顺序选择。",
                 _row(field("auto_failover", "自动切换", "当前配置连续失败后切换。"),
                      field("takeover", "即时接管", "失效期间用健康备选接管调用。"),
                      field("auto_recover", "恢复首选", "首选配置恢复后自动切回。"))),
        _section("探活计划", "检查以最小模型请求确认配置可用。",
                 _row(field("check_cron", "检查周期", "五段 cron 表达式。", placeholder=defaults["check_cron"]),
                      field("fail_threshold", "连续失败阈值", "达到此次数后触发切换，至少 1 次。")),
                 _row(field("test_timeout", "请求超时", "单位为秒，至少 5 秒。"),
                      field("probe_prompt", "探活提示词", "尽量使用简短文本，减少请求消耗。", placeholder=defaults["probe_prompt"])),
                 _text("熔断后冷却 60 秒，再通过两次成功探测确认恢复。探活可能产生模型调用费用。")),
        _section("路由负载均衡", "仅在路由模式开启故障转移后生效。直连、聚合及未入队的模板不参与分配。",
                 _row(field("route_strategy", "分配策略", "低延迟和智能模式使用近期实测数据。可在数据详情的运行策略中主动测速。",
                            options=plugin._ROUTE_OPTIONS),
                      field("route_benchmark", "定时测量队列", "每次定时检查额外调用队列内其他端点，可能产生费用。")),
                 _when("route_strategy", "weighted", _row(field("route_weights", "轮询权重", "每行填写 模板名=权重，取值 1 到 100，默认 1。",
                                                                  component="VTextarea", rows=3, placeholder="日常对话=3\n长文处理=1")))))
    discover = _panel(
        _section("连接端点", "留空时沿用当前生效配置的地址与密钥。",
                 _row(field("discover_base_url", "基础 URL", "可粘贴带版本号的完整地址，如 /v1/chat/completions 或 /v4/models。", placeholder="https://api.example.com/v1"),
                      field("discover_api_key", "API Key", "更换端点时需填写该端点的密钥。", type="password", autocomplete="new-password")),
                 _row(field("discover_protocol", "接入协议", "自动按地址识别，手动探测可使用下方多选协议。", options=plugin._PROTOCOL_OPTIONS))),
        _section("搜索与批量管理", "搜索完整发现目录和已存模板。收藏排在最前，保存后执行所选操作。",
                 _row(field("batch_selection", "搜索模型或供应商", f"共 {len(models)} 项，可输入关键词筛选并多选。",
                            component="VAutocomplete", items=models, multiple=True, chips=True, clearable=True,
                            **{"closable-chips": True, "no-data-text": "没有匹配项，请先发现模型或保存模板"})),
                 _row(field("batch_action", "批量操作", "探活可能产生调用费用。一次保存只执行一个动作。", options=plugin._BATCH_OPTIONS),
                      _when("batch_action", "delete", field("batch_confirm", "确认删除所选模板", "包含正在使用的模板时整批取消。")))),
        _section("模型范围", "白名单优先；填写后仅导入名单内的模型。",
                 _row(field("whitelist", "模型白名单", "用逗号或换行分隔；白名单不受导入上限限制。",
                            component="VTextarea", rows=3, placeholder="claude-sonnet, gpt-model, deepseek-model", **{"auto-grow": True}),
                      field("discover_providers", "探测协议", "选择端点支持的协议。",
                            options=plugin._DISCOVER_PROVIDERS.items(), multiple=True, chips=True), widths=(7, 5))),
        _section("发现与导入", "白名单为空时，按过滤条件和协议上限挑选模型。",
                  _row(field("discover_filter", "模型名过滤", "白名单为空时生效。正则无效会暂停批量导入。", placeholder="claude|gpt|deepseek"),
                      field("discover_limit", "每协议上限", "0 表示不限；白名单不受此项限制。")),
                 _row(field("discover_auto_import", "自动导入", "发现完成后生成供应商配置。"),
                      field("discover_smart_match", "智能匹配协议", "白名单为空时按模型名选择协议。"))))
    global_options = _panel(
        _section("统一配置", "开启并保存后，覆盖已有及后续新建配置，同时写入系统设置。",
                 _row(field("apply_global", "启用全局参数", "也可在数据详情页手动应用一次。"))),
        _section("模型能力", "这些开关需与所选模型实际支持的能力一致。",
                 _row(field("g_thinking_level", "思考模式", options=plugin._THINKING_LEVEL_OPTIONS),
                      field("g_use_proxy", "系统代理", "模型请求使用系统代理设置。")),
                 _row(field("g_image_input", "图片输入", "允许提交图片。"),
                      field("g_audio_input", "音频输入", "允许提交音频。"),
                      field("g_audio_output", "音频输出", "允许模型返回音频。"))),
        _section("请求参数", "统一请求协议、联网方式与 User-Agent。",
                 _row(field("g_api_protocol", "API 协议", options=plugin._API_PROTOCOL_OPTIONS),
                      field("g_web_search_mode", "联网搜索", options=plugin._WEB_SEARCH_MODE_OPTIONS)),
                 _row(field("g_user_agent", "User-Agent（预设或自定义）", "可选 CC Switch 预设或输入自定义值；留空使用 SDK 默认。",
                            component="VCombobox", items=list(get_user_agent_presets()), clearable=True))),
        _section("智能助手", "这些参数只写入系统设置，不属于供应商配置。",
                 _row(field("g_job_interval", "定时唤醒", "按选定间隔唤醒智能助手。", options=intervals)),
                 _row(field("g_retry_transfer", "整理失败接管", "整理失败时交给智能助手。"),
                      field("g_ai_recommend", "搜索智能推荐", "让智能助手推荐搜索结果。"))),
        _section("网关用量与费用", "独立于全局参数开关，按每百万 Token 的人民币单价估算。",
                 _row(field("usage_prices", "输入与输出单价", "每行填写 模型=输入价,输出价，可加协议前缀。* 为默认价，budget 为每日提醒金额。",
                            component="VTextarea", rows=4, placeholder="openai:my-model=2,8\n*=1,4\nbudget=10")),
                 _text("不填单价只统计用量。数据详情 → 运行记录中可查看近 30 天的用量与健康情况。")))
    tabs = [("basic", "基础", basic), ("failover", "自动切换", failover),
            ("discover", "模型发现", discover), ("global", "全局参数", global_options)]
    modes = read_modes(plugin)
    summary = f"当前生效：{MODE_NAMES[modes['active']]} · 正在查看：{MODE_NAMES[modes['view']]}"
    return [group("mp-switch-form",
        node("style", _FORM_STYLE),
        group("ms-context", node("strong", summary),
              _text("在数据详情页查看和启用模式。保存设置不会切换模式。")),
        node("VTabs", classes="ms-tabs", model="_active_tab", color="primary", grow=True,
             children=[node("VTab", title, value=value, **{"hide-slider": True}) for value, title, _ in tabs]),
        node("VWindow", model="_active_tab", children=[node("VWindowItem", value=v, children=[panel]) for v, _, panel in tabs]),
        group("ms-credits", node("summary", f"关于 {plugin.plugin_name}"), _text(plugin.plugin_desc), tag="details"),
    )], defaults
