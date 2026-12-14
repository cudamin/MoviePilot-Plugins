"""MP Switch 界面中可操作项、确认步骤与可见状态。"""

from copy import deepcopy

import pytest

from .test_mode_views import set_modes
from .test_plugin import PLUGIN_ID, profile
from .test_plugin import plugin as plugin
from .test_views import actions, nodes, visible_text


def by_class(tree, name):
    return [n for n in nodes(tree) if name in n.get('props', {}).get('class', '').split()]


def test_summary_is_first_and_contains_current_actions(plugin):
    p, _, _ = plugin
    page = p.get_page()
    current, modes = page[0]['content'][1:3]
    assert current['props']['aria-label'] == '当前生效配置'
    assert len(actions(current, 'save_current')) == len(actions(current, 'probe')) == 1
    assert len(actions(modes, 'mode_view')) == 3
    assert actions(modes, 'mode_activate')[0][0]['props']['disabled']
    assert actions(page, 'probe_all')[0][0]['props']['disabled']
    assert '保存当前配置' in visible_text(by_class(page, 'ms-empty'))
    assert len(by_class(page, 'ms-tool')) == 4


@pytest.mark.parametrize('active', ['direct', 'stack'])
def test_route_preview_does_not_offer_to_change_other_modes(plugin, monkeypatch, active):
    p, store, settings = plugin
    set_modes(plugin, monkeypatch, active=active, view='route')
    before = deepcopy(store.data)
    page = p.get_page()
    assert '预览路由' in visible_text(page)
    assert all(node['props']['disabled'] for node, _ in actions(page, 'route_select'))
    assert not actions(page, 'mode_activate')[0][0]['props']['disabled']
    assert before == store.data and not settings.writes


def test_activation_requires_enabled_plugin_and_profiles(plugin, monkeypatch):
    p, store, _ = plugin
    set_modes(plugin, monkeypatch, view='stack')
    p._enabled = False
    page = p.get_page()
    assert actions(page, 'mode_activate')[0][0]['props']['disabled']
    assert '请先在设置中启用' in visible_text(page)
    p._enabled = True
    store.data[PLUGIN_ID, 'profiles'] = []
    page = p.get_page()
    assert actions(page, 'mode_activate')[0][0]['props']['disabled']
    assert '请先保存或导入' in visible_text(page)


def test_catalog_precedes_profiles_and_highlights_actual_model(plugin, monkeypatch):
    p, _, _ = plugin
    alias = 'ccs-stable-other/other-model'
    set_modes(plugin, monkeypatch, active='stack', view='stack', members=['route', 'other'],
              selected_model=alias, catalog=[{'id': alias, 'model': 'other-model', 'provider_id': 'other',
                                             'provider_name': '其他供应商', 'name': '其他供应商 / other-model'}])
    p._mode_state()['attached'] = True
    page = p.get_page()
    assert visible_text(page).index('聚合模型目录') < visible_text(page).index('供应商配置（3）')
    assert 'other-model' in visible_text(by_class(page, 'ms-current'))
    active, = by_class(page, 'is-active')
    assert '其他供应商' in visible_text(active)
    assert actions(active, 'delete')[0][0]['props']['disabled']
    assert actions(page, 'stack_model')[0][1]['params']['model'] == alias
    monkeypatch.setattr(p, '_mode_ready', lambda: False)
    p._runtime['last_check_ok'] = True
    page = p.get_page()
    assert '网关未连接' in visible_text(by_class(page, 'ms-current'))
    assert actions(page, 'stack_model')[0][0]['props']['disabled']


def test_risky_actions_require_individual_disclosures(plugin):
    p, store, settings = plugin
    store.data[PLUGIN_ID, 'profiles'] = [profile(name='测试模板')]
    page = p.get_page()
    confirmations = by_class(page, 'ms-confirm')
    assert len(confirmations) == 5
    for area in confirmations:
        assert area['component'] == 'details' and not area['props'].get('open')
        assert not actions(area['content'][0])
        (button, _), = actions(area)
        assert button['text'].startswith('确认')
    assert actions(confirmations, 'delete')[0][1]['params']['pid'] == 'p1'
    assert actions(confirmations, 'save_current')[0][1]['params']['name'] == '测试模板'
    assert actions(confirmations, 'prune_offlist')[0][0]['props']['disabled']
    assert actions(confirmations, 'clear_log')[0][0]['props']['disabled']
    assert not settings.writes


def test_form_action_visibility_keeps_saved_fields(plugin):
    p, _, _ = plugin
    form, defaults = p.get_form()
    name, = by_class(form, 'ms-profile-name')
    assert name['props']['v-show'] == "action === 'save'"
    assert name['content'][0]['props']['model'] == 'new_profile_name'
    assert defaults['action'] == 'none'
    assert any(n.get('props', {}).get('v-show') == "action === 'discover'" for n in nodes(form))
    assert not actions(form)


def test_discovered_name_is_split_without_changing_the_overwrite_target(plugin):
    p, store, _ = plugin
    name = f"atlas-chat · {p._provider_label('openai')} · a.example"
    store.data[PLUGIN_ID, 'profiles'] = [dict(profile(name=name, model='atlas-chat'), source='discover')]
    page = p.get_page()
    title, = [n for n in nodes(page) if n['component'] == 'h3']
    assert title['text'] == 'atlas-chat'
    assert visible_text(by_class(page, 'ms-provider-head')).count('atlas-chat') == 1
    assert actions(by_class(page, 'ms-more'), 'save_current')[0][1]['params']['name'] == name


def test_saving_current_with_an_existing_default_name_requires_confirmation(plugin):
    p, store, settings = plugin
    name = f'{settings.LLM_PROVIDER} / {settings.LLM_MODEL}'
    store.data[PLUGIN_ID, 'profiles'] = [profile(name=name)]
    current, = by_class(p.get_page(), 'ms-current')
    confirmation, = by_class(current, 'ms-confirm')
    assert name in visible_text(confirmation) and not actions(confirmation['content'][0])
    (button, action), = actions(current, 'save_current')
    assert button['text'] == '确认覆盖' and 'name' not in action['params']
    assert not settings.writes


def test_dashboard_reports_mode_and_failure_without_disclosing_secrets(plugin, monkeypatch):
    p, _, settings = plugin
    set_modes(plugin, monkeypatch, active='route', view='direct')
    p._runtime.update(last_check_ok=False, last_check_message=settings.LLM_API_KEY)
    _, options, panel = p.get_dashboard()
    assert '路由模式' in visible_text(panel) and '上次探活失败' in visible_text(panel)
    assert settings.LLM_API_KEY not in visible_text(panel)
    assert options['refresh'] == 30
