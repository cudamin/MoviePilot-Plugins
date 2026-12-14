"""使用宿主过滤器和标题解析器，验证规则组失配与助手最终身份核验。"""
from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.modules.filter import FilterModule
from app.schemas.rule import FilterRuleGroup
from app.schemas.types import MediaType
from app.sdk.media import MediaInfo, MetaInfo
from app.sdk.services import RuleHelper

from .test_rss_safety import rss_plugin  # noqa: F401


@pytest.fixture
def host_rules(rss_plugin, monkeypatch):
    """只替换配置存储、报文来源和下载器，实际执行 MP 的选组、筛选和插件去重。"""
    plugin, data, _ = rss_plugin
    groups = []
    monkeypatch.setattr(RuleHelper, 'get_rule_groups', staticmethod(lambda: groups))
    module = object.__new__(FilterModule)
    module.rulehelper = RuleHelper()
    module.rule_set = module.builtin_rule_set
    plugin._get_chain = lambda: module
    plugin._rss_sources = lambda: [('mock://feed', False)]
    plugin._rss_parse = lambda url: [
        {'title': 'Show.S01E01.720p', 'enclosure': 'magnet:low', 'pubdate': 1},
        {'title': 'Show.S01E01.1080p', 'enclosure': 'magnet:high', 'pubdate': 2},
    ]
    submit = plugin._rss_add_direct = plugin._rss_dl_add = Mock(return_value=True)
    return plugin, data, groups, submit


@pytest.mark.parametrize('wash,scope', [
    (False, 'missing'), (True, 'missing'), (False, 'renamed'), (True, 'renamed'),
    (False, 'tv'), (True, 'movie'),
])
def test_inapplicable_rule_group_defers_until_restored(host_rules, wash, scope):
    """禁用原样返回的未筛选结果。恢复适用规则后再拒绝 720p、仅提交 1080p。"""
    plugin, data, groups, submit = host_rules
    plugin._rss_wash_mode = wash
    if scope != 'missing':
        groups.append(FilterRuleGroup(
            name='new-name' if scope == 'renamed' else plugin._rss_rule_group,
            rule_string='1080P', media_type={'tv': '电视剧', 'movie': '电影'}.get(scope)))
    plugin._rss_run()
    submit.assert_not_called()
    assert not data['rss_seen'] and not data['rss_washed'] and not data['rss_fail_count']

    groups[:] = [FilterRuleGroup(name=plugin._rss_rule_group, rule_string='1080P',
                                media_type='电视剧' if wash else None)]
    plugin._rss_run()
    plugin._rss_run()
    submit.assert_called_once()
    assert submit.call_args.args[0]['enclosure'] == 'magnet:high'
    assert set(data['rss_seen']) == {'magnet:high', 'magnet:low'}
    assert not data['rss_fail_count']


@pytest.mark.parametrize('case', ['gap', 'different_season', 'changed_episode', 'changed_id',
                                  'unconfirmed_new_season', 'confirmed_new_season', 'within_gap'])
def test_ai_validates_resolved_media_before_saving(rss_plugin, case):
    """按名查回 ID、查回不同季或重写集号时，用最终结果决定是否可以持久化。"""
    plugin, data, _ = rss_plugin
    plugin._rss_ai_identify = True
    plugin._rss_ai_failed = {}
    plugin._rss_ai_calls = 0
    plugin._rss_ep_gap = 12
    plugin._current_custom_words = list
    plugin._api_recognize_cache = [{'key': 'show', 'name': 'Show', 'negative': True}]
    plugin._api_recognize_success_cache = []
    plugin._rss_ai_save_word = Mock(return_value=True)
    plugin._pb = [{'k': '123:S02E02' if case == 'different_season' else '123:S01E02', 'p': 100}]
    episode = 14 if case == 'gap' else 13
    season = 2 if case.endswith('new_season') else 1
    title = f'Show S{season:02d}E{episode}'
    guess = dict(title='Show', media_type='tv', tmdb_id={'changed_episode': 123, 'changed_id': 456}.get(case),
                 season=season, episode=episode)
    plugin._rss_ai_ask = Mock(return_value=json.dumps(guess))
    media = MediaInfo(type=MediaType.TV, title='Show', tmdb_id=123)

    def resolve(meta, **kwargs):
        if case == 'changed_episode':
            meta.begin_episode = 14
        return media

    api = SimpleNamespace(get_info=Mock(return_value={'seasons': [{'season_number': 2}]
                                      if case == 'confirmed_new_season' else []}))
    tmdb = SimpleNamespace(recognize_media=Mock(side_effect=resolve), tmdb=api)
    plugin.chain = SimpleNamespace(modulemanager=SimpleNamespace(get_running_module=lambda name: tmdb))
    result, _, _ = plugin._rss_ai_fallback({'title': title}, title, '复核', cached_seasons=[1] if season == 1 else None)
    tmdb.recognize_media.assert_called_once()
    if case in ('within_gap', 'confirmed_new_season'):
        assert result is media
        plugin._rss_ai_save_word.assert_called_once()
        assert data['api_recognize_success_cache'][0]['tmdb_id'] == 123
        assert data['api_recognize_cache'] == []
    else:
        plugin._rss_ai_save_word.assert_not_called()
        assert result is None and not {'api_recognize_cache', 'api_recognize_success_cache'}.intersection(data)
        assert plugin._api_recognize_cache[0]['key'] == 'show'
        assert not plugin._api_recognize_success_cache


def test_ai_gap_review_skips_without_persisting_words(rss_plugin):
    """从跨度复核入口确认按名识别仍超限时，拒绝结果且无缓存副作用。"""
    plugin, data, _ = rss_plugin
    plugin._pb = [{'k': '123:S01E02', 'p': 100}]
    plugin._rss_ai_identify = True
    plugin._rss_ai_failed = {}
    plugin._rss_ai_calls = 0
    plugin._current_custom_words = list
    plugin._api_recognize_cache = []
    plugin._api_recognize_success_cache = []
    plugin._rss_ai_save_word = Mock(return_value=True)
    plugin._rss_ai_ask = Mock(return_value=json.dumps(dict(title='Show', media_type='tv', season=1, episode=14)))
    media = MediaInfo(type=MediaType.TV, title='Show', tmdb_id=123)
    tmdb = SimpleNamespace(recognize_media=Mock(return_value=media))
    plugin.chain = SimpleNamespace(modulemanager=SimpleNamespace(get_running_module=lambda name: tmdb))
    title = 'Show S01E14'
    item = {'title': title, 'link': 'overshoot'}
    assert plugin._rss_review_episode(item, title, 'overshoot', set(), media, MetaInfo(title), 1, 14) is None
    tmdb.recognize_media.assert_called_once()
    assert not data
    plugin._rss_ai_save_word.assert_not_called()
