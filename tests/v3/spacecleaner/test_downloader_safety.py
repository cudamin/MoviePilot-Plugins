"""原生下载器快照、关联路径、哈希身份与中断恢复。"""

from collections import UserList
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.db import ScopedSession
from app.db.models.transferhistory import TransferHistory
from app.plugins import spacecleaner as sc

from .test_delete_results import deletion  # noqa: F401


def _service(kind, torrents, map_path=str, *, failed=False):
    instance = SimpleNamespace(is_inactive=lambda: False, get_torrents=lambda: (torrents, failed))
    module = SimpleNamespace(normalize_return_path=lambda path, name: map_path(path))
    return SimpleNamespace(instance=instance, type=kind, module=module)


def _services(monkeypatch, services):
    def get_services(name_filters=None):
        return {name: svc for name, svc in services.items() if not name_filters or name in name_filters}

    monkeypatch.setattr(sc, 'DownloaderHelper', lambda: SimpleNamespace(
        get_services=get_services, get_configs=lambda: dict(services)))


@pytest.mark.parametrize('kind', ['qbittorrent', 'transmission', 'rtorrent'])
def test_native_paths_are_mapped_before_matching(deletion, monkeypatch, kind):
    plugin, _, _, source, _, _, _ = deletion
    qb = dict(hash='AbC', name=source.name, save_path='/box', content_path='/box/Movie.mkv', size=6)
    tr = SimpleNamespace(hashString='AbC', name=source.name, download_dir='/box', total_size=6)
    # qbittorrentapi.TorrentInfoList 是 UserList，普通 list 无法覆盖实际协议。
    rows = UserList([qb]) if kind == 'qbittorrent' else [tr if kind == 'transmission' else qb]
    service = _service(kind, rows,
                       lambda path: str(source.parent / path.relative_to(Path('/box'))))
    _services(monkeypatch, {'selected': service})
    chain = Mock()
    index = plugin._fresh_torrent_index(chain, ['selected'])
    hashes = plugin._collect_record_torrent_hashes([{'src': str(source), 'downloader': 'selected'}], index)
    assert [(h.casefold(), flag) for h, flag in hashes] == [('abc', True)]
    assert plugin._collect_record_torrent_hashes([{'src': '/box/Movie.mkv'}], index) == []
    chain.list_torrents.assert_not_called()


@pytest.mark.parametrize('case', ['empty', 'failed', 'missing_service', 'other_owner', 'invalid'])
def test_selected_service_cannot_hide_incomplete_or_conflicting_snapshot(deletion, monkeypatch, case):
    plugin, _, index, source, target, storage, remaining = deletion
    plugin._clean_downloader = ['selected']
    item = dict(hash='main', name='Movie.mkv', size=6, content_path=str(source))
    main = _service('qbittorrent', [] if case == 'empty' else [item], failed=case == 'failed')
    services = {'selected': main, 'other': _service('qbittorrent', [])}
    if case == 'other_owner':
        services['other'] = _service('qbittorrent', [dict(item, hash=' MaIN ', name='different', size=7)])
    elif case == 'missing_service':
        del services['selected']
    elif case == 'invalid':
        services['other'] = _service('qbittorrent', None)
    _services(monkeypatch, services)
    chain = Mock()
    chain.list_torrents.return_value = [index['by_hash']['main']]
    plugin._get_chain = lambda: chain
    plugin._get_space_info = lambda: {'free_percent': 2, 'free_gb': 1}
    plugin.get_data = lambda key: deepcopy(plugin._pb) if key == 'pb' else None
    plugin._check_and_clean()
    chain.remove_torrents.assert_not_called()
    chain.list_torrents.assert_not_called()
    storage.delete_file.assert_not_called()
    assert remaining() == 1 and source.exists() and target.exists() and plugin._pb


def test_service_spelling_and_whitespace_are_consistent_in_plan_and_eviction(deletion):
    plugin, unit, _, _, _, _, _ = deletion
    first = sc.RawTorrent('MaIN', 'Movie', 6, downloader='selected')
    cross = sc.RawTorrent('CrOSS', 'Movie', 6, downloader='selected')
    plugin._all_torrents_cache = [first, cross, sc.RawTorrent(' main ', 'Movie', 6, downloader='selected')]
    index = plugin._build_torrent_index(plugin._all_torrents_cache)
    record = dict(unit['records'][0], download_hash=' MAIN ')
    plan = sc.CleaningPlanner.plan_torrents([record], index, ['selected'], '')
    assert {(h, auxiliary) for h, _, auxiliary, _ in plan} == {('MaIN', False), ('CrOSS', True)}
    plugin._drop_torrents_from_index(index, {' MAIN ', 'cross'})
    assert not plugin._all_torrents_cache and not any(index[b] for b in ('by_hash', 'by_owner', 'by_content'))


def test_different_record_owners_cannot_share_a_normalized_hash(deletion):
    plugin, unit, index, *_ = deletion
    row = unit['records'][0]
    with pytest.raises(sc.DeletionPlanError):
        sc.CleaningPlanner.plan_torrents([row, dict(row, downloader='other', download_hash=' MAIN ')], index, [], '')


def test_successful_removal_receipt_survives_case_and_order_changes(deletion):
    plugin, unit, _, source, target, _, remaining = deletion
    row_id = unit['records'][0]['id']
    with ScopedSession() as db:
        db.get(TransferHistory, row_id).download_hash = ' MAIN '
        db.commit()
    live = [sc.RawTorrent('MaIN', source.name, 6, content_path=str(source), downloader='selected')]
    store = {'pb': plugin._pb}
    chain = Mock()
    plugin._get_chain = lambda: chain
    plugin._get_space_info = lambda: {'free_percent': 2, 'free_gb': 1}
    plugin._list_raw_torrents = lambda *_: list(live)
    plugin.get_data = lambda key: deepcopy(store.get(key))
    plugin.save_data = lambda key, value: store.__setitem__(key, deepcopy(value))

    def removed(**kwargs):
        live.clear()
        plugin._stop_event.set()
        return True

    chain.remove_torrents.side_effect = removed
    plugin._check_and_clean()
    chain.remove_torrents.assert_called_once_with(hashs='MaIN', delete_file=False, downloader='selected')
    assert remaining() and source.exists() and target.exists() and store['cleanup_receipts'][str(row_id)]
    plugin._stop_event.clear()
    plugin._check_and_clean()
    assert chain.remove_torrents.call_count == 1
    assert not (remaining() or source.exists() or target.exists() or store['pb'] or store.get('cleanup_receipts'))
