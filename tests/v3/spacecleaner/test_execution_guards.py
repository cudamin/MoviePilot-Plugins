"""真实临时数据库中的整理重结算、任务中断和路径复用。"""
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.db import ScopedSession
from app.db.models.transferhistory import TransferHistory
from app.plugins import spacecleaner as sc

from .test_delete_results import deletion  # noqa: F401
from .test_plugin import _plugin


def _update(unit, **fields):
    with ScopedSession() as db:
        row = db.get(TransferHistory, unit["records"][0]["id"])
        for key, value in fields.items():
            setattr(row, key, value)
        db.commit()


def _setup(plugin, live, store, chain):
    plugin._get_chain = lambda: chain
    plugin._get_space_info = lambda: {"free_percent": 2, "free_gb": 1}
    plugin._list_raw_torrents = lambda *_args, **_kwargs: list(live)
    plugin.get_data = lambda key: deepcopy(store.get(key))
    plugin.save_data = lambda key, value: store.__setitem__(key, deepcopy(value))


@pytest.mark.parametrize("change", ["binding", "status", "hash", "new_version", "cleared_progress",
                                    "missing_progress", "new_registration"])
def test_stale_candidate_is_not_authority(deletion, change):
    plugin, unit, index, source, target, _, remaining = deletion
    store = {"pb": plugin._pb}
    chain = Mock()
    plugin._clean_downloader = ["selected"]
    _setup(plugin, [], store, chain)
    ids = []

    def snapshot(*_args, **_kwargs):
        # 计划已生成，下载器查询期间同时完成另一次整理或撤回观看依据。
        if change == "binding":
            with ScopedSession() as db:
                replacement = TransferHistory.upsert_by_transfer_task_id(
                    db, task_id="new-task", settlement_revision=1, retain_task_mapping=False,
                    payload=dict(src=str(source), dest=str(target), src_storage="local", downloader="other",
                                 download_hash="other", media_source="themoviedb", media_id="456", status=True))
                assert replacement.id == unit["records"][0]["id"]
                db.commit()
        elif change == "status":
            _update(unit, status=False, transfer_task_id="pending")
        elif change == "hash":
            _update(unit, download_hash="new-hash")
        elif change == "cleared_progress":
            store["pb"] = []
        elif change == "missing_progress":
            store.pop("pb", None)
        elif change == "new_registration":
            _update(unit, origin="external", registration={"source_state": "present", "verified_at": "later"})
        else:
            with ScopedSession() as db:
                extra = TransferHistory(src=str(source.with_name("Other.mkv")), type="电影", media_id="311842",
                                        media_source="themoviedb", downloader="selected", status=True)
                db.add(extra)
                db.commit()
                ids.append(extra.id)
        return [index["by_hash"]["main"]]

    plugin._list_raw_torrents = Mock(side_effect=snapshot)
    try:
        plugin._check_and_clean()
        assert plugin._list_raw_torrents.called
        chain.remove_torrents.assert_not_called()
        assert source.exists() and target.exists() and remaining() == 1
    finally:
        if ids:
            with ScopedSession() as db:
                db.query(TransferHistory).filter(TransferHistory.id.in_(ids)).delete()
                db.commit()


def test_after_remove_rechecks_file_authority(deletion):
    plugin, unit, index, source, target, _, remaining = deletion
    chain = Mock()
    live = [index["by_hash"]["main"]]
    _setup(plugin, live, {"pb": plugin._pb}, chain)

    def removed(**kwargs):
        live.clear()
        _update(unit, media_id="888", downloader="other")
        return True

    chain.remove_torrents.side_effect = removed
    plugin._check_and_clean()
    chain.remove_torrents.assert_called_once()
    assert source.exists() and target.exists() and remaining() == 1


def test_rebound_history_survives_final_commit(deletion, monkeypatch):
    plugin, unit, index, source, target, _, remaining = deletion
    delete = plugin._safe_delete_path

    def concurrent_update(path):
        result = delete(path)
        if path == target:
            _update(unit, status=False, transfer_task_id="pending")
        return result

    monkeypatch.setattr(plugin, "_safe_delete_path", concurrent_update)
    plugin._delete_unit(unit, Mock(), {"free_percent": 2}, index)
    assert not source.exists() and not target.exists()
    assert remaining() == 1 and plugin._pb


@pytest.mark.parametrize("reused", [False, True])
def test_moved_source_is_never_a_deletion_target(deletion, reused):
    plugin, unit, _, source, target, _, remaining = deletion
    _update(unit, mode="move", origin="external", downloader=None, download_hash=None,
            registration={"source_state": "absent"}, src_fileitem={"storage": "local", "path": str(source)})
    source.unlink()
    live = []
    if reused:
        source.write_bytes(b"new unrelated download")
        live.append(sc.RawTorrent("new", "Other", 22, content_path=str(source), downloader="B"))
    chain = Mock()
    _setup(plugin, live, {"pb": plugin._pb}, chain)
    plugin._check_and_clean()
    chain.remove_torrents.assert_not_called()
    if reused:
        assert source.read_bytes() == b"new unrelated download"
    assert not target.exists() and remaining() == 0


@pytest.mark.parametrize("case", ["retry", "replaced", "never_owned", "new_task", "new_file", "same_hash"])
def test_ownerless_external_retry_after_restart(deletion, case):
    plugin, unit, index, source, target, _, remaining = deletion
    _update(unit, downloader=None, mode="copy", origin="external")
    live = [index["by_hash"]["main"]]
    store = {"pb": plugin._pb}
    chain = Mock()
    _setup(plugin, live, store, chain)

    def removed(**kwargs):
        live.clear()
        plugin._stop_event.set()
        return True

    chain.remove_torrents.side_effect = removed
    if case != "never_owned":
        plugin._check_and_clean()
        chain.remove_torrents.assert_called_once_with(hashs="main", downloader="selected", delete_file=False)
        assert not live and source.exists() and target.exists() and remaining() == 1
    else:
        live.clear()
    if case == "replaced":
        _update(unit, download_hash="unrelated")
    elif case == "new_task":
        live.append(sc.RawTorrent("new", "Other", 6, content_path=str(source), downloader="B"))
    elif case == "new_file":
        source.write_bytes(b"a different file on restart")
    elif case == "same_hash":
        live.append(sc.RawTorrent("main", "Other", 6, content_path=str(source), downloader="B"))
    other = _plugin()
    other._configured_dirs = plugin._configured_dirs
    other._delete_other_versions = False
    other._add_delete_history = Mock()
    new_chain = Mock()
    _setup(other, live, store, new_chain)
    other._check_and_clean()
    new_chain.remove_torrents.assert_not_called()
    if case == "retry":
        assert not source.exists() and not target.exists() and remaining() == 0
        assert not store["pb"] and not store.get("cleanup_receipts")
    else:
        assert source.exists() and target.exists() and remaining() == 1


def test_local_file_replaced_during_torrent_removal(deletion):
    plugin, _, index, source, target, _, remaining = deletion
    live = [index["by_hash"]["main"]]
    chain = Mock()
    _setup(plugin, live, {"pb": plugin._pb}, chain)

    def concurrent_write(**kwargs):
        live.clear()
        target.write_bytes(b"new content")
        return True

    chain.remove_torrents.side_effect = concurrent_write
    plugin._check_and_clean()
    chain.remove_torrents.assert_called_once()
    assert source.exists() and target.read_bytes() == b"new content" and remaining() == 1


def test_first_unit_requires_new_space_reading(deletion):
    plugin, _, index, source, target, _, remaining = deletion
    chain = Mock()
    _setup(plugin, [index["by_hash"]["main"]], {"pb": plugin._pb}, chain)
    plugin._get_space_info = Mock(side_effect=[{"free_percent": 2}, None])
    plugin._check_and_clean()
    chain.remove_torrents.assert_not_called()
    assert plugin._get_space_info.call_count == 2
    assert source.exists() and target.exists() and remaining() == 1


def test_remote_roots_never_measure_local_disk(monkeypatch):
    plugin = _plugin()
    plugin.systemconfig = {"Directories": [dict(storage="u115", download_path="/", library_storage="u115",
                                                library_path="/movies")]}
    usage = Mock(return_value=(100, 2))
    monkeypatch.setattr(sc, "SystemUtils", SimpleNamespace(space_usage=usage))
    assert plugin._get_space_info() is None
    usage.assert_not_called()
