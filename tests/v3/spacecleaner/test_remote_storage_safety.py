"""远端存储身份核验必须先于删除单元的所有副作用。"""
from __future__ import annotations

import os
from unittest.mock import Mock

import pytest
from app import schemas
from app.db import ScopedSession
from app.db.models.transferhistory import TransferHistory
from app.sdk.services import StorageHelper

from .test_delete_results import deletion  # noqa: F401


def _persist_remote_destination(unit, remote):
    """把隔离测试记录的成品改为指定远端文件项。"""
    record = unit["records"][0]
    with ScopedSession() as session:
        row = session.get(TransferHistory, record["id"])
        row.dest = remote["path"]
        row.dest_storage = remote["storage"]
        row.dest_fileitem = remote
        session.commit()


def _run_deletion(plugin, unit, index, *, on_remove=None, dry_run=False):
    """由真实临时库收集候选、核验指纹和提交，外部服务使用测试替身。"""
    plugin._list_raw_torrents = lambda *_args: [index["by_hash"]["main"]]
    store = {"pb": list(plugin._pb)}
    plugin.get_data = store.get
    plugin.save_data = store.__setitem__
    chain = Mock()
    chain.remove_torrents.return_value = True
    chain.remove_torrents.side_effect = on_remove
    options = plugin._snapshot_run_options()
    options.update(refresh_torrent_index=not dry_run, dry_run=dry_run, clean_downloader=[])
    candidate, = plugin._collect_delete_units(log_skipped=False)
    assert candidate["records"][0]["id"] == unit["records"][0]["id"]
    result = plugin._delete_unit(candidate, chain, {"free_percent": 3, "free_gb": 1}, index, options)
    return result, chain


@pytest.mark.parametrize(
    "change",
    [
        {"storage": "other-storage"},
        {"path": "/library/replaced.mkv"},
        {"fileid": "different-file"},
        {"fileid": None},
        {"drive_id": "other-drive"},
        {"size": 99},
        {"modify_time": 200.0},
        {"type": None},
        {"type": "dir"},
    ],
    ids=["storage", "path", "fileid", "missing-id", "drive", "size", "mtime", "unknown-type", "file-became-dir"],
)
def test_remote_identity_drift_preflight_preserves_whole_unit(deletion, monkeypatch, change):
    """远端身份漂移或类型异常时，先于删种和本地源文件删除拒绝整单。"""
    plugin, unit, index, source, target, storage, remaining = deletion
    remote = {
        "storage": "remote",
        "path": "/library/Fixture.mkv",
        "type": "file",
        "fileid": "remote-file-1",
        "drive_id": "drive-1",
        "size": 6,
        "modify_time": 100.0,
        "name": "Fixture.mkv",
    }
    _persist_remote_destination(unit, remote)
    current = schemas.FileItem(**(remote | change))
    storage.get_file_item_strict.return_value = current
    storage.delete_file.return_value = True
    monkeypatch.setattr(StorageHelper, "get_storage_references", Mock(return_value={"remote": "remote"}))

    result, chain = _run_deletion(plugin, unit, index)

    assert result is False
    storage.get_file_item_strict.assert_called_once()
    chain.remove_torrents.assert_not_called()
    storage.delete_file.assert_not_called()
    assert source.exists() and target.exists() and remaining() == 1 and plugin._pb


@pytest.mark.parametrize('provider,returned,allowed', [
    ('rclone', r'\library\Shows/Fixture.mkv', True),
    ('rclone', r'\library\shows/Fixture.mkv', False),
    ('rclone', r'\library\Shows/fixture.mkv', False),
    ('rclone', r'\other\Shows/Fixture.mkv', False),
    ('rclone', r'\library\Shows/../Fixture.mkv', False),
    ('rclone', r'\library\Shows/Fixture.mkv/', False),
    ('u115', r'\library\Shows/Fixture.mkv', False),
])
def test_windows_rclone_strict_query_path(deletion, monkeypatch, provider, returned, allowed):
    """Windows 严格查询使用本地格式父目录，保留大小写及文件名核验。"""
    plugin, unit, index, source, _, storage, remaining = deletion
    remote = dict(storage='stable', path='/library/Shows/Fixture.mkv', type='file', size=6, modify_time=100)
    _persist_remote_destination(unit, remote)
    monkeypatch.setattr(os, 'sep', '\\')
    monkeypatch.setattr(StorageHelper, 'get_storage_type', lambda self, key: provider if key == 'stable' else '')
    storage.get_file_item_strict.return_value = schemas.FileItem(**(remote | {'path': returned}))
    storage.delete_file.return_value = True
    result, chain = _run_deletion(plugin, unit, index)
    assert result is allowed
    assert chain.remove_torrents.call_count == storage.delete_file.call_count == int(allowed)
    assert source.exists() is not allowed and remaining() == int(not allowed)
    if allowed:
        assert storage.delete_file.call_args.args[0].path == remote['path']


@pytest.mark.parametrize('parent', ['/library', ''])
def test_windows_rclone_shared_reference_mixed_separators(deletion, monkeypatch, parent):
    """同账号其他记录以反斜杠引用成品时必须在查询或删种前保留整单。"""
    plugin, unit, index, source, _, storage, remaining = deletion
    remote = dict(storage='stable', path=parent + '/Fixture.mkv', type='file')
    _persist_remote_destination(unit, remote)
    monkeypatch.setattr(StorageHelper, 'get_storage_references', lambda: {'rclone':'stable','stable':'stable'})
    storage.get_file_item_strict.return_value = schemas.FileItem(**remote)
    storage.delete_file.return_value = True
    with ScopedSession() as db:
        mixed = (parent or '/').replace('/', '\\') + '/Fixture.mkv'
        other = TransferHistory(src=mixed, src_storage='rclone', status=False)
        db.add(other)
        db.commit()
        other_id = other.id
    try:
        result, chain = _run_deletion(plugin, unit, index)
        assert not result and source.exists() and remaining() == 1
        chain.remove_torrents.assert_not_called()
        storage.delete_file.assert_not_called()
    finally:
        with ScopedSession() as db:
            db.query(TransferHistory).filter_by(id=other_id).delete()
            db.commit()


def test_remote_query_failure_preflight_preserves_whole_unit(deletion, monkeypatch):
    """远端查询异常不能被解释成文件不存在，且不开始任何删除。"""
    plugin, unit, index, source, target, storage, remaining = deletion
    remote = {"storage": "remote", "path": "/library/Fixture.mkv", "type": "file"}
    _persist_remote_destination(unit, remote)
    storage.get_file_item_strict.side_effect = OSError("remote offline")
    monkeypatch.setattr(StorageHelper, "get_storage_references", Mock(return_value={"remote": "remote"}))

    result, chain = _run_deletion(plugin, unit, index)

    assert result is False
    storage.get_file_item_strict.assert_called_once()
    chain.remove_torrents.assert_not_called()
    storage.delete_file.assert_not_called()
    assert source.exists() and target.exists() and remaining() == 1 and plugin._pb


def test_storage_alias_maps_to_stable_identity_before_deletion(deletion, monkeypatch):
    """旧类型别名与宿主当前稳定存储 ID 映射相同时允许精确删文件。"""
    plugin, unit, index, source, target, storage, remaining = deletion
    remote = {
        "storage": "u115",
        "path": "/library/Fixture.mkv",
        "type": "file",
        "fileid": "remote-file-1",
        "size": 6,
        "modify_time": 100.0,
        "name": "Fixture.mkv",
    }
    _persist_remote_destination(unit, remote)
    storage.get_file_item_strict.return_value = schemas.FileItem(**(remote | {"storage": "stable-115"}))
    storage.delete_file.return_value = True
    references = {"u115": "stable-115", "stable-115": "stable-115"}
    get_references = Mock(return_value=references)
    monkeypatch.setattr(StorageHelper, "get_storage_references", get_references)

    def reorder_accounts(**kwargs):
        assert source.exists() and remaining() == 1
        assert storage.get_file_item_strict.call_count == 1
        get_references.return_value = {"u115": "other-115", "stable-115": "stable-115"}
        return True

    result, chain = _run_deletion(plugin, unit, index, on_remove=reorder_accounts)

    assert result is True
    chain.remove_torrents.assert_called_once()
    assert storage.get_file_item_strict.call_count >= 2
    assert all(call.args[0] == "stable-115" for call in storage.get_file_item_strict.call_args_list)
    assert storage.delete_file.call_count == 1
    assert storage.delete_file.call_args.args[0].storage == "stable-115"
    get_references.assert_called()
    assert not source.exists() and target.exists() and remaining() == 0 and not plugin._pb


def test_remote_preview_does_not_query_storage(deletion, monkeypatch):
    """试运行仍只使用整理引用和下载器快照，不增加远端文件查询。"""
    plugin, unit, index, _source, _target, storage, _remaining = deletion
    _persist_remote_destination(unit, {
        "storage": "remote", "path": "/library/Fixture.mkv", "type": "file",
    })
    monkeypatch.setattr(StorageHelper, "get_storage_references", Mock(return_value={"remote": "remote"}))
    plugin._get_playback_pb = lambda: plugin._pb
    plugin._get_space_info = lambda: {"free_percent": 50, "free_gb": 100}
    plugin._get_chain = lambda: object()
    plugin._get_cached_torrents = lambda _chain: [index["by_hash"]["main"]]

    preview = plugin._dry_run_preview()

    assert preview["total"] == 1
    result, chain = _run_deletion(plugin, unit, index, dry_run=True)
    assert result is True
    chain.remove_torrents.assert_not_called()
    storage.get_file_item_strict.assert_not_called()
    storage.delete_file.assert_not_called()


@pytest.mark.parametrize("bluray", [False, None])
def test_ambiguous_remote_folder_prevents_removal(deletion, bluray):
    """目录或蓝光判断不明确时不得开始删种。"""
    plugin, unit, index, source, _, storage, remaining = deletion
    remote = {"storage": "remote", "path": "/library/Fixture", "type": "dir"}
    _persist_remote_destination(unit, remote)
    storage.get_file_item_strict.return_value = schemas.FileItem(**remote)
    storage.is_bluray_folder.return_value = bluray
    result, chain = _run_deletion(plugin, unit, index)
    assert not result and source.exists() and remaining() == 1 and plugin._pb
    storage.is_bluray_folder.assert_called_once()
    chain.remove_torrents.assert_not_called()
    storage.delete_file.assert_not_called()


@pytest.mark.parametrize("before", [None, "original"])
def test_remote_replacement_during_torrent_removal_stops_file_phase(deletion, before):
    """删种期间同路径新出现或被替换的文件不能触发任何文件删除。"""
    plugin, unit, index, source, _, storage, remaining = deletion
    remote = {"storage": "remote", "path": "/library/Fixture.mkv", "type": "file"}
    _persist_remote_destination(unit, remote)
    storage.get_file_item_strict.return_value = schemas.FileItem(**remote, fileid=before) if before else None
    storage.delete_file.return_value = True

    def replace(**kwargs):
        storage.get_file_item_strict.return_value = schemas.FileItem(**remote, fileid="new")
        return True

    result, chain = _run_deletion(plugin, unit, index, on_remove=replace)
    chain.remove_torrents.assert_called_once()
    assert not result and source.exists() and remaining() == 1 and plugin._pb
    storage.delete_file.assert_not_called()


@pytest.mark.parametrize("change", ["file", "account", "unchanged"])
def test_remote_retry_is_bound_to_first_query(deletion, monkeypatch, change):
    """删种后中断，下一轮仍应核验首次看到的远端文件及账号。"""
    plugin, unit, index, source, _, storage, remaining = deletion
    remote = {"storage": "u115", "path": "/library/Fixture.mkv", "type": "file"}
    _persist_remote_destination(unit, remote)
    current = schemas.FileItem(**remote, fileid="original")
    storage.get_file_item_strict.return_value = current
    storage.delete_file.return_value = True
    refs = {"u115": "first", "first": "first", "second": "second"}
    monkeypatch.setattr(StorageHelper, "get_storage_references", lambda: dict(refs))
    live = [index["by_hash"]["main"]]
    chain = Mock()
    store = {"pb": list(plugin._pb)}
    plugin.get_data, plugin.save_data = store.get, store.__setitem__
    plugin._get_chain = lambda: chain
    plugin._list_raw_torrents = lambda *_: list(live)
    plugin._get_space_info = lambda: {"free_percent": 3, "free_gb": 1}

    def stop(**kwargs):
        live.clear()
        plugin._stop_event.set()
        return True

    chain.remove_torrents.side_effect = stop
    plugin._check_and_clean()
    assert not live and remaining() and source.exists()
    plugin._stop_event.clear()
    if change == "file":
        storage.get_file_item_strict.return_value = current.model_copy(update={"fileid": "replacement"})
    elif change == "account":
        refs["u115"] = "second"
    plugin._check_and_clean()
    chain.remove_torrents.assert_called_once()
    if change == "unchanged":
        storage.delete_file.assert_called_once()
        assert not remaining() and not source.exists() and not store["pb"]
    else:
        storage.delete_file.assert_not_called()
        assert remaining() and source.exists() and store["pb"]


def test_reference_added_under_stable_id_during_account_reorder(deletion, monkeypatch):
    plugin, unit, index, source, _, storage, remaining = deletion
    remote = {"storage": "u115", "path": "/library/Fixture.mkv", "type": "file"}
    _persist_remote_destination(unit, remote)
    storage.get_file_item_strict.return_value = schemas.FileItem(**remote, fileid="original")
    storage.delete_file.return_value = True
    refs = {"u115": "first", "first": "first", "second": "second"}
    monkeypatch.setattr(StorageHelper, "get_storage_references", lambda: dict(refs))
    inserted = []

    def add_reference(**kwargs):
        refs["u115"] = "second"
        with ScopedSession() as db:
            other = TransferHistory(src=remote["path"], src_storage="first", status=False)
            db.add(other)
            db.commit()
            inserted.append(other.id)
        return True

    try:
        result, chain = _run_deletion(plugin, unit, index, on_remove=add_reference)
        chain.remove_torrents.assert_called_once()
        assert inserted and not result and source.exists() and remaining() and plugin._pb
        storage.delete_file.assert_not_called()
    finally:
        with ScopedSession() as db:
            db.query(TransferHistory).filter(TransferHistory.id.in_(inserted)).delete()
            db.commit()


@pytest.mark.parametrize("item_storage", ["local", "other-115"])
def test_storage_column_conflicts_with_file_item(deletion, item_storage):
    """远端列与文件项矛盾时，不能按文件项的存储删除本地或其他账号文件。"""
    plugin, unit, index, source, target, storage, remaining = deletion
    with ScopedSession() as session:
        row = session.get(TransferHistory, unit["records"][0]["id"])
        row.dest_storage = "stable-115"
        row.dest_fileitem = {"storage": item_storage, "path": str(target), "type": "file"}
        session.commit()
    storage.get_file_item_strict.return_value = None
    result, chain = _run_deletion(plugin, unit, index)
    assert not result and source.exists() and target.exists() and remaining() == 1 and plugin._pb
    chain.remove_torrents.assert_not_called()
    storage.delete_file.assert_not_called()


def test_later_remote_failure_blocks_first_record_in_scheduler(deletion):
    """通过低空间调度入口验证后一个记录离线时，前面的本地文件和任务也不会动。"""
    plugin, _, index, source, target, storage, remaining = deletion
    with ScopedSession() as session:
        other = TransferHistory(src="/cloud/other.mkv", src_storage="remote", type="电影", title="Fixture",
                                media_source="themoviedb", media_id="311842", status=True,
                                download_hash="main", downloader="selected")
        session.add(other)
        session.commit()
        other_id = other.id
    try:
        plugin._delete_other_versions = True
        plugin._get_space_info = lambda: {"free_percent": 3, "free_gb": 1}
        chain = Mock()
        chain.remove_torrents.return_value = True
        plugin._get_chain = lambda: chain
        plugin._list_raw_torrents = lambda *_args: [index["by_hash"]["main"]]
        store = {"pb": list(plugin._pb)}
        plugin.get_data = store.get
        plugin.save_data = store.__setitem__
        storage.get_file_item_strict.side_effect = OSError("offline")
        plugin._check_and_clean()
        storage.get_file_item_strict.assert_called_once()
        chain.remove_torrents.assert_not_called()
        storage.delete_file.assert_not_called()
        assert remaining() == 1 and source.exists() and target.exists() and store["pb"]
        assert not store.get("cleanup_receipts")
        with ScopedSession() as session:
            assert session.get(TransferHistory, other_id) is not None
    finally:
        with ScopedSession() as session:
            session.query(TransferHistory).filter_by(id=other_id).delete()
            session.commit()
