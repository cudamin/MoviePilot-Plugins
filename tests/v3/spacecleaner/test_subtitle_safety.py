"""字幕整理记录只能作为精确匹配视频的附属清理对象。"""
from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.db import ScopedSession
from app.db.models.transferhistory import TransferHistory
from app.plugins import spacecleaner as plugin_module
from app.plugins.spacecleaner.cleaning import CleaningPlanner

from .test_plugin import _FakeSession, _plugin, _record


@pytest.fixture
def cleanup_plugin(monkeypatch):
    """构造不连接宿主服务的清理插件，并替换外部后缀配置。"""
    plugin = _plugin()
    plugin._clean_downloader = []
    plugin._configured_dirs = list
    monkeypatch.setattr(plugin_module, "settings", SimpleNamespace(
        RMT_MEDIAEXT=[".mkv", ".mp4"], RMT_AUDIOEXT=[".mp3", ".flac"],
    ))
    return plugin


def _snapshot(record_id: int, path: str, *, episodes: str = "E01-E02", season: str = "S01",
              tmdbid: int = 123, media_type: str = "电视剧") -> dict:
    """构造不依赖宿主数据库的清理计划快照。"""
    return {
        "id": record_id, "title": f"Show {record_id}", "type": media_type,
        "seasons": season, "episodes": episodes, "tmdbid": tmdbid,
        "src": path, "dest": f"/library/{path.rsplit('/', 1)[-1]}",
        "src_fileitem": {}, "dest_fileitem": {}, "download_hash": "",
        "downloader": "download", "date": str(record_id),
    }


def _plan(records: list[dict], *, delete_other_versions: bool = False) -> list[dict]:
    """用已看完的末集构造清理计划，便于断言字幕不会改变候选身份。"""
    units, _ = CleaningPlanner.candidates(
        records, [{"k": "123:S01E02", "p": 100}], threshold=85, downloaders=[],
        delete_other_versions=delete_other_versions, by_record=False,
    )
    return units


def test_matching_subtitle_follows_video_without_counting_as_another_version():
    """季集完整覆盖的明确字幕扩展名只能随视频清理，不能制造版本歧义。"""
    video = _snapshot(1, "/download/Show.S01E01-E02.mkv")
    subtitle = _snapshot(2, "/download/Show.S01E02.srt", episodes="E02")

    units = _plan([video, subtitle])

    assert len(units) == 1
    assert [row["id"] for row in units[0]["records"]] == [1, 2]


def test_subtitle_record_alone_never_creates_a_delete_unit():
    """没有对应视频候选时，字幕本身不能成为电影或电视剧删除单元。"""
    subtitle = _snapshot(2, "/download/Show.S01E02.srt", episodes="E02")

    assert _plan([subtitle]) == []


def test_subtitle_must_be_a_configured_explicit_file_suffix():
    """标题或集号相似不能代替文件路径上的明确字幕后缀。"""
    video = _snapshot(1, "/download/Show.S01E01-E02.mkv")
    not_subtitle = _snapshot(2, "/download/Show.S01E02.mkv", episodes="E02")
    not_subtitle["title"] = "Show S01E02.srt"

    units = _plan([video, not_subtitle], delete_other_versions=True)

    assert len(units) == 1
    assert [row["id"] for row in units[0]["records"]] == [1, 2]
    assert _plan([video, not_subtitle]) == []


def test_subtitle_requires_same_media_and_fully_covered_episode_scope():
    """TMDB 媒体、季号或完整集号范围不匹配时不得附加字幕。"""
    video = _snapshot(1, "/download/Show.S01E01-E02.mkv")
    wrong_media = _snapshot(2, "/download/Other.S01E01.srt", episodes="E01", tmdbid=999)
    wrong_season = _snapshot(3, "/download/Show.S02E01.srt", episodes="E01", season="S02")
    uncovered_episode = _snapshot(4, "/download/Show.S01E03.srt", episodes="E03")
    wrong_kind = _snapshot(5, "/download/Show.Movie.srt", episodes="", season="", media_type="电影")

    units = _plan([video, wrong_media, wrong_season, uncovered_episode, wrong_kind],
                  delete_other_versions=True)

    assert len(units) == 1
    assert [row["id"] for row in units[0]["records"]] == [1]


@pytest.mark.parametrize("episodes", ["E02-E03", "E02,?", "", "E02,E01-E03", "E02,E03-E01"])
def test_subtitles_cannot_use_partial_or_ambiguous_coverage(episodes):
    video = _snapshot(1, "/download/Show.mkv")
    subtitle = _snapshot(2, "/download/Show.ASS", episodes=episodes)
    units = _plan([video, subtitle], delete_other_versions=True)
    assert [[row["id"] for row in unit["records"]] for unit in units] == [[1]]


def test_movie_subtitle_follows_only_an_in_scope_movie():
    video = _snapshot(1, "/download/Movie.mkv", media_type="电影", season="", episodes="")
    sub = _snapshot(2, "/download/Movie.zh.SRT", media_type="电影", season="", episodes="")
    other = dict(sub, id=3, downloader="other")
    for records, expected in (([sub], []), ([other, sub, video], [[1, 2]])):
        units, _ = CleaningPlanner.candidates(
            records, [{"k": "123:M", "p": 100}], threshold=85, downloaders=["download"],
            delete_other_versions=False, by_record=True,
        )
        assert [[row["id"] for row in unit["records"]] for unit in units] == expected


def test_file_item_paths_and_selected_episodes_control_coverage():
    first = _snapshot(1, "/download/Show1.mkv", episodes="E01")
    second = _snapshot(2, "/download/Show2.mkv", episodes="E02")
    sub = _snapshot(3, "/download/Show3.mkv")
    sub.update(src_fileitem={"path": "/download/Show.ssa"}, dest_fileitem={"path": "/media/Show.ssa"})
    assert [row["id"] for row in _plan([sub, first, second])[0]["records"]] == [1, 2, 3]
    assert [row["id"] for row in _plan([sub, second])[0]["records"]] == [2]


def test_matched_subtitle_query_does_not_expand_other_version_deletion(monkeypatch):
    """回查同媒体记录时，匹配同集的字幕不得被当作另一视频版本返回。"""
    plugin = _plugin()
    video = _record(1, 1, "01")
    video.src = "/download/Show.S01E01.mkv"
    subtitle = _record(2, 1, "01")
    subtitle.src, subtitle.dest = "/download/Show.S01E01.srt", "/library/Show.S01E01.srt"
    subtitle.episodes = "E01-E02"
    version = _record(3, 1, "01")
    version.src = "/download/Show.S01E01.2160p.mkv"
    monkeypatch.setattr("app.db.ScopedSession", lambda: _FakeSession([video, subtitle, version]))

    versions = plugin._find_other_version_records([
        {"id": 1, "tmdbid": 123, "type": "电视剧", "seasons": "S01", "episodes": "E01"},
    ])

    assert [record["id"] for record in versions] == [3]


def test_recursive_media_directory_cleanup_preserves_unmatched_subtitle(cleanup_plugin, tmp_path):
    """媒体清理的递归删除不能把未匹配字幕当作可抛弃元数据。"""
    directory = tmp_path / "library" / "Season 1"
    directory.mkdir(parents=True)
    unmatched = directory / "unmatched.S01E03.srt"
    unmatched.write_bytes(b"isolated subtitle fixture")
    cleanup_plugin._configured_dirs = lambda: [tmp_path]

    cleanup_plugin._delete_media_dir(directory)

    assert unmatched.exists()
    assert directory.exists()


def test_legacy_metadata_only_download_cleanup_still_removes_subtitle_directory(cleanup_plugin, tmp_path):
    """兼容原有显式目录清理调用，默认字幕元数据仍可随空残留目录清理。"""
    directory = tmp_path / "download"
    directory.mkdir()
    (directory / "subtitle.srt").write_bytes(b"isolated subtitle fixture")

    cleanup_plugin._cleanup_download_dir(directory)

    assert not directory.exists()


def test_database_delete_plan_and_execution_include_only_matched_subtitles(
        cleanup_plugin, monkeypatch, tmp_path):
    """同集字幕进入数据库预检、删文件和提交，未匹配字幕及记录均保留。"""
    plugin = cleanup_plugin
    plugin._delete_other_versions = False
    plugin._get_playback_pb = lambda: [{"k": "123:S01E02", "p": 100}]
    plugin._sync_pb_from_data = lambda: True
    plugin._pb = [{"k": "123:S01E02", "p": 100}]
    saved_data = []
    plugin.save_data = lambda key, value: saved_data.append((key, deepcopy(value)))
    plugin.get_data = lambda key: {}
    plugin._add_delete_history = Mock()
    plugin._configured_dirs = lambda: [tmp_path]

    source_dir = tmp_path / "download"
    target_dir = tmp_path / "library" / "Season 1"
    source_dir.mkdir()
    target_dir.mkdir(parents=True)
    video_source = source_dir / "Show.S01E01-E02.mkv"
    video_target = target_dir / "Show.S01E01-E02.mkv"
    subtitle_source = source_dir / "Show.S01E02.srt"
    subtitle_target = target_dir / "Show.S01E02.srt"
    unmatched_source = source_dir / "Show.S01E03.srt"
    unmatched_target = target_dir / "Show.S01E03.srt"
    for path in (video_source, video_target, subtitle_source, subtitle_target,
                 unmatched_source, unmatched_target):
        path.write_bytes(b"isolated fixture")

    session = ScopedSession()
    video = TransferHistory(
        src=str(video_source), dest=str(video_target), type="电视剧", title="Show",
        media_source="themoviedb", media_id="123", seasons="S01", episodes="E01-E02",
        status=True, download_hash="shared", downloader="download",
    )
    subtitle = TransferHistory(
        src=str(subtitle_source), dest=str(subtitle_target), type="电视剧", title="Show S01E02",
        media_source="themoviedb", media_id="123", seasons="S01", episodes="E02",
        status=True, download_hash="shared", downloader="download",
    )
    unmatched = TransferHistory(
        src=str(unmatched_source), dest=str(unmatched_target), type="电视剧", title="Show S01E03",
        media_source="themoviedb", media_id="123", seasons="S01", episodes="E02-E03",
        status=True, downloader="download",
    )
    session.add_all([video, subtitle, unmatched])
    session.commit()
    video_id, subtitle_id, unmatched_id = video.id, subtitle.id, unmatched.id
    session.close()

    torrent = SimpleNamespace(hash="shared", name="Show", size=16,
                              save_path=str(source_dir), content_path=str(video_source),
                              downloader="download")
    index = plugin._build_torrent_index([torrent])
    plugin._list_raw_torrents = lambda downloaders: [torrent]
    monkeypatch.setattr(plugin_module, "StorageChain", lambda: SimpleNamespace())
    unit = plugin._collect_delete_units(log_skipped=False)[0]
    assert {row["id"] for row in unit["records"]} == {video_id, subtitle_id}
    chain = SimpleNamespace(remove_torrents=Mock(return_value=True))
    opts = dict(plugin._snapshot_run_options(), refresh_torrent_index=True)
    assert plugin._delete_unit(unit, chain, {"free_gb": 1, "free_percent": 3}, index, options=opts)
    chain.remove_torrents.assert_called_once_with(hashs="shared", delete_file=False, downloader="download")

    assert not any(path.exists() for path in (video_source, video_target, subtitle_source, subtitle_target))
    assert unmatched_source.exists() and unmatched_target.exists()
    assert source_dir.exists() and target_dir.exists()
    check = ScopedSession()
    try:
        assert check.query(TransferHistory).filter(TransferHistory.id.in_([video_id, subtitle_id])).count() == 0
        assert check.get(TransferHistory, unmatched_id) is not None
    finally:
        check.query(TransferHistory).filter(TransferHistory.id == unmatched_id).delete()
        check.commit()
        check.close()
    assert any(key == "cleanup_receipts" and {str(video_id), str(subtitle_id)} <= set(value)
               for key, value in saved_data)
