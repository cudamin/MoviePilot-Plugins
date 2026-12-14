"""供应商模板迁移、凭据边界和历史回滚。"""

import json
from copy import deepcopy

import pytest

from .test_plugin import PLUGIN_ID, llm, profile
from .test_plugin import plugin as plugin


@pytest.mark.parametrize("base,preset", [("", None), ("https://current.example/v1", "different")])
def test_keyless_profile_must_match_base_and_preset(plugin, base, preset):
    p, _, settings = plugin
    p._save_profiles([profile(base_url=base, preset=preset, key="")])
    with pytest.raises(RuntimeError, match="拒绝"):
        p._do_apply("p1")
    assert settings.writes == []


def test_portable_json_is_selective_redacted_and_does_not_persist(plugin):
    p, store, settings = plugin
    item = profile("a", "第一个", key="fixture-key")
    item["health"] = {"status": "ok", "message": "omit-this"}
    item.update(favorite=True, extension="omit-this")
    item["snapshot"]["llm"]["LLM_USER_AGENT"] = "fixture-key another-secret"
    p._save_profiles([item, profile("b", "第二个", model="other", key="another-secret")])
    before = deepcopy(store.data)
    text = p._export_profiles(ids=["a"])
    for excluded in ("omit-this", "fixture-key", "another-secret", "LLM_API_KEY", "第二个"):
        assert excluded not in text
    assert json.loads(text)["profiles"][0]["favorite"] is True
    with pytest.raises(ValueError):
        p._export_profiles(ids=["missing"])
    assert store.data == before and not settings.writes


def test_encrypted_backup_requires_matching_password_and_roundtrips(plugin):
    p, store, _ = plugin
    p._save_profiles([profile(name="演示模型")])
    password = "local-only-test"
    with pytest.raises(ValueError, match="密码"):
        p._export_profiles("short")
    text = p._export_profiles(password)
    assert "演示模型" not in text and password not in text and text != p._export_profiles(password)
    p._save_profiles([])
    before = deepcopy(store.data)
    for wrong in ("", password + "0"):
        with pytest.raises(ValueError, match="密码"):
            p._import_profiles(text, wrong, confirm=True)
    assert "新增 1 个" in p._import_profiles(text, password)
    assert store.data == before
    assert "已合并" in p._import_profiles(text, password, confirm=True)
    restored, = p._load_profiles()
    assert restored["name"] == "演示模型"
    assert "LLM_API_KEY" not in p._profile_llm(restored)
    assert not p._in_failover_queue(restored)


def test_import_legacy_reassigns_identity_resets_health_and_never_overwrites(plugin):
    p, store, settings = plugin
    existing = profile("a", "同名", model="existing")
    p._save_profiles([existing])
    legacy = profile("a", "新模板", model="new", key="foreign-key")
    legacy.update(health={"status": "ok"}, favorite=True, in_failover_queue=True)
    legacy["snapshot"]["llm"].pop("LLM_API_PROTOCOL")
    text = json.dumps([legacy, legacy, profile("c", "同名"), profile("d", "其他名称", model="existing")])
    before = deepcopy(store.data)
    assert "新增 1 个，跳过重复 2 个、同名冲突 1 个" in p._import_profiles(text)
    assert store.data == before
    p._import_profiles(text, confirm=True)
    untouched, new = p._load_profiles()
    assert untouched == existing
    assert new["id"] != "a" and new["health"]["status"] == "unknown" and new["favorite"]
    assert "foreign-key" not in str(store.data) and not settings.writes
    assert not p._in_failover_queue(new)
    before = deepcopy(store.data)
    assert "新增 0 个" in p._import_profiles(text, confirm=True)
    assert store.data == before


@pytest.mark.parametrize("bad", [
    {"LLM_BASE_URL": "https://user:pass@bad.example/v1"}, {"LLM_BASE_URL": "https://demo.example/?key=fixture"},
    {"LLM_BASE_URL": "file:///test"}, {"LLM_BASE_URL": "https://localhost:invalid/"},
    {"UNKNOWN": True}, {"LLM_PROVIDER": ""}, {"LLM_USER_AGENT": "a\nb"}, {"LLM_MODEL": {"id": "bad"}},
    {"LLM_API_PROTOCOL": "unknown"}, {"LLM_WEB_SEARCH_MODE": "unknown"}, {"LLM_THINKING_LEVEL": "unknown"},
    {"LLM_TEMPERATURE": float("nan")}, {"LLM_MAX_CONTEXT_TOKENS": -10}, {"LLM_USE_PROXY": "false"},
])
def test_import_validates_whole_document_before_writing(plugin, bad):
    p, store, settings = plugin
    item = profile("x", "错误", model="broken")
    item["snapshot"]["llm"].update(bad)
    with pytest.raises(ValueError):
        p._import_profiles(json.dumps([profile(), item]), confirm=True)
    assert not store.data and not settings.writes


@pytest.mark.parametrize("payload", ["bad", "{}", '{"version":2,"profiles":[]}',
                                    pytest.param("[]" * 1100000, id="oversize"),
                                    pytest.param(json.dumps([{}] * 1001), id="too-many"),
                                    '[{"snapshot":null}]', '{"encrypted_v1":"bad"}'])
def test_bad_import_wrapper_never_writes(plugin, payload):
    p, store, _ = plugin
    with pytest.raises(ValueError):
        p._import_profiles(payload, confirm=True)
    assert not store.data


def test_history_caps_versions_without_recording_health_and_never_keeps_keys(plugin):
    p, store, _ = plugin
    row = profile(key="private-fixture-value")
    p._save_profiles([row])
    first, = p._backup_versions()
    assert first["count"] == 0
    row.update(health={"status": "ok", "message": "omit-this"}, updated_at="later")
    p._save_profiles([row])
    assert p._backup_versions() == [first]
    for index in range(25):
        row["name"] = f"版本-{index}"
        p._save_profiles([row])
    history = p._backup_versions()
    assert len(history) == len({v["id"] for v in history}) == 20
    assert set(history[0]) == {"created_at", "count", "id"}
    raw_history = str(store.data[PLUGIN_ID, "profile_history_v1"])
    assert "private-fixture-value" not in raw_history and "omit-this" not in raw_history
    with pytest.raises(ValueError, match="过期"):
        p._restore_profiles(first["id"], confirm=True)


def test_rollback_protects_live_references_restores_order_and_is_reversible(plugin):
    p, store, settings = plugin
    rows = [profile(x, x, model=x, key=f"fixture-{x}") for x in ("a", "b", "c", "d", "e", "f")]
    rows[4].update(favorite=True, in_failover_queue=False)
    p._save_profiles(rows)
    p._mode_state().update(active="stack", direct_id="a", route_id="b", stack_members=["b", "c"],
                           selected_model="ccs-chosen/d", stack_keys={"chosen": "d"})
    updated = [dict(r, name=r["name"] + "2", favorite=False) for r in rows[:-1]]
    p._save_profiles([profile("x", "临时", model="临时"), *updated])
    target = p._backup_versions()[0]["id"]
    before = deepcopy(store.data)
    assert "保留在用 4 个，移除 1 个" in p._restore_profiles(target)
    assert store.data == before
    assert "已回滚" in p._restore_profiles(target, confirm=True)
    restored = p._load_profiles()
    assert restored[:4] == updated[:4]
    assert restored[4]["favorite"] and not restored[4]["in_failover_queue"]
    assert p._profile_llm(restored[4])["LLM_API_KEY"] == "fixture-e"
    assert restored[5]["name"] == "f" and not p._in_failover_queue(restored[5])
    assert "LLM_API_KEY" not in p._profile_llm(restored[5]) and not settings.writes
    p._restore_profiles(p._backup_versions()[0]["id"], confirm=True)
    assert [x["id"] for x in p._load_profiles()] == ["x", "a", "b", "c", "d", "e"]


def test_rollback_never_transfers_key_after_endpoint_change(plugin):
    p, _, _ = plugin
    p._save_profiles([profile()])
    p._save_profiles([profile(base_url="https://other.example", key="fixture-two")])
    p._restore_profiles(p._backup_versions()[0]["id"], confirm=True)
    row, = p._load_profiles()
    assert p._profile_llm(row)["LLM_BASE_URL"] == llm()["LLM_BASE_URL"]
    assert "LLM_API_KEY" not in p._profile_llm(row) and not row["in_failover_queue"]


def test_unsafe_address_prevents_export_and_restore_but_still_allows_deletion(plugin):
    p, store, _ = plugin
    p._save_profiles([profile(base_url="https://tenant.example/?query=secret-123")])
    with pytest.raises(ValueError, match="端点"):
        p._export_profiles()
    p._do_delete("p1")
    assert "secret-123" not in str(store.data)
    with pytest.raises(ValueError, match="端点"):
        p._restore_profiles(p._backup_versions()[0]["id"], confirm=True)
    assert not p._load_profiles()


@pytest.mark.parametrize("failure", ["profile_history_v1", "profiles"])
def test_failed_merge_does_not_rotate_history_or_modify_templates(plugin, failure):
    p, store, _ = plugin
    p._save_profiles([profile()])
    before = deepcopy(store.data)

    def fail(key, value):
        if key == failure:
            raise RuntimeError("写入失败")
        store.save_data(key, value)

    p.save_data = fail
    with pytest.raises(RuntimeError, match="写入失败"):
        p._import_profiles(json.dumps([profile("another", "新增", model="next")]), confirm=True)
    assert store.data == before


@pytest.mark.parametrize("base", ["https://a.example/v1", "https://a.example/v1?query=private-parameter",
                                "https://user:private-parameter@a.example/v1", ""])
def test_backup_settings_without_saved_key_remain_readonly(plugin, base):
    p, store, _ = plugin
    p._include_credentials = False
    item = profile(base_url=base)
    item["snapshot"]["llm"].pop("LLM_API_KEY")
    p._save_profiles([item])
    before = deepcopy(store.data)
    for _ in range(2):
        form, defaults = p.get_form()
        assert defaults["backup_action"] == "none" and defaults["backup_input"] == ""
        assert "private-parameter" not in str(form)
        if "private-parameter" in base:
            assert "请检查端点后再导出" in str(form)
        else:
            assert "mp-switch-profiles" in str(form)
    assert store.data == before


def test_corrupted_history_metadata_cannot_break_settings(plugin):
    p, store, _ = plugin
    store.save_data("profile_history_v1", [None, {}, {"count": 3}])
    assert p._backup_versions() == []
    assert p.get_form()[1]["backup_action"] == "none"
