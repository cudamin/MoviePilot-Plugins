"""覆盖宿主先停机、再移除安装记录的两个卸载入口。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import jackettbridge as module
from app.schemas.types import SystemConfigKey


def _host(monkeypatch, plugin, plugin_id):
    from app.api.endpoints import plugin as endpoint
    from app.application import scheduling
    from app.application.plugin import folders, management, routes
    from app.runtime.extensions.plugin.admission import PluginMutationAdmission
    from app.runtime.extensions.plugin.lifecycle import PluginLifecycle
    from app.runtime.extensions.plugin.manager import PluginManager

    # 保留真实的 stop、hook、注销及二次 stop，隔离宿主其余副作用。
    manager = Mock()
    manager.plugins = {plugin_id: type(plugin)}
    manager.get_plugin_instance.return_value = plugin.is_clone
    manager.get_plugin_source_instances.return_value = []
    manager._plugin_lifecycle = PluginLifecycle(
        classes=manager.plugins, running={plugin_id: plugin}, load_plugins=Mock(),
        loadable_plugins=Mock(), plugin_config=Mock(), auth_checker=Mock(),
        clear_modules=Mock(), clear_tools=Mock(), enable_events=Mock(), disable_events=Mock(),
        runtime_status_writer=Mock(), runtime_compatible=Mock(), database=Mock(),
        log=module.logger, event_sender=Mock(),
    )
    manager.mutation = PluginMutationAdmission(manager._plugin_lifecycle.activity).hold
    manager.stop = lambda pid: PluginManager.stop(manager, pid)
    manager.remove_plugin = lambda pid: PluginManager.remove_plugin(manager, pid)
    config = {SystemConfigKey.UserInstalledPlugins: [plugin_id],
              SystemConfigKey.IndexerSites: [1, 2], SystemConfigKey.RssSites: [1, 2]}

    def update(key, fn):
        _, config[key] = fn(config[key])

    async def async_update(key, fn):
        update(key, fn)

    plugin.systemconfig = SimpleNamespace(get=config.get, set=config.__setitem__,
                                          update_atomically=update, async_update_atomically=async_update)
    for owner in (endpoint, management, module):
        monkeypatch.setattr(owner, "get_configured_system_config", lambda: plugin.systemconfig)
    for owner in (endpoint, management):
        monkeypatch.setattr(owner, "get_plugin_manager", lambda: manager)
    for owner, name in [(folders, "remove_plugin_from_folders"), (routes, "remove_plugin_api"),
                        (scheduling, "remove_plugin_job")]:
        monkeypatch.setattr(owner, name, Mock())
        monkeypatch.setattr(endpoint, name, Mock())
    return manager, config


@pytest.mark.parametrize("clone", [False, True])
@pytest.mark.parametrize("action", ["endpoint", "runtime", "reload"])
def test_uninstall_cleans_only_own_sites(monkeypatch, plugin, clone, action):
    from app.api.endpoints.plugin import uninstall_plugin
    from app.application.plugin.management import uninstall_plugin_runtime

    pid = "JackettBridgeCopy" if clone else "JackettBridge"
    plugin.plugin_instance_id = pid
    plugin.is_clone = clone
    manager, config = _host(monkeypatch, plugin, pid)
    own = plugin._JackettBridge__build_domain("a")
    other = "jackett-a.extend" if clone else "jackett-a.123.instance.extend"
    for domain in (own, other):
        plugin.site_oper.add(name="A", domain=domain)
    if action == "reload":
        # 普通停机不应因安装列表缺失而触发卸载清理。
        config[SystemConfigKey.UserInstalledPlugins] = []
        assert manager.stop(pid) is not False
        assert plugin.site_oper.deleted == []
        return
    if action == "endpoint":
        assert uninstall_plugin(pid).success
    else:
        asyncio.run(uninstall_plugin_runtime(pid))
    assert config[SystemConfigKey.UserInstalledPlugins] == []
    assert plugin.site_oper.deleted == [1]
    assert set(plugin.site_oper.sites) == {other}
    assert config[SystemConfigKey.IndexerSites] == config[SystemConfigKey.RssSites] == [2]
