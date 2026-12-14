"""仅在宿主测试引导未装配系统配置服务时，接入已隔离的测试库。"""
import pytest


@pytest.fixture(scope="package", autouse=True)
def spacecleaner_system_config():
    from app.application.configuration import (
        SystemConfigService,
        configure_system_config,
        get_configured_system_config,
        reset_system_config,
    )
    from app.db.oper.systemconfig import SystemConfigOper

    try:
        get_configured_system_config()
    except RuntimeError:
        configure_system_config(SystemConfigService(repository=SystemConfigOper()))
        try:
            yield
        finally:
            reset_system_config()
    else:
        yield
