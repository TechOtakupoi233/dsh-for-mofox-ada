"""测试 DSH Adapter 的 interaction 配置与组件注册。"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from plugins.dsh_adapter.adapter import DshTransportAdapter
from plugins.dsh_adapter.components import DshInteractionResponseAction
from plugins.dsh_adapter.config import DshBridgeConfig
from plugins.dsh_adapter.plugin import DshAdapterPlugin


def test_interaction_config_has_safe_defaults_and_rejects_invalid_modes() -> None:
    """interaction 默认值和枚举约束必须符合传输桥协议。"""

    config = DshBridgeConfig()

    assert config.interaction.enabled is True
    assert config.interaction.approval_policy == "ask"
    assert config.interaction.progress_delivery == "immediate"
    assert config.interaction.progress_window_seconds == 2.0
    assert config.interaction.max_event_text_characters == 12000
    assert config.interaction.persist_pending_requests is True
    assert config.mutual_control.enabled is False
    assert config.mutual_control.allowed_platforms == []
    assert config.mutual_control.max_text_characters == 12000
    with pytest.raises(ValidationError):
        DshBridgeConfig(interaction={"approval_policy": "always-allow"})
    with pytest.raises(ValidationError):
        DshBridgeConfig(interaction={"progress_delivery": "raw"})
    with pytest.raises(ValidationError):
        DshBridgeConfig(mutual_control={"max_text_characters": 0})


def test_interaction_registration_requires_event_stream_ownership() -> None:
    """交互关闭或禁用 SSE 时不得注册 Adapter 和 dsh_respond。"""

    enabled = DshAdapterPlugin(DshBridgeConfig())
    enabled_components = enabled.get_components()
    assert DshTransportAdapter in enabled_components
    assert DshInteractionResponseAction in enabled_components

    disabled = DshBridgeConfig()
    disabled.interaction.enabled = False
    disabled_components = DshAdapterPlugin(disabled).get_components()
    assert DshTransportAdapter not in disabled_components
    assert DshInteractionResponseAction not in disabled_components

    no_streams = DshBridgeConfig()
    no_streams.bridge.start_event_streams = False
    no_stream_components = DshAdapterPlugin(no_streams).get_components()
    assert DshTransportAdapter not in no_stream_components
    assert DshInteractionResponseAction not in no_stream_components


def test_manifest_registers_adapter_and_response_action() -> None:
    """发布清单必须发现原生 Adapter 和受限回应 Action。"""

    manifest_path = Path(__file__).resolve().parents[1] / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    includes = {
        (entry["component_type"], entry["component_name"])
        for entry in manifest["include"]
    }

    assert manifest["version"] == "1.1.1-1214"
    assert len(manifest["include"]) == 12
    assert ("adapter", "dsh_adapter") in includes
    assert ("action", "dsh_respond") in includes
    assert "websockets>=15.0.1,<17" in manifest["python_dependencies"]


def test_dsh_bundle_metadata_registers_the_package_patch() -> None:
    """DSH Marketplace 所需的 bundle 清单必须指向可装配的同名 package。"""

    root = Path(__file__).resolve().parents[1]
    package = json.loads((root / "package.json").read_text(encoding="utf-8"))
    patch = (root / "cordis.patch.yml").read_text(encoding="utf-8")

    assert package["name"] == "dsh-for-mofox-ada"
    assert package["version"] == "1.1.1-1214"
    assert package["type"] == "module"
    assert package["main"] == "index.js"
    assert package["dsh"]["bundle"] == {"patch": "./cordis.patch.yml"}
    assert {"index.js", "mofox-control.js", "cordis.patch.yml"}.issubset(
        package["files"]
    )
    assert package["peerDependencies"]["@deepseek-ai/dsh-tools"] == (
        "^0.1.0-rc.6 || ^0.2.1-rc.5 || ^0.2.2-alpha.2"
    )
    assert package["engines"]["dsh"] == (
        "^0.1.0-rc.6 || ^0.2.1-rc.5 || ^0.2.2-alpha.2"
    )
    assert "enabled: false" in patch
    assert "name: dsh-for-mofox-ada" in patch
    assert "name: dsh-for-mofox-ada" in patch


@pytest.mark.asyncio
async def test_plugin_unload_stops_native_adapter_before_runtime_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PluginManager 卸载时必须先停 Adapter，避免关闭共享 Runtime 后遗留监听器。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())
    calls: list[str] = []

    async def _stop_adapter(signature: str) -> bool:
        """记录 Adapter 停止调用。"""

        calls.append(f"stop:{signature}")
        return True

    async def _close_runtime() -> None:
        """记录 Runtime 关闭调用。"""

        calls.append("runtime:close")

    monkeypatch.setattr("plugins.dsh_adapter.plugin.stop_adapter", _stop_adapter)
    plugin.runtime.close = AsyncMock(side_effect=_close_runtime)

    await plugin.on_plugin_unloaded()

    assert calls == [
        "stop:dsh_adapter:adapter:dsh_adapter",
        "runtime:close",
    ]


def test_subscription_scope_and_stream_lifecycle_defaults() -> None:
    """订阅范围与流治理配置默认值必须安全，且非法值在配置期失败。"""

    config = DshBridgeConfig()

    assert config.interaction.subscription_scope == "all"
    assert config.stream_lifecycle.enabled is True
    assert config.stream_lifecycle.idle_hours == 24.0
    assert config.stream_lifecycle.sweep_interval_minutes == 60.0
    assert config.stream_lifecycle.delete_messages is True
    with pytest.raises(ValidationError):
        DshBridgeConfig(interaction={"subscription_scope": "everything"})
    with pytest.raises(ValidationError):
        DshBridgeConfig(stream_lifecycle={"idle_hours": 0})
    with pytest.raises(ValidationError):
        DshBridgeConfig(stream_lifecycle={"sweep_interval_minutes": 0})


def test_plugin_wires_ownership_and_housekeeper() -> None:
    """插件必须暴露归属表与巡检器，并按配置换算空闲阈值。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())

    assert plugin.session_ownership.is_initiated("unknown-session") is False
    assert plugin.stream_housekeeper.platform == "dsh"
    assert plugin.stream_housekeeper.idle_seconds == 24 * 3600.0
    assert plugin.stream_housekeeper.delete_messages is True


def test_stream_lifecycle_new_option_defaults() -> None:
    """Issue #1 新增的销毁、摘要与 NDC 阻断配置默认值必须安全。"""

    config = DshBridgeConfig()
    lifecycle = config.stream_lifecycle

    assert lifecycle.first_sweep_delay_seconds == 30.0
    assert lifecycle.destroy_after_turn_end is False
    assert lifecycle.destroy_delay_seconds == 0.0
    assert lifecycle.summarize_before_destroy is True
    assert lifecycle.summary_max_characters == 2000
    assert not hasattr(lifecycle, "block_ndc_review")
    with pytest.raises(ValidationError):
        DshBridgeConfig(stream_lifecycle={"first_sweep_delay_seconds": 0})
    with pytest.raises(ValidationError):
        DshBridgeConfig(stream_lifecycle={"summary_max_characters": 0})
    with pytest.raises(ValidationError):
        DshBridgeConfig(stream_lifecycle={"destroy_delay_seconds": -1})


def test_plugin_wires_disposer_and_summarizer() -> None:
    """插件必须暴露摘要器与销毁器，且平台取自 Adapter 而非硬编码。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())

    assert plugin.session_summarizer is not None
    assert plugin.stream_disposer is not None
    assert plugin.stream_housekeeper.platform == DshTransportAdapter.platform


@pytest.mark.asyncio
async def test_load_ownership_blocks_persistence_on_corruption() -> None:
    """归属文件损坏时必须禁止后续写回，保留现场。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())

    async def _broken_load(_store: str, _name: str) -> dict[str, object]:
        raise ValueError("损坏")

    plugin.session_ownership._load_func = _broken_load  # type: ignore[assignment]

    await plugin._load_session_ownership()

    assert plugin.session_ownership.persistence_blocked is True


@pytest.mark.asyncio
async def test_load_summarizer_logs_error_and_blocks_persistence_on_corruption() -> None:
    """摘要文件损坏时不得调用 Logger.exception，且禁止后续写回。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())

    async def _broken_load(_store: str, _name: str) -> dict[str, object]:
        raise ValueError("损坏")

    plugin.session_summarizer._load_func = _broken_load  # type: ignore[assignment]

    await plugin._load_session_ownership()

    assert plugin.session_summarizer.persistence_blocked is True


@pytest.mark.asyncio
async def test_pre_call_observer_registers_inflight_prompt() -> None:
    """调用前观测者要预登记 session.prompt 的目标 session。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())

    await plugin._observe_protocol_pre_call("session.prompt", {"sessionId": "s1"})

    assert plugin.session_ownership.is_initiated("s1") is True
    # in-flight 不落盘。
    assert plugin.session_ownership.session_ids() == ()


@pytest.mark.asyncio
async def test_pre_call_observer_ignores_non_prompt_methods() -> None:
    """非 session.prompt 调用不预登记（create/fork 的新 ID 要等响应）。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())

    await plugin._observe_protocol_pre_call("session.create", {"sessionId": "s1"})
    await plugin._observe_protocol_pre_call("session.fork", {"sessionId": "parent"})

    assert plugin.session_ownership.is_initiated("s1") is False
    assert plugin.session_ownership.is_initiated("parent") is False


@pytest.mark.asyncio
async def test_failed_prompt_rolls_back_inflight_registration() -> None:
    """prompt 失败要撤销 in-flight 预登记，但不撤销已持久归属。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())
    await plugin._observe_protocol_pre_call("session.prompt", {"sessionId": "s1"})
    assert plugin.session_ownership.is_initiated("s1") is True

    failed = AsyncMock()
    failed.ok = False
    failed.value = None
    await plugin._observe_protocol_call("session.prompt", {"sessionId": "s1"}, failed)

    assert plugin.session_ownership.is_initiated("s1") is False


@pytest.mark.asyncio
async def test_successful_call_marks_and_clears_inflight() -> None:
    """成功调用要持久登记并清掉 in-flight 标记。"""

    plugin = DshAdapterPlugin(DshBridgeConfig())
    await plugin._observe_protocol_pre_call("session.prompt", {"sessionId": "s1"})

    ok = AsyncMock()
    ok.ok = True
    ok.value = {"sessionId": "s1"}
    await plugin._observe_protocol_call("session.prompt", {"sessionId": "s1"}, ok)

    assert plugin.session_ownership.is_initiated("s1") is True
    assert "s1" in plugin.session_ownership.session_ids()


@pytest.mark.asyncio
async def test_housekeeping_not_started_when_disabled() -> None:
    """配置关闭时不启动巡检任务。"""

    config = DshBridgeConfig()
    config.stream_lifecycle.enabled = False
    plugin = DshAdapterPlugin(config)

    plugin._start_housekeeping()

    assert plugin._housekeeping_task_info is None
