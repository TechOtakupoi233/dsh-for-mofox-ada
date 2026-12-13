"""DSH Adapter 插件入口。"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any, cast

from src.app.plugin_system.api.adapter_api import stop_adapter
from src.app.plugin_system.api.log_api import get_logger
from src.app.plugin_system.base import BasePlugin, register_plugin
from src.kernel.concurrency import get_task_manager

from .components import (
    DshAdapterCommand,
    DshHeadlessAction,
    DshInteractionResponseAction,
    DshModelSwitchAction,
    DshOperateAction,
    DshPresetSwitchAction,
    DshQueryTool,
    DshRpcAction,
)
from .adapter import DshInteractionResponder, DshTransportAdapter
from .config import DshBridgeConfig
from .interactions import DshInteractionRegistry
from .operations import DshOperationDispatcher
from .router import DshAdapterRouter
from .runtime import DshBridgeRuntime, DshRuntimeOptions
from .service import DshAdapterService
from .session_ownership import DshSessionOwnership, extract_initiated_session_ids
from .stream_housekeeping import DshStreamHousekeeper

logger = get_logger("dsh_adapter", display="DSH Adapter")


async def _load_without_persistence(
    _store: str,
    _name: str,
) -> dict[str, Any] | None:
    """为关闭持久化的交互 registry 返回空状态。"""

    return None


async def _save_without_persistence(
    _store: str,
    _name: str,
    _data: dict[str, Any],
) -> None:
    """关闭 pending 持久化时丢弃保存请求。"""


@register_plugin
class DshAdapterPlugin(BasePlugin):
    """让 Neo-MoFox 完整调用和管理 DeepSeek Harness。"""

    plugin_name = "dsh_adapter"
    plugin_description = "DeepSeek Harness 全能力适配器"
    plugin_version = "1.1.1-1213"
    configs = [DshBridgeConfig]

    def __init__(self, config: DshBridgeConfig | None = None) -> None:
        """初始化共享 DSH 运行时与操作分派器。"""

        resolved_config = config or DshBridgeConfig()
        super().__init__(resolved_config)
        bridge = resolved_config.bridge
        self.runtime = DshBridgeRuntime(
            DshRuntimeOptions(
                dsh_command=bridge.dsh_command,
                dsh_home=self._resolve_path(bridge.dsh_home),
                default_workspace=self._resolve_path(bridge.default_workspace),
                web_base_url=bridge.web_base_url,
                protocol_mode=bridge.protocol_mode,
                web_token=bridge.web_token,
                adopt_external_web=bridge.adopt_external_web,
                attach_manage_lifecycle=bridge.attach_manage_lifecycle,
                default_timeout=bridge.default_timeout_seconds,
                max_timeout=bridge.max_timeout_seconds,
                max_response_bytes=bridge.max_response_bytes,
                process_output_bytes=bridge.process_output_bytes,
                event_buffer_size=bridge.event_buffer_size,
                allow_arbitrary_data_paths=bridge.allow_arbitrary_data_paths,
                allow_sensitive_data=bridge.allow_sensitive_data,
            )
        )
        self.dispatcher = DshOperationDispatcher(self.runtime)
        if resolved_config.interaction.persist_pending_requests:
            self.interaction_registry = DshInteractionRegistry()
        else:
            self.interaction_registry = DshInteractionRegistry(
                load_func=_load_without_persistence,
                save_func=_save_without_persistence,
            )
        self.interaction_responder = DshInteractionResponder(
            self.runtime,
            self.interaction_registry,
            approval_policy=resolved_config.interaction.approval_policy,
        )
        self.session_ownership = DshSessionOwnership()
        self.runtime.protocol.set_call_observer(self._observe_protocol_call)
        lifecycle = resolved_config.stream_lifecycle
        self.stream_housekeeper = DshStreamHousekeeper(
            idle_seconds=lifecycle.idle_hours * 3600.0,
            delete_messages=lifecycle.delete_messages,
            ownership=self.session_ownership,
            protected_session_ids=self._pending_session_ids,
        )
        self._housekeeping_task_info: Any | None = None

    async def _observe_protocol_call(
        self,
        method: str,
        payload: dict[str, Any],
        result: Any,
    ) -> None:
        """把 MoFox 侧成功的会话动作登记为「MoFox 主动发起」的 session。"""

        session_ids = extract_initiated_session_ids(
            method,
            payload,
            ok=bool(getattr(result, "ok", False)),
            value=getattr(result, "value", None),
        )
        for session_id in session_ids:
            await self.session_ownership.mark(session_id, source=method)

    async def _pending_session_ids(self) -> list[str]:
        """返回存在 pending 交互的 session ID，供消息流清理跳过。"""

        pending = await self.interaction_registry.list_pending()
        return [item.session_id for item in pending]

    @staticmethod
    def _resolve_path(raw_path: str) -> Path:
        """展开环境变量和用户目录并返回绝对路径。"""

        return Path(os.path.expandvars(os.path.expanduser(raw_path))).resolve()

    def get_components(self) -> list[type]:
        """按配置返回 Service、命令、Router 与 LLM 组件。"""

        config = cast(DshBridgeConfig, self.config)
        if not config.bridge.enabled:
            return []
        components: list[type] = [DshAdapterService, DshAdapterCommand]
        interaction_enabled = (
            config.interaction.enabled and config.bridge.start_event_streams
        )
        if interaction_enabled:
            components.extend([DshTransportAdapter, DshInteractionResponseAction])
        if config.router.enabled:
            components.append(DshAdapterRouter)
        if config.llm.expose_tools:
            components.append(DshQueryTool)
        if config.llm.expose_actions:
            components.extend(
                [
                    DshHeadlessAction,
                    DshModelSwitchAction,
                    DshPresetSwitchAction,
                    DshRpcAction,
                    DshOperateAction,
                ]
            )
        return components

    async def on_plugin_loaded(self) -> None:
        """加载 pending 状态并可选启动 DSH Web。"""

        config = cast(DshBridgeConfig, self.config)
        if not config.bridge.enabled:
            logger.info("DSH Adapter 已在配置中关闭")
            return
        await self.interaction_registry.load()
        await self._load_session_ownership()
        self._start_housekeeping()
        try:
            if config.bridge.auto_start_web:
                result = await self.runtime.ensure_web(
                    start_timeout=config.bridge.web_start_timeout_seconds
                )
                logger.info(f"DSH Web 已就绪: {result['host']}")
            else:
                result = await self.runtime.protocol.call("host.describe", {})
                logger.info(f"DSH Web 探测结果: {result.to_dict()}")
        except Exception as exc:
            logger.warning(f"DSH Web 当前不可用，CLI 与数据通道仍可使用: {exc}")
            return

        if config.bridge.start_event_streams and not config.interaction.enabled:
            for stream_name in ("mux", "host"):
                await self.runtime.start_event_stream(stream_name)
            logger.info("DSH mux 与 host 事件流订阅已启动")

    async def on_plugin_unloaded(self) -> None:
        """关闭事件流、HTTP 客户端和桥启动的 DSH 子进程。"""

        config = cast(DshBridgeConfig, self.config)
        await self._stop_housekeeping()
        if config.interaction.enabled and config.bridge.start_event_streams:
            signature = f"{self.plugin_name}:adapter:{DshTransportAdapter.name}"
            if not await stop_adapter(signature):
                logger.warning(f"DSH Adapter 停止失败或未启动: {signature}")
        await self.runtime.close()
        logger.info("DSH Adapter 运行时已关闭")

    async def _load_session_ownership(self) -> None:
        """加载 session 归属记录；数据损坏时降级为空表并告警。"""

        try:
            await self.session_ownership.load()
        except Exception as exc:
            logger.warning(
                f"DSH session 归属记录加载失败，已按空表启动: {exc}"
            )

    def _start_housekeeping(self) -> None:
        """按配置启动消息流巡检后台任务。"""

        config = cast(DshBridgeConfig, self.config)
        lifecycle = config.stream_lifecycle
        if not lifecycle.enabled:
            logger.info("DSH 消息流自动清理已在配置中关闭")
            return
        if self._housekeeping_task_info is not None:
            return
        self._housekeeping_task_info = get_task_manager().create_task(
            self.stream_housekeeper.run(lifecycle.sweep_interval_minutes * 60.0),
            name="dsh-stream-housekeeping",
            daemon=True,
        )
        logger.info(
            "DSH 消息流自动清理已启动: "
            f"idle_hours={lifecycle.idle_hours}, "
            f"interval_minutes={lifecycle.sweep_interval_minutes}, "
            f"delete_messages={lifecycle.delete_messages}"
        )

    async def _stop_housekeeping(self) -> None:
        """取消并等待消息流巡检后台任务。"""

        task_info = self._housekeeping_task_info
        self._housekeeping_task_info = None
        if task_info is None:
            return
        task_manager = get_task_manager()
        task_manager.cancel_task(task_info.task_id)
        if task_info.task is not None:
            await asyncio.gather(task_info.task, return_exceptions=True)


__all__ = ["DshAdapterPlugin"]
