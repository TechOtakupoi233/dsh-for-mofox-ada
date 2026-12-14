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

from .adapter import DshInteractionResponder, DshTransportAdapter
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
from .config import DshBridgeConfig
from .interactions import DshInteractionRegistry
from .operations import DshOperationDispatcher
from .router import DshAdapterRouter
from .runtime import DshBridgeRuntime, DshRuntimeOptions
from .service import DshAdapterService
from .session_ownership import DshSessionOwnership, extract_initiated_session_ids
from .stream_disposal import DshSessionSummarizer, DshStreamDisposer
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
    plugin_version = "1.1.1-1214"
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
        self.runtime.protocol.set_pre_call_observer(self._observe_protocol_pre_call)
        lifecycle = resolved_config.stream_lifecycle
        self.session_summarizer = DshSessionSummarizer(
            max_characters=lifecycle.summary_max_characters
        )
        self.stream_housekeeper = DshStreamHousekeeper(
            platform=DshTransportAdapter.platform,
            idle_seconds=lifecycle.idle_hours * 3600.0,
            delete_messages=lifecycle.delete_messages,
            ownership=self.session_ownership,
            protected_session_ids=self._pending_session_ids,
            summarizer=self.session_summarizer,
            summarize_before_destroy=lifecycle.summarize_before_destroy,
        )
        self.stream_disposer = DshStreamDisposer(
            platform=DshTransportAdapter.platform,
            delete_messages=lifecycle.delete_messages,
            summarize=lifecycle.summarize_before_destroy,
            summarizer=self.session_summarizer,
            is_session_protected=self._is_session_protected,
            ownership=self.session_ownership,
        )
        self._housekeeping_task_info: Any | None = None

    async def _observe_protocol_pre_call(
        self,
        method: str,
        payload: dict[str, Any],
    ) -> None:
        """在 RPC 发出前预登记 in-flight 的 ``session.prompt`` 目标会话。

        DSH 可能在 HTTP 响应返回前就经 WebSocket 推送早期事件；只靠响应后
        登记会让这些事件在 ``mofox_initiated`` 范围下被误丢弃。仅处理调用
        前已知 ``sessionId`` 的 ``session.prompt``，``create`` / ``fork`` 的
        新会话 ID 要等响应，无法预登记。
        """

        if method != "session.prompt" or not isinstance(payload, dict):
            return
        for key in ("sessionId", "session_id"):
            raw = payload.get(key)
            if isinstance(raw, str) and raw.strip():
                self.session_ownership.mark_inflight(raw.strip())
                return

    async def _observe_protocol_call(
        self,
        method: str,
        payload: dict[str, Any],
        result: Any,
    ) -> None:
        """把 MoFox 侧成功的会话动作登记为「MoFox 主动发起」的 session。

        ``method`` 已由协议层 :func:`canonical_method_name` 归一为点分名。
        调用失败时回滚此前预登记的 in-flight session（仅当它此前未归属）。
        """

        ok = bool(getattr(result, "ok", False))
        session_ids = extract_initiated_session_ids(
            method,
            payload,
            ok=ok,
            value=getattr(result, "value", None),
        )
        for session_id in session_ids:
            await self.session_ownership.mark(session_id, source=method)
            self.session_ownership.discard_inflight(session_id)
        if not ok and method == "session.prompt" and isinstance(payload, dict):
            for key in ("sessionId", "session_id"):
                raw = payload.get(key)
                if isinstance(raw, str) and raw.strip():
                    # in-flight 是独立集合，撤销它不影响已持久化的归属记录。
                    self.session_ownership.discard_inflight(raw.strip())
                    return

    async def _pending_session_ids(self) -> list[str]:
        """返回存在 pending 交互的 session ID，供消息流清理跳过。"""

        pending = await self.interaction_registry.list_pending()
        return [item.session_id for item in pending]

    async def _is_session_protected(self, session_id: str) -> bool:
        """判断指定 session 是否仍有 pending 交互。"""

        return bool(await self.interaction_registry.list_pending(session_id))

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
        """加载 session 归属记录；数据损坏时明确报错并禁止后续写回。

        损坏时**不能**静默按空表启动后继续写：首次 ``mark`` 会用只有 1 条
        记录的新表覆盖掉损坏的原文件，彻底销毁排查与恢复的可能。
        """

        try:
            await self.session_summarizer.load()
        except Exception as exc:
            self.session_summarizer.block_persistence()
            logger.error(
                "DSH 会话摘要加载失败：已禁止后续写回以保留损坏现场；"
                f"后续摘要不会覆盖历史记录: {exc}",
                exc_info=True,
            )
        try:
            await self.session_ownership.load()
        except Exception as exc:
            self.session_ownership.block_persistence()
            logger.error(
                "DSH session 归属记录加载失败：已禁止后续写回以保留损坏现场。"
                "mofox_initiated 范围下历史会话将无法匹配，请修复或备份后删除 "
                f"session_ownership.json 再重启插件: {exc}",
                exc_info=True,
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
            self.stream_housekeeper.run(
                lifecycle.sweep_interval_minutes * 60.0,
                first_delay_seconds=lifecycle.first_sweep_delay_seconds,
            ),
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
