"""Neo-MoFox 原生 DSH Transport Adapter。"""

from __future__ import annotations

import asyncio
import copy
import math
import time
from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import uuid4

from mofox_wire import CoreSink, MessageEnvelope
from mofox_wire.types import UserRole
from src.app.plugin_system.api.log_api import get_logger
from src.core.components import BaseAdapter
from src.core.components.types import PlatformSendResult
from src.kernel.concurrency import get_task_manager

from .event_messages import (
    DshProgressAggregator,
    ProgressDeliveryMode,
    RenderedDshEvent,
    render_dsh_event,
)
from .interaction_codec import (
    build_approval_response,
    build_question_cancellation,
    build_question_response,
)
from .interactions import DshInteractionRegistry, DshPendingInteraction
from .runtime import DshBridgeRuntime, DshRuntimeEvent
from .session_ownership import DshSessionOwnership

if TYPE_CHECKING:
    from src.core.components.base.plugin import BasePlugin

_logger = get_logger("dsh_adapter.adapter", display="DSH Transport Adapter")
_EVENT_STREAMS: tuple[str, str] = ("mux", "host")
ApprovalPolicy = Literal["ask", "autonomous", "reject"]
InteractionActor = Literal["bot", "owner", "service"]
SubscriptionScope = Literal["all", "mofox_initiated"]
_SUBSCRIPTION_SCOPES: frozenset[str] = frozenset({"all", "mofox_initiated"})


def _extract_target_session_id(envelope: MessageEnvelope) -> str:
    """从 DSH 私聊 outgoing envelope 取得目标 session ID。"""

    message_info = envelope.get("message_info")
    if not isinstance(message_info, dict):
        raise ValueError("DSH 出站消息缺少 message_info")
    if message_info.get("platform") != "dsh":
        raise ValueError("DSH 出站消息的 platform 必须为 dsh")
    if message_info.get("group_info") is not None:
        raise ValueError("DSH Adapter 仅支持私聊 session 目标")
    user_info = message_info.get("user_info")
    if not isinstance(user_info, dict):
        raise ValueError("DSH 出站消息缺少私聊 user_info")
    session_id = user_info.get("user_id")
    if not isinstance(session_id, str) or not session_id:
        raise ValueError("DSH 出站消息缺少目标 session_id")
    return session_id


def _extract_text_content(envelope: MessageEnvelope) -> list[dict[str, str]]:
    """提取 text 段并拒绝 DSH session.prompt 不支持的媒体段。"""

    raw_segments = envelope.get("message_segment")
    if isinstance(raw_segments, dict):
        segments: list[Any] = [raw_segments]
    elif isinstance(raw_segments, list):
        segments = raw_segments
    else:
        raise ValueError("DSH 出站消息缺少 message_segment")
    content: list[dict[str, str]] = []
    for segment in segments:
        if not isinstance(segment, dict):
            raise ValueError("DSH 出站消息包含无效 segment")
        segment_type = segment.get("type")
        if segment_type in {"reply", "at"}:
            continue
        if segment_type != "text":
            raise ValueError(f"DSH session.prompt 不支持 segment: {segment_type!r}")
        text = segment.get("data")
        if not isinstance(text, str):
            raise ValueError("DSH text segment 的 data 必须是字符串")
        content.append({"type": "text", "text": text})
    if not content:
        raise ValueError("DSH 出站消息必须包含至少一个 text segment")
    return content


def _rpc_failure_message(error: dict[str, Any] | None) -> str:
    """将 DSH RPC 业务错误转为稳定的 PlatformSendResult 错误文本。"""

    details = error if isinstance(error, dict) else {}
    code = details.get("code")
    message = details.get("message")
    safe_code = code if isinstance(code, str) and code else "unknown-error"
    safe_message = (
        message
        if isinstance(message, str) and message
        else "DSH session.prompt failed"
    )
    return f"{safe_code}: {safe_message}"


class DshInteractionResponder:
    """以 registry 事务方式向 DSH 回答问题或审批请求。"""

    def __init__(
        self,
        runtime: DshBridgeRuntime,
        registry: DshInteractionRegistry,
        *,
        approval_policy: ApprovalPolicy = "ask",
    ) -> None:
        """初始化共享 Runtime、pending registry 和审批权限策略。"""

        if approval_policy not in {"ask", "autonomous", "reject"}:
            raise ValueError(f"未知 approval_policy: {approval_policy!r}")
        self._runtime = runtime
        self._registry = registry
        self._approval_policy = approval_policy

    async def respond_question(
        self,
        rpc_id: str,
        answers: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """提交结构化问题答案，并仅在 DSH 接受后结束 pending。"""

        return await self._respond(
            rpc_id,
            expected_kind="question",
            build_result=lambda interaction: build_question_response(
                interaction, answers
            ),
        )

    async def cancel_question(self, rpc_id: str) -> dict[str, Any]:
        """取消 pending question，保留畸形题面的协议逃生通道。"""

        return await self._respond(
            rpc_id,
            expected_kind="question",
            build_result=build_question_cancellation,
        )

    async def respond_approval(
        self,
        rpc_id: str,
        outcome: str,
        *,
        actor: InteractionActor,
    ) -> dict[str, Any]:
        """按审批策略和调用方身份提交单次审批结果。"""

        self._check_approval_permission(outcome, actor)
        return await self._respond(
            rpc_id,
            expected_kind="approval",
            build_result=lambda interaction: build_approval_response(interaction, outcome),
        )

    async def auto_reject_approval(self, rpc_id: str) -> dict[str, Any] | None:
        """在 reject 策略下自动拒绝首次出现的 pending approval。"""

        if self._approval_policy != "reject":
            return None
        try:
            return await self.respond_approval(rpc_id, "rejected", actor="bot")
        except KeyError:
            return None

    def _check_approval_permission(
        self,
        outcome: str,
        actor: InteractionActor,
    ) -> None:
        """拒绝不符合当前审批策略或未知调用方的 allowed-once 请求。"""

        if actor not in {"bot", "owner", "service"}:
            raise ValueError(f"未知审批 actor: {actor!r}")
        if outcome != "allowed-once":
            return
        if self._approval_policy == "autonomous":
            return
        if self._approval_policy == "ask" and actor == "owner":
            return
        raise PermissionError(
            f"approval_policy={self._approval_policy!r} 不允许 actor={actor!r} "
            "提交 allowed-once"
        )

    async def _respond(
        self,
        rpc_id: str,
        *,
        expected_kind: Literal["question", "approval"],
        build_result: Callable[[DshPendingInteraction], dict[str, Any]],
    ) -> dict[str, Any]:
        """执行 pending -> responding -> accepted terminal state 的响应事务。"""

        interaction = await self._registry.get_pending(rpc_id)
        if interaction.kind != expected_kind:
            raise ValueError(
                f"交互 {rpc_id!r} 的 kind 为 {interaction.kind!r}，"
                f"不能按 {expected_kind!r} 响应"
            )
        result = build_result(interaction)
        await self._registry.mark_responding(rpc_id)
        try:
            receipt = await self._runtime.protocol.respond(rpc_id, result)
        except BaseException:
            await self._registry.mark_pending(rpc_id)
            raise
        if not isinstance(receipt, dict) or receipt.get("accepted") is not True:
            reason = receipt.get("reason") if isinstance(receipt, dict) else None
            if reason == "not-pending":
                await self._registry.mark_stale(rpc_id)
                return self._result_record(interaction, False, "stale", receipt)
            await self._registry.mark_pending(rpc_id)
            raise ValueError(f"DSH 未接受交互响应: {receipt!r}")
        await self._registry.mark_resolved(rpc_id)
        return self._result_record(interaction, True, "resolved", receipt)

    @staticmethod
    def _result_record(
        interaction: DshPendingInteraction,
        accepted: bool,
        state: str,
        receipt: dict[str, Any],
    ) -> dict[str, Any]:
        """返回不含题面或凭据的结构化响应审计结果。"""

        return {
            "rpc_id": interaction.rpc_id,
            "session_id": interaction.session_id,
            "kind": interaction.kind,
            "accepted": accepted,
            "state": state,
            "receipt": receipt,
        }


class DshTransportAdapter(BaseAdapter):
    """把每个 DSH session 映射为一条 Neo-MoFox 私聊流。"""

    name = "dsh_adapter"
    adapter_name = name
    adapter_version = "1.1.1-1214"
    description = "DeepSeek Harness 原生传输适配器"
    platform = "dsh"

    def __init__(
        self,
        core_sink: CoreSink | None,
        plugin: BasePlugin | None = None,
        *,
        runtime: DshBridgeRuntime | None = None,
        interaction_registry: DshInteractionRegistry | None = None,
        interaction_responder: DshInteractionResponder | None = None,
        max_event_characters: int | None = None,
        progress_delivery: ProgressDeliveryMode | None = None,
        aggregation_window_seconds: float | None = None,
        flush_interval_seconds: float = 0.5,
        flush_on_unload: bool = True,
        start_event_streams: bool | None = None,
        subscription_scope: SubscriptionScope | None = None,
        session_ownership: DshSessionOwnership | None = None,
        stream_disposer: Any | None = None,
        destroy_after_turn_end: bool | None = None,
        destroy_delay_seconds: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        **kwargs: Any,
    ) -> None:
        """初始化共享 Runtime、pending registry 与事件渲染状态。"""

        super().__init__(cast(CoreSink, core_sink), plugin=plugin, **kwargs)
        resolved_runtime = runtime or getattr(plugin, "runtime", None)
        resolved_registry = interaction_registry or getattr(
            plugin, "interaction_registry", None
        )
        if resolved_runtime is None:
            raise ValueError("DshTransportAdapter 需要共享 runtime")
        if resolved_registry is None:
            raise ValueError("DshTransportAdapter 需要 interaction_registry")
        plugin_config = getattr(plugin, "config", None)
        interaction_config = getattr(plugin_config, "interaction", None)
        bridge_config = getattr(plugin_config, "bridge", None)
        resolved_max_characters = (
            max_event_characters
            if max_event_characters is not None
            else getattr(interaction_config, "max_event_text_characters", 12000)
        )
        resolved_delivery = (
            progress_delivery
            if progress_delivery is not None
            else getattr(interaction_config, "progress_delivery", "aggregate")
        )
        resolved_window = (
            aggregation_window_seconds
            if aggregation_window_seconds is not None
            else getattr(interaction_config, "progress_window_seconds", 2.0)
        )
        resolved_start_streams = (
            start_event_streams
            if start_event_streams is not None
            else getattr(bridge_config, "start_event_streams", True)
        )
        resolved_scope = (
            subscription_scope
            if subscription_scope is not None
            else getattr(interaction_config, "subscription_scope", "all")
        )
        if resolved_scope not in _SUBSCRIPTION_SCOPES:
            raise ValueError(f"未知 subscription_scope: {resolved_scope!r}")
        resolved_ownership = (
            session_ownership
            if session_ownership is not None
            else getattr(plugin, "session_ownership", None)
        )
        if resolved_scope == "mofox_initiated" and resolved_ownership is None:
            # fail-fast：缺归属表时静默放行会无声恢复全量订阅，违背止血目标。
            raise ValueError(
                "subscription_scope='mofox_initiated' 必须提供 session_ownership"
            )
        if resolved_max_characters <= 0:
            raise ValueError("max_event_characters 必须大于 0")
        self.runtime = resolved_runtime
        self.interaction_registry = resolved_registry
        self.interaction_responder = interaction_responder or getattr(
            plugin, "interaction_responder", None
        )
        self._max_event_characters = resolved_max_characters
        if flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds 必须大于 0")
        self._progress_delivery = resolved_delivery
        self._aggregation_window_seconds = resolved_window
        self._flush_interval_seconds = flush_interval_seconds
        self._flush_on_unload = flush_on_unload
        self._start_event_streams = resolved_start_streams
        self._subscription_scope: SubscriptionScope = resolved_scope
        self._session_ownership = resolved_ownership
        self._stream_disposer = stream_disposer or getattr(plugin, "stream_disposer", None)
        self._destroy_after_turn_end = (
            destroy_after_turn_end
            if destroy_after_turn_end is not None
            else getattr(getattr(plugin_config, "stream_lifecycle", None), "destroy_after_turn_end", False)
        )
        resolved_destroy_delay = (
            destroy_delay_seconds
            if destroy_delay_seconds is not None
            else getattr(getattr(plugin_config, "stream_lifecycle", None), "destroy_delay_seconds", 0.0)
        )
        if (
            isinstance(resolved_destroy_delay, bool)
            or not isinstance(resolved_destroy_delay, (int, float))
            or not math.isfinite(float(resolved_destroy_delay))
            or float(resolved_destroy_delay) < 0
        ):
            raise ValueError("destroy_delay_seconds 必须是大于等于 0 的有限数值")
        self._destroy_delay_seconds = float(resolved_destroy_delay)
        self._clock = clock
        self._aggregator = DshProgressAggregator(
            delivery_mode=resolved_delivery,
            window_seconds=resolved_window,
            clock=clock,
        )
        self._progress_session_ids: set[str] = set()
        self._listener_id: str | None = None
        self._flush_task_info: Any | None = None
        self._dispose_task_infos: dict[str, Any] = {}

    async def on_adapter_loaded(self) -> None:
        """注册 Runtime 监听器后按 mux、host 顺序启动两条 WebSocket 流。"""

        _logger.info("DSH Transport Adapter 正在启动")
        listener_added = False
        started_streams: list[str] = []
        if self._listener_id is None:
            self._listener_id = self.runtime.add_event_listener(
                self._handle_runtime_event
            )
            listener_added = True
        try:
            if self._start_event_streams:
                for stream_name in _EVENT_STREAMS:
                    was_running = bool(
                        self.runtime.event_stream_status(stream_name).get("running")
                    )
                    await self.runtime.start_event_stream(stream_name)
                    if not was_running:
                        started_streams.append(stream_name)
            if self._flush_task_info is None:
                self._flush_task_info = get_task_manager().create_task(
                    self._flush_loop(),
                    name="dsh-adapter-progress-flush",
                    daemon=True,
                )
            _logger.info(
                "DSH Transport Adapter 已启动: "
                f"listener={self._listener_id}, streams={_EVENT_STREAMS}"
            )
        except BaseException:
            for stream_name in reversed(started_streams):
                await self.runtime.stop_event_stream(stream_name)
            if listener_added and self._listener_id is not None:
                self.runtime.remove_event_listener(self._listener_id)
                self._listener_id = None
            raise

    async def on_adapter_unloaded(self) -> None:
        """停止事件流并移除监听器，但不关闭共享 Runtime 或 HTTP 客户端。"""

        _logger.info("DSH Transport Adapter 正在停止")
        await self._cancel_flush_task()
        await self._cancel_pending_dispose_tasks()
        try:
            await self.runtime.stop_event_stream("mux")
        finally:
            try:
                await self.runtime.stop_event_stream("host")
            finally:
                try:
                    if self._flush_on_unload:
                        await self.flush_due(force=True)
                finally:
                    if self._listener_id is not None:
                        self.runtime.remove_event_listener(self._listener_id)
                        self._listener_id = None
        _logger.info("DSH Transport Adapter 已停止")

    async def health_check(self) -> bool:
        """确认协议层探测成功且事件流均处于运行状态。"""

        try:
            result = await self.runtime.protocol.call("host.describe", {})
            if result.ok is not True:
                result = await self.runtime.protocol.call("settings.describe", {})
            if result.ok is not True:
                return False
            return all(
                bool(self.runtime.event_stream_status(name).get("running"))
                for name in _EVENT_STREAMS
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _logger.warning(f"DSH Adapter 健康检查失败: {exc}")
            return False

    async def reconnect(self) -> None:
        """只恢复未运行的事件流，保持现有 Runtime 监听器不变。"""

        if not self._start_event_streams:
            return
        for name in _EVENT_STREAMS:
            status = self.runtime.event_stream_status(name)
            if not status.get("running"):
                await self.runtime.start_event_stream(name)

    async def flush_due(self, *, now: float | None = None, force: bool = False) -> int:
        """发送到期或强制取出的进度摘要，并返回发送条数。"""

        rendered_events: list[RenderedDshEvent]
        if force:
            rendered_events = []
            for session_id in tuple(self._progress_session_ids):
                summary = self._aggregator.flush_session(session_id)
                if summary is not None:
                    rendered_events.append(summary)
                self._progress_session_ids.discard(session_id)
        else:
            rendered_events = self._aggregator.flush_due(
                self._clock() if now is None else now
            )
            for rendered in rendered_events:
                self._progress_session_ids.discard(rendered.session_id)
        for rendered in rendered_events:
            _logger.debug(
                "投递 DSH 进度摘要: "
                f"session_id={rendered.session_id!r}, message_id={rendered.message_id!r}"
            )
            await self.on_platform_message(rendered)
        return len(rendered_events)

    @property
    def listener_id(self) -> str | None:
        """返回当前 Runtime 监听器 ID，供生命周期检查使用。"""

        return self._listener_id

    @property
    def subscription_scope(self) -> SubscriptionScope:
        """返回当前事件订阅范围：``all`` 或 ``mofox_initiated``。"""

        return self._subscription_scope

    def _accepts_session(self, session_id: Any) -> bool:
        """按订阅范围判断是否放行该 session 的**入站**事件。

        ``all`` 放行全部事件；``mofox_initiated`` 只放行已由 MoFox 侧主动
        发起（``session.create`` / ``session.fork`` / ``session.prompt`` /
        ``subagent.prompt``）的 session。

        构造期已保证 ``mofox_initiated`` 必定持有 ``session_ownership``，因此
        这里不存在静默降级为全量放行的路径。
        """

        if self._subscription_scope == "all":
            return True
        if not isinstance(session_id, str) or not session_id:
            return False
        assert self._session_ownership is not None  # 构造期已校验
        return self._session_ownership.is_initiated(session_id)

    async def from_platform_message(
        self,
        raw: RenderedDshEvent,
    ) -> MessageEnvelope:
        """把已脱敏的 DSH 事件转换为标准 incoming envelope。"""

        received_at = datetime.fromisoformat(raw.received_at)
        if received_at.tzinfo is None:
            raise ValueError("received_at 必须包含时区")
        envelope: dict[str, Any] = {
            "direction": "incoming",
            "message_info": {
                "platform": self.platform,
                "message_id": raw.message_id,
                "time": received_at.timestamp(),
                "message_type": "message",
                "user_info": {
                    "platform": self.platform,
                    "role": UserRole.MEMBER,
                    "user_id": raw.session_id,
                    "user_nickname": f"DSH {raw.session_id[:8]}",
                },
                "extra": copy.deepcopy(raw.extra),
            },
            "message_segment": [{"type": "text", "data": raw.text}],
            "raw_message": copy.deepcopy(raw.raw_message),
        }
        return cast(MessageEnvelope, envelope)

    async def _handle_runtime_event(self, event: DshRuntimeEvent) -> None:
        """渲染 Runtime 事件，注册交互并投递首次出现的入站消息。"""

        payload = event.message.get("payload")
        payload_type = payload.get("type") if isinstance(payload, dict) else None
        session_id = payload.get("sessionId") if isinstance(payload, dict) else None
        _logger.debug(
            "处理 DSH Runtime 事件: "
            f"stream={event.stream}, sequence={event.sequence}, "
            f"payload_type={payload_type!r}, session_id={session_id!r}"
        )
        # 生命周期收口必须先于订阅过滤：用户从 all 切到 mofox_initiated 后，
        # 外部 session 残留的 pending 记录仍要能被 removed / resolved 事件清掉，
        # 否则 interaction_registry 会永久残留 pending，进而让巡检永远保护该流。
        is_removed = await self._settle_session_lifecycle(payload, payload_type, session_id)
        if is_removed:
            return
        if not self._accepts_session(session_id):
            _logger.debug(
                "DSH 事件未订阅（非 MoFox 主动发起的 session），已丢弃: "
                f"stream={event.stream}, sequence={event.sequence}, "
                f"payload_type={payload_type!r}, session_id={session_id!r}"
            )
            return
        await self._deliver_runtime_event(event, payload, payload_type)

    async def _settle_session_lifecycle(
        self,
        payload: Any,
        payload_type: Any,
        session_id: Any,
    ) -> bool:
        """收口 session / 交互生命周期状态；返回 True 表示事件应就此结束。

        状态清理（pending 交互与归属记录）**先于**订阅过滤执行，保证切换订阅
        范围后外部会话的残留记录仍能被清掉。``removed`` 类事件到此为止；
        ``resolved`` 类事件只做清理，之后仍按订阅范围决定是否渲染投递——
        因此未订阅 session 的 resolved 帧不会产生入站消息。
        """

        if payload_type in {"host/session-removed", "api-session/removed"}:
            if isinstance(session_id, str) and session_id:
                self._cancel_pending_dispose(session_id)
                if self._stream_disposer is not None:
                    self._stream_disposer.discard_session(session_id)
                await self.interaction_registry.mark_session_stale(session_id)
                if self._session_ownership is not None:
                    try:
                        await self._session_ownership.forget(session_id)
                    except Exception as exc:
                        _logger.warning(
                            f"移除 session 归属记录失败: session_id={session_id!r}, {exc}"
                        )
                _logger.info(f"DSH session 已移除，已清理 pending 交互: {session_id!r}")
            return True
        if payload_type == "question/resolved":
            question_rpc_id = (
                payload.get("questionRpcId") if isinstance(payload, dict) else None
            )
            if isinstance(question_rpc_id, str) and question_rpc_id:
                await self.interaction_registry.resolve_question(question_rpc_id)
            return False
        if payload_type == "approval/resolved":
            approval_id = payload.get("approvalId") if isinstance(payload, dict) else None
            if isinstance(approval_id, str) and approval_id:
                await self.interaction_registry.resolve_approval(approval_id)
            return False
        return False

    async def _deliver_runtime_event(
        self,
        event: DshRuntimeEvent,
        payload: Any,
        payload_type: Any,
    ) -> None:
        """渲染已通过订阅过滤的事件并投递入站消息。"""

        rendered = render_dsh_event(event, self._max_event_characters)
        if rendered is None:
            _logger.debug(
                "DSH Runtime 事件不满足入站渲染条件，已仅保留在运行时缓冲: "
                f"stream={event.stream}, sequence={event.sequence}, "
                f"payload_type={payload_type!r}"
            )
            return
        _logger.debug(
            "DSH 事件已渲染: "
            f"session_id={rendered.session_id!r}, message_id={rendered.message_id!r}, "
            f"event_type={rendered.extra.get('dsh_session_event_type')!r}, "
            f"immediate={rendered.immediate}, requires_response={rendered.requires_response}"
        )
        event_type = rendered.extra.get("dsh_session_event_type")
        # 延迟销毁窗口内同一 session 收到新入站事件：取消待执行销毁任务。
        self._cancel_pending_dispose(rendered.session_id)
        if self._stream_disposer is not None:
            self._stream_disposer.record_event(rendered.session_id, rendered.text)
        if event_type == "turn/end":
            self._progress_session_ids.discard(rendered.session_id)
        elif not rendered.immediate and self._progress_delivery == "aggregate":
            self._progress_session_ids.add(rendered.session_id)
        if rendered.requires_response:
            interaction = DshPendingInteraction.from_runtime_event(event)
            if interaction is None:
                _logger.warning(
                    "DSH 交互事件缺少可登记字段，未投递: "
                    f"session_id={rendered.session_id!r}, message_id={rendered.message_id!r}"
                )
                return
            if not await self.interaction_registry.upsert(interaction):
                _logger.debug(
                    "DSH 重复交互事件已忽略: "
                    f"rpc_id={interaction.rpc_id!r}, session_id={interaction.session_id!r}"
                )
                return
            if interaction.kind == "approval" and self.interaction_responder is not None:
                await self.interaction_responder.auto_reject_approval(interaction.rpc_id)
        for outbound in self._aggregator.add(rendered):
            _logger.info(
                "投递 DSH 入站事件到 CoreSink: "
                f"session_id={outbound.session_id!r}, message_id={outbound.message_id!r}, "
                f"event_type={outbound.extra.get('dsh_session_event_type')!r}"
            )
            await self.on_platform_message(outbound)
        # 销毁必须在 turn/end 投递完成之后异步调度：先删流再投递会让框架
        # 立刻重建流（等于没删），而同步延迟会阻塞所有 session 的事件监听。
        if event_type == "turn/end":
            self._schedule_dispose_session_stream(rendered.session_id)

    def _schedule_dispose_session_stream(self, session_id: str) -> None:
        """在投递完成后异步调度该 session 的流销毁任务。"""

        if not self._destroy_after_turn_end or self._stream_disposer is None:
            return
        if not isinstance(session_id, str) or not session_id:
            return
        self._cancel_pending_dispose(session_id)
        holder: dict[str, Any] = {}
        try:
            task_info = get_task_manager().create_task(
                self._run_scheduled_dispose(session_id, holder),
                name=f"dsh-dispose-stream:{session_id}",
                daemon=True,
            )
        except Exception as exc:
            _logger.warning(
                f"调度消息流销毁任务失败: session_id={session_id!r}, {exc}"
            )
            return
        holder["task_info"] = task_info
        self._dispose_task_infos[session_id] = task_info

    def _cancel_pending_dispose(self, session_id: str) -> None:
        """取消某 session 尚未执行的销毁任务（延迟期间收到新事件时调用）。"""

        info = self._dispose_task_infos.pop(session_id, None)
        task_id = getattr(info, "task_id", None)
        if task_id is None:
            return
        try:
            get_task_manager().cancel_task(task_id)
        except Exception as exc:
            _logger.debug(
                f"取消待执行的流销毁任务失败: session_id={session_id!r}, {exc}"
            )

    async def _run_scheduled_dispose(
        self,
        session_id: str,
        holder: dict[str, Any],
    ) -> None:
        """执行调度销毁任务，并在结束时注销自身记录。"""

        try:
            await self._dispose_session_stream(session_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _logger.warning(
                f"turn/end 后销毁消息流失败: session_id={session_id!r}, {exc}"
            )
        finally:
            current = self._dispose_task_infos.get(session_id)
            if current is not None and current is holder.get("task_info"):
                self._dispose_task_infos.pop(session_id, None)

    async def _cancel_pending_dispose_tasks(self) -> None:
        """取消并等待所有待执行的流销毁任务（adapter 卸载时调用）。"""

        infos = list(self._dispose_task_infos.values())
        self._dispose_task_infos.clear()
        if not infos:
            return
        task_manager = get_task_manager()
        tasks: list[Any] = []
        for info in infos:
            task_id = getattr(info, "task_id", None)
            if task_id is not None:
                try:
                    task_manager.cancel_task(task_id)
                except Exception as exc:
                    _logger.debug(f"取消流销毁任务失败: {exc}")
            task = getattr(info, "task", None)
            if task is not None:
                tasks.append(task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _dispose_session_stream(self, session_id: str) -> None:
        """turn/end 后按配置销毁该 session 的消息流（失败只记录日志）。"""

        if self._stream_disposer is None:
            return
        try:
            await self._stream_disposer.dispose(
                session_id,
                delay_seconds=self._destroy_delay_seconds,
            )
        except Exception as exc:
            _logger.warning(
                f"turn/end 后销毁消息流失败: session_id={session_id!r}, {exc}"
            )

    async def _flush_loop(self) -> None:
        """按固定周期发送已到期的进度摘要。"""

        try:
            while True:
                await asyncio.sleep(self._flush_interval_seconds)
                await self.flush_due()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _logger.error(f"DSH 进度摘要刷新任务退出: {exc}", exc_info=True)

    async def _cancel_flush_task(self) -> None:
        """取消并等待由 TaskManager 管理的进度刷新任务。"""

        task_info = self._flush_task_info
        self._flush_task_info = None
        if task_info is None:
            return
        task_manager = get_task_manager()
        task_manager.cancel_task(task_info.task_id)
        if task_info.task is not None:
            await asyncio.gather(task_info.task, return_exceptions=True)

    async def _send_platform_message(
        self,
        envelope: MessageEnvelope,
    ) -> PlatformSendResult:
        """把空闲 DSH 私聊流的文本回复转发为 ``session.prompt``。"""

        try:
            session_id = _extract_target_session_id(envelope)
            content = _extract_text_content(envelope)
        except ValueError as exc:
            return PlatformSendResult(success=False, error=str(exc))
        pending = await self.interaction_registry.list_pending(session_id)
        if pending:
            return PlatformSendResult(
                success=False,
                error=(
                    f"DSH session {session_id!r} 存在待处理交互；"
                    "请使用 dsh_respond 处理后再发送普通文本"
                ),
            )
        try:
            rpc_result = await self.runtime.protocol.call(
                "session.prompt",
                {
                    "requestId": str(uuid4()),
                    "sessionId": session_id,
                    "mode": "queue",
                    "content": content,
                },
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            return PlatformSendResult(
                success=False,
                error=f"DSH session.prompt transport failure: {exc}",
            )
        if rpc_result.ok:
            return PlatformSendResult(
                success=True,
                message_id=rpc_result.rpc_id,
                response=rpc_result.to_dict(),
            )
        return PlatformSendResult(
            success=False,
            error=_rpc_failure_message(rpc_result.error),
            response=rpc_result.to_dict(),
        )

    async def get_bot_info(self) -> dict[str, Any]:
        """返回 DSH 平台上的 Neo-MoFox 身份。"""

        return {"bot_id": "mofox", "bot_name": "Neo-MoFox", "platform": "dsh"}


__all__ = ["DshTransportAdapter"]
