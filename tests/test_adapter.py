"""DSH 原生 Transport Adapter 入站行为测试。"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock

import pytest

from plugins.dsh_adapter.adapter import DshInteractionResponder, DshTransportAdapter
from plugins.dsh_adapter.client import DshRpcResult
from plugins.dsh_adapter.event_messages import RenderedDshEvent
from plugins.dsh_adapter.interactions import (
    DshInteractionRegistry,
    DshPendingInteraction,
)
from plugins.dsh_adapter.runtime import DshRuntimeEvent
from plugins.dsh_adapter.session_ownership import DshSessionOwnership
from src.core.transport.message_receive.utils import extract_stream_id


async def _load_empty(_store: str, _name: str) -> dict[str, Any] | None:
    """返回空的测试持久化数据。"""

    return None


async def _save_memory(
    _store: str,
    _name: str,
    _data: dict[str, Any],
) -> None:
    """接受 registry 测试持久化写入。"""


class _RuntimeStub:
    """提供首轮入站测试所需的最小 Runtime 接口。"""


class _LifecycleRuntime:
    """记录 Adapter 生命周期调用并提供健康检查 double。"""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.listener: Any | None = None
        self.fail_on_start: str | None = None
        self.statuses = {
            "mux": {"name": "mux", "running": True},
            "host": {"name": "host", "running": True},
        }
        self.protocol = AsyncMock()
        self.protocol.call.return_value = DshRpcResult(
            rpc_id="host-rpc",
            ok=True,
            value={"version": "0.1.0-rc.6"},
        )
        self.client = AsyncMock()
        self.client.call_async.return_value = DshRpcResult(
            rpc_id="host-rpc",
            ok=True,
            value={"version": "0.1.0-rc.6"},
        )

    def add_event_listener(self, listener: Any) -> str:
        """记录 listener 注册。"""

        self.calls.append("listener:add")
        self.listener = listener
        return "listener-1"

    def remove_event_listener(self, listener_id: str) -> bool:
        """记录 listener 移除。"""

        self.calls.append(f"listener:remove:{listener_id}")
        self.listener = None
        return True

    async def start_event_stream(self, name: str) -> dict[str, Any]:
        """记录 SSE 启动。"""

        self.calls.append(f"stream:start:{name}")
        if name == self.fail_on_start:
            raise RuntimeError(f"cannot start {name}")
        self.statuses[name]["running"] = True
        return self.statuses[name]

    async def stop_event_stream(self, name: str) -> dict[str, Any]:
        """记录 SSE 停止。"""

        self.calls.append(f"stream:stop:{name}")
        self.statuses[name]["running"] = False
        return self.statuses[name]

    def event_stream_status(self, name: str) -> dict[str, Any]:
        """返回 fake SSE 状态。"""

        return dict(self.statuses[name])


def _make_event(
    *,
    rpc_id: str,
    payload_type: str,
    session_id: str = "session-1",
    sequence: int = 1,
    **payload_fields: Any,
) -> DshRuntimeEvent:
    """构造一条完整的 DSH server-request 测试事件。"""

    return DshRuntimeEvent(
        stream="mux",
        sequence=sequence,
        received_at="2026-08-15T00:00:00+00:00",
        message={
            "type": "server-request",
            "rpcId": rpc_id,
            "payload": {
                "type": payload_type,
                "sessionId": session_id,
                **payload_fields,
            },
        },
    )


def _make_adapter(sink: AsyncMock) -> tuple[DshTransportAdapter, DshInteractionRegistry]:
    """构造使用内存持久化的测试 Adapter。"""

    registry = DshInteractionRegistry(
        load_func=_load_empty,
        save_func=_save_memory,
    )
    return (
        DshTransportAdapter(
            core_sink=sink,
            runtime=_RuntimeStub(),
            interaction_registry=registry,
        ),
        registry,
    )


@pytest.mark.asyncio
async def test_reject_policy_auto_rejects_new_approval_once() -> None:
    """Adapter 仅对首次出现的 approval 请求自动发送一次 rejected。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    runtime.protocol.respond = AsyncMock(return_value={"accepted": True})
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    responder = DshInteractionResponder(
        runtime, registry, approval_policy="reject"
    )
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
        interaction_responder=responder,
    )
    event = _make_event(
        rpc_id="approval-rpc",
        payload_type="approval/requested",
        approvalId="approval-1",
        toolName="shell_exec",
    )

    await adapter._handle_runtime_event(event)
    await adapter._handle_runtime_event(event)

    runtime.protocol.respond.assert_awaited_once_with(
        "approval-rpc",
        {
            "ok": True,
            "value": {
                "sessionId": "session-1",
                "approvalId": "approval-1",
                "outcome": "rejected",
            },
        },
    )
    assert await registry.list_pending("session-1") == []


def _make_progress_event(
    *,
    session_id: str = "session-1",
    sequence: int = 1,
    event_type: str = "assistant/chunk",
) -> DshRuntimeEvent:
    """构造一条普通 session/event 进度帧。"""

    return _make_event(
        rpc_id=f"progress-{sequence}",
        payload_type="session/event",
        session_id=session_id,
        sequence=sequence,
        event={"type": event_type, "seq": sequence, "data": {"text": "token"}},
    )


def _make_outgoing_envelope(
    *,
    session_id: str = "session-1",
    platform: str = "dsh",
    segments: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """构造发往一个 DSH 私聊 session 的标准 outgoing envelope。"""

    return {
        "direction": "outgoing",
        "message_info": {
            "platform": platform,
            "message_id": "outgoing-1",
            "user_info": {
                "platform": platform,
                "user_id": session_id,
                "role": None,
            },
        },
        "message_segment": segments
        if segments is not None
        else [{"type": "text", "data": "继续执行并汇报结果"}],
    }


@pytest.mark.asyncio
async def test_question_event_enters_core_as_dsh_private_message() -> None:
    """question/requested 应沿标准 Adapter/CoreSink 链进入 DSH 私聊流。"""

    sink = AsyncMock()
    registry = DshInteractionRegistry(
        load_func=_load_empty,
        save_func=_save_memory,
    )
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=_RuntimeStub(),
        interaction_registry=registry,
    )
    event = DshRuntimeEvent(
        stream="mux",
        sequence=7,
        received_at="2026-08-15T00:00:00+00:00",
        message={
            "type": "server-request",
            "rpcId": "rpc-1",
            "payload": {
                "type": "question/requested",
                "sessionId": "session-1",
                "questions": [
                    {"id": "q-1", "question": "继续吗？", "apiKey": "secret"}
                ],
            },
        },
    )

    await adapter._handle_runtime_event(event)

    sink.send.assert_awaited_once()
    envelope = sink.send.await_args.args[0]
    assert envelope["direction"] == "incoming"
    assert envelope["message_info"]["platform"] == "dsh"
    assert envelope["message_info"]["user_info"]["user_id"] == "session-1"
    assert envelope["message_info"]["message_type"] == "message"
    assert envelope["message_info"]["extra"]["dsh_rpc_id"] == "rpc-1"
    assert envelope["raw_message"]["rpcId"] == "rpc-1"
    assert envelope["raw_message"]["payload"]["questions"][0]["apiKey"] == "[REDACTED]"


def test_constructor_tolerates_core_sink_injection_after_construction() -> None:
    """AdapterManager 应能先以 core_sink=None 实例化，再注入真实 Sink。"""

    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)

    adapter = DshTransportAdapter(
        core_sink=None,
        runtime=_RuntimeStub(),
        interaction_registry=registry,
    )

    assert adapter.core_sink is None


@pytest.mark.asyncio
async def test_from_platform_message_rejects_timestamp_without_timezone() -> None:
    """畸形 received_at 应明确失败，不能静默伪造消息时间。"""

    sink = AsyncMock()
    adapter, _registry = _make_adapter(sink)
    rendered = RenderedDshEvent(
        session_id="session-1",
        message_id="dsh:mux:rpc-1",
        received_at="2026-08-15T00:00:00",
        text="event",
        requires_response=False,
        immediate=True,
        extra={"dsh_session_id": "session-1"},
        raw_message={"type": "server-request", "rpcId": "rpc-1"},
    )

    with pytest.raises(ValueError, match="received_at 必须包含时区"):
        await adapter.from_platform_message(rendered)


@pytest.mark.asyncio
async def test_pending_replay_is_deduplicated_and_sessions_are_isolated() -> None:
    """同 rpcId 重放只投递一次，流 ID 按 DSH session 稳定隔离。"""

    sink = AsyncMock()
    adapter, registry = _make_adapter(sink)
    first = _make_event(
        rpc_id="rpc-1",
        payload_type="question/requested",
        questions=[],
    )
    second_session = _make_event(
        rpc_id="rpc-3",
        payload_type="question/requested",
        session_id="session-2",
        sequence=3,
        questions=[],
    )
    same_session = _make_event(
        rpc_id="rpc-2",
        payload_type="question/requested",
        sequence=2,
        questions=[],
    )

    await adapter._handle_runtime_event(first)
    await adapter._handle_runtime_event(first)
    await adapter._handle_runtime_event(same_session)
    await adapter._handle_runtime_event(second_session)

    assert sink.send.await_count == 3
    first_envelope = sink.send.await_args_list[0].args[0]
    same_session_envelope = sink.send.await_args_list[1].args[0]
    second_envelope = sink.send.await_args_list[2].args[0]
    assert extract_stream_id(first_envelope["message_info"]) == extract_stream_id(
        same_session_envelope["message_info"]
    )
    assert extract_stream_id(first_envelope["message_info"]) != extract_stream_id(
        second_envelope["message_info"]
    )
    assert {item.rpc_id for item in await registry.list_pending()} == {
        "rpc-1",
        "rpc-2",
        "rpc-3",
    }


@pytest.mark.asyncio
async def test_resolved_events_update_registry_and_remain_visible() -> None:
    """resolved 帧应先结束精确 pending，再作为普通入站消息可见。"""

    sink = AsyncMock()
    adapter, registry = _make_adapter(sink)
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="question-rpc",
            payload_type="question/requested",
            questions=[],
        )
    )
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="question-resolved-frame",
            payload_type="question/resolved",
            sequence=2,
            questionRpcId="question-rpc",
        )
    )
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="approval-rpc",
            payload_type="approval/requested",
            sequence=3,
            approvalId="approval-1",
        )
    )
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="approval-resolved-frame",
            payload_type="approval/resolved",
            sequence=4,
            approvalId="approval-1",
        )
    )

    assert await registry.list_pending() == []
    assert sink.send.await_count == 4
    assert (
        sink.send.await_args_list[1].args[0]["message_info"]["extra"][
            "dsh_session_event_type"
        ]
        == "question/resolved"
    )
    assert (
        sink.send.await_args_list[3].args[0]["message_info"]["extra"][
            "dsh_session_event_type"
        ]
        == "approval/resolved"
    )


@pytest.mark.asyncio
async def test_session_removed_marks_pending_stale_without_core_delivery() -> None:
    """session-removed 只更新 registry，不应作为模型可见消息投递。"""

    sink = AsyncMock()
    adapter, registry = _make_adapter(sink)
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="rpc-1",
            payload_type="question/requested",
            questions=[],
        )
    )

    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="removed-frame",
            payload_type="host/session-removed",
            sequence=2,
        )
    )

    assert await registry.list_pending() == []
    sink.send.assert_awaited_once()


@pytest.mark.asyncio
async def test_adapter_lifecycle_registers_before_streams_and_unloads_in_order() -> None:
    """Adapter 应先注册 listener，卸载时停流后再移除 listener。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
        flush_interval_seconds=60.0,
    )

    await adapter.on_adapter_loaded()
    assert runtime.calls[:3] == [
        "listener:add",
        "stream:start:mux",
        "stream:start:host",
    ]
    assert adapter.listener_id == "listener-1"

    await adapter.on_adapter_unloaded()
    assert runtime.calls[-3:] == [
        "stream:stop:mux",
        "stream:stop:host",
        "listener:remove:listener-1",
    ]
    assert runtime.client.aclose.await_count == 0
    probe = await runtime.protocol.call("host.describe", {})
    assert probe.ok is True


@pytest.mark.asyncio
async def test_adapter_load_failure_rolls_back_stream_and_listener() -> None:
    """任一 SSE 启动失败时，不得遗留 listener 或已启动的另一条流。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    runtime.statuses["mux"]["running"] = False
    runtime.statuses["host"]["running"] = False
    runtime.fail_on_start = "host"
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )

    with pytest.raises(RuntimeError, match="cannot start host"):
        await adapter.on_adapter_loaded()

    assert runtime.calls == [
        "listener:add",
        "stream:start:mux",
        "stream:start:host",
        "stream:stop:mux",
        "listener:remove:listener-1",
    ]
    assert adapter.listener_id is None
    assert runtime.statuses["mux"]["running"] is False


@pytest.mark.asyncio
async def test_progress_events_are_aggregated_until_due_and_sent_as_one_summary() -> None:
    """普通进度帧在窗口内不逐条投递，到期只发送一条安全摘要。"""

    sink = AsyncMock()
    clock_value = [0.0]
    adapter, _registry = _make_adapter(sink)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=_RuntimeStub(),
        interaction_registry=adapter.interaction_registry,
        aggregation_window_seconds=2.0,
        clock=lambda: clock_value[0],
    )

    await adapter._handle_runtime_event(_make_progress_event(sequence=1))
    await adapter._handle_runtime_event(
        _make_progress_event(sequence=2, event_type="session/progress")
    )
    assert sink.send.await_count == 0

    clock_value[0] = 2.0
    assert await adapter.flush_due() == 1
    assert sink.send.await_count == 1
    envelope = sink.send.await_args.args[0]
    assert "token" not in envelope["message_segment"][0]["data"]
    assert "DSH 进度摘要" in envelope["message_segment"][0]["data"]


@pytest.mark.asyncio
async def test_turn_end_delivers_summary_before_completion() -> None:
    """turn/end 应先投递待聚合摘要，再投递回合结束消息。"""

    sink = AsyncMock()
    adapter, _registry = _make_adapter(sink)
    await adapter._handle_runtime_event(_make_progress_event(sequence=1))
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="turn-end-frame",
            payload_type="session/event",
            sequence=2,
            event={
                "type": "turn/end",
                "seq": 2,
                "data": {"reason": {"kind": "completed"}},
            },
        )
    )

    assert sink.send.await_count == 2
    summary = sink.send.await_args_list[0].args[0]
    completion = sink.send.await_args_list[1].args[0]
    assert summary["raw_message"]["type"] == "dsh-progress-summary"
    assert (
        completion["message_info"]["extra"]["dsh_session_event_type"]
        == "turn/end"
    )
    assert await adapter.flush_due(force=True) == 0


@pytest.mark.asyncio
async def test_health_check_and_reconnect_only_restart_missing_stream() -> None:
    """健康检查要求 host 与两流同时正常，重连只启动断开的流。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
        flush_interval_seconds=60.0,
    )
    adapter._listener_id = "listener-keep"

    assert await adapter.health_check() is True
    runtime.statuses["mux"]["running"] = False
    assert await adapter.health_check() is False

    await adapter.reconnect()
    assert runtime.calls == ["stream:start:mux"]
    assert adapter.listener_id == "listener-keep"
    assert runtime.client.aclose.await_count == 0
    assert await adapter.get_bot_info() == {
        "bot_id": "mofox",
        "bot_name": "Neo-MoFox",
        "platform": "dsh",
    }


@pytest.mark.asyncio
async def test_health_check_rejects_business_and_transport_failures() -> None:
    """host.describe 业务失败或传输异常均不得被当作健康状态。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )
    runtime.protocol.call.return_value = DshRpcResult(
        rpc_id="host-rpc",
        ok=False,
        error={"code": "unavailable"},
    )
    assert await adapter.health_check() is False

    runtime.protocol.call.side_effect = RuntimeError("connection lost")
    assert await adapter.health_check() is False


@pytest.mark.asyncio
async def test_regular_outgoing_message_reports_explicit_failure() -> None:
    """Task 6 前普通文本出站必须失败，不能伪造平台发送成功。"""

    sink = AsyncMock()
    adapter, _registry = _make_adapter(sink)

    result = await adapter._send_platform_message({"message_info": {}})

    assert result.success is False
    assert result.error is not None


@pytest.mark.asyncio
async def test_outgoing_text_prompts_idle_dsh_session() -> None:
    """空闲 DSH 私聊流的文本回复应转成 session.prompt。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )
    runtime.protocol.call.return_value = DshRpcResult(
        rpc_id="prompt-rpc",
        ok=True,
        value={"queued": True},
    )

    result = await adapter._send_platform_message(_make_outgoing_envelope())

    assert result.success is True
    runtime.protocol.call.assert_awaited_once()
    prompted_method, prompted_payload = runtime.protocol.call.await_args.args
    assert prompted_method == "session.prompt"
    assert prompted_payload["sessionId"] == "session-1"
    assert prompted_payload["mode"] == "queue"
    assert prompted_payload["content"] == [
        {"type": "text", "text": "继续执行并汇报结果"}
    ]
    assert isinstance(prompted_payload["requestId"], str) and prompted_payload["requestId"]


@pytest.mark.asyncio
async def test_outgoing_text_is_blocked_when_session_has_pending_interaction() -> None:
    """存在 pending question 时，普通文本不得绕过 dsh_respond。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="question-rpc",
            payload_type="question/requested",
            questions=[],
        )
    )
    runtime.protocol.call.reset_mock()

    result = await adapter._send_platform_message(_make_outgoing_envelope())

    assert result.success is False
    assert "dsh_respond" in (result.error or "")
    runtime.protocol.call.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("envelope", "expected_error"),
    [
        (_make_outgoing_envelope(platform="qq"), "platform 必须为 dsh"),
        (
            {
                "direction": "outgoing",
                "message_info": {"platform": "dsh", "message_id": "outgoing-1"},
                "message_segment": [{"type": "text", "data": "hello"}],
            },
            "缺少私聊 user_info",
        ),
        (
            _make_outgoing_envelope(segments=[{"type": "image", "data": "base64"}]),
            "不支持 segment",
        ),
        (
            _make_outgoing_envelope(segments=[{"type": "reply", "data": "old"}]),
            "至少一个 text segment",
        ),
    ],
)
async def test_outgoing_text_rejects_invalid_target_or_segments(
    envelope: dict[str, Any],
    expected_error: str,
) -> None:
    """非 DSH 私聊、缺目标和媒体/空文本段必须在调用 RPC 前拒绝。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )

    result = await adapter._send_platform_message(envelope)

    assert result.success is False
    assert expected_error in (result.error or "")
    runtime.protocol.call.assert_not_awaited()


@pytest.mark.asyncio
async def test_outgoing_text_maps_dsh_business_failure_to_send_result() -> None:
    """DSH RPC 业务错误必须保留回执并使用稳定的 code/message 错误文本。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )
    runtime.protocol.call.return_value = DshRpcResult(
        rpc_id="prompt-rpc",
        ok=False,
        error={"code": "session-busy", "message": "waiting for tool"},
    )

    result = await adapter._send_platform_message(_make_outgoing_envelope())

    assert result.success is False
    assert result.error == "session-busy: waiting for tool"
    assert result.response == {
        "rpc_id": "prompt-rpc",
        "ok": False,
        "error": {"code": "session-busy", "message": "waiting for tool"},
    }


@pytest.mark.asyncio
async def test_outgoing_text_uses_stable_defaults_for_incomplete_dsh_error() -> None:
    """DSH 省略 code/message 时应使用约定的稳定错误默认值。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )
    runtime.protocol.call.return_value = DshRpcResult(
        rpc_id="prompt-rpc",
        ok=False,
        error={},
    )

    result = await adapter._send_platform_message(_make_outgoing_envelope())

    assert result.success is False
    assert result.error == "unknown-error: DSH session.prompt failed"


@pytest.mark.asyncio
async def test_outgoing_text_maps_transport_exception_to_failure() -> None:
    """session.prompt 传输异常必须被转成明确失败，不得向核心抛出。"""

    sink = AsyncMock()
    runtime = _LifecycleRuntime()
    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=runtime,
        interaction_registry=registry,
    )
    runtime.protocol.call.side_effect = RuntimeError("network down")

    result = await adapter._send_platform_message(_make_outgoing_envelope())

    assert result.success is False
    assert "transport failure: network down" in (result.error or "")


async def _make_scoped_adapter(
    sink: AsyncMock,
    *,
    scope: str,
    initiated_session_ids: tuple[str, ...] = (),
) -> tuple[DshTransportAdapter, DshInteractionRegistry, DshSessionOwnership]:
    """构造指定订阅范围的测试 Adapter 及其归属表。"""

    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    ownership = DshSessionOwnership(load_func=_load_empty, save_func=_save_memory)
    for session_id in initiated_session_ids:
        await ownership.mark(session_id, source="session.prompt")
    adapter = DshTransportAdapter(
        core_sink=sink,
        runtime=_RuntimeStub(),
        interaction_registry=registry,
        subscription_scope=scope,  # type: ignore[arg-type]
        session_ownership=ownership,
    )
    return adapter, registry, ownership


def test_default_subscription_scope_accepts_every_session() -> None:
    """未显式配置时订阅范围默认为 all，保持既有行为。"""

    adapter, _registry = _make_adapter(AsyncMock())

    assert adapter.subscription_scope == "all"


def test_unknown_subscription_scope_is_rejected() -> None:
    """非法订阅范围必须在构造期明确失败。"""

    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)

    with pytest.raises(ValueError):
        DshTransportAdapter(
            core_sink=AsyncMock(),
            runtime=_RuntimeStub(),
            interaction_registry=registry,
            subscription_scope="weird",  # type: ignore[arg-type]
        )


@pytest.mark.asyncio
async def test_mofox_initiated_scope_drops_foreign_session_events() -> None:
    """mofox_initiated 范围下，非 MoFox 发起的 session 事件一律丢弃。"""

    sink = AsyncMock()
    adapter, _registry, _ownership = await _make_scoped_adapter(
        sink,
        scope="mofox_initiated",
        initiated_session_ids=("mofox-session",),
    )

    await adapter._handle_runtime_event(
        _make_progress_event(session_id="user-session", event_type="user/message")
    )
    sink.send.assert_not_awaited()

    await adapter._handle_runtime_event(
        _make_progress_event(session_id="mofox-session", event_type="user/message")
    )
    sink.send.assert_awaited_once()


@pytest.mark.asyncio
async def test_mofox_initiated_scope_ignores_foreign_interactions() -> None:
    """非 MoFox 发起的 session 的 question/approval 不登记为 pending。"""

    sink = AsyncMock()
    adapter, registry, _ownership = await _make_scoped_adapter(
        sink,
        scope="mofox_initiated",
        initiated_session_ids=("mofox-session",),
    )

    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="foreign-question",
            payload_type="question/requested",
            session_id="user-session",
            questions=[],
        )
    )
    assert await registry.list_pending() == []

    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="own-question",
            payload_type="question/requested",
            session_id="mofox-session",
            questions=[],
        )
    )
    assert len(await registry.list_pending("mofox-session")) == 1


@pytest.mark.asyncio
async def test_session_removed_clears_pending_and_ownership() -> None:
    """session 移除事件应同时清理 pending 交互与归属记录。"""

    sink = AsyncMock()
    adapter, registry, ownership = await _make_scoped_adapter(
        sink,
        scope="mofox_initiated",
        initiated_session_ids=("mofox-session",),
    )
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="own-question",
            payload_type="question/requested",
            session_id="mofox-session",
            questions=[],
        )
    )

    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="removed-1",
            payload_type="api-session/removed",
            session_id="mofox-session",
        )
    )

    assert await registry.list_pending() == []
    assert ownership.is_initiated("mofox-session") is False


def test_mofox_initiated_scope_requires_ownership() -> None:
    """mofox_initiated 缺归属表时必须构造期失败，禁止静默退化为全量放行。"""

    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)

    with pytest.raises(ValueError, match="session_ownership"):
        DshTransportAdapter(
            core_sink=AsyncMock(),
            runtime=_RuntimeStub(),
            interaction_registry=registry,
            subscription_scope="mofox_initiated",
            session_ownership=None,
        )


@pytest.mark.asyncio
async def test_lifecycle_events_clean_up_foreign_pending_after_scope_switch() -> None:
    """切到 mofox_initiated 后，外部会话残留 pending 仍要能被生命周期事件收口。"""

    sink = AsyncMock()
    adapter, registry, _ownership = await _make_scoped_adapter(
        sink,
        scope="mofox_initiated",
        initiated_session_ids=(),
    )
    # 模拟切换前（all 模式）遗留的外部会话 pending 记录。
    await registry.upsert(
        DshPendingInteraction.from_runtime_event(
            _make_event(
                rpc_id="foreign-question",
                payload_type="question/requested",
                session_id="user-session",
                questions=[],
            )
        )
    )
    assert len(await registry.list_pending("user-session")) == 1

    # resolved / removed 必须先于订阅过滤执行，否则 pending 永久残留，
    # 进而让巡检永远保护该流。
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="resolved-1",
            payload_type="question/resolved",
            session_id="user-session",
            questionRpcId="foreign-question",
        )
    )
    assert await registry.list_pending() == []

    await registry.upsert(
        DshPendingInteraction.from_runtime_event(
            _make_event(
                rpc_id="foreign-approval",
                payload_type="approval/requested",
                session_id="user-session",
                approvalId="a-1",
            )
        )
    )
    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="removed-1",
            payload_type="api-session/removed",
            session_id="user-session",
        )
    )
    assert await registry.list_pending() == []
    # 生命周期收口不得产生任何入站消息。
    sink.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_approval_resolved_cleans_up_foreign_pending() -> None:
    """approval/resolved 同样必须先于订阅过滤收口。"""

    sink = AsyncMock()
    adapter, registry, _ownership = await _make_scoped_adapter(
        sink,
        scope="mofox_initiated",
        initiated_session_ids=(),
    )
    await registry.upsert(
        DshPendingInteraction.from_runtime_event(
            _make_event(
                rpc_id="foreign-approval",
                payload_type="approval/requested",
                session_id="user-session",
                approvalId="a-1",
            )
        )
    )

    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="approval-resolved-1",
            payload_type="approval/resolved",
            session_id="user-session",
            approvalId="a-1",
        )
    )

    assert await registry.list_pending() == []
    # 未订阅 session 的 resolved 帧只收口状态，不产生入站消息。
    sink.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_removed_events_never_deliver_inbound_messages() -> None:
    """session-removed 只做状态清理，不渲染、不投递入站消息。"""

    sink = AsyncMock()
    adapter, _registry, _ownership = await _make_scoped_adapter(
        sink,
        scope="mofox_initiated",
        initiated_session_ids=("mofox-session",),
    )

    await adapter._handle_runtime_event(
        _make_event(
            rpc_id="removed-own",
            payload_type="host/session-removed",
            session_id="mofox-session",
        )
    )

    sink.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_inflight_session_events_are_accepted() -> None:
    """in-flight 预登记的 session 事件必须放行（prompt 早期事件竞态）。"""

    sink = AsyncMock()
    adapter, _registry, ownership = await _make_scoped_adapter(
        sink,
        scope="mofox_initiated",
        initiated_session_ids=(),
    )
    ownership.mark_inflight("early-session")

    await adapter._handle_runtime_event(
        _make_progress_event(session_id="early-session", event_type="user/message")
    )

    sink.send.assert_awaited_once()


class _RecordingDisposer:
    """记录销毁调用、可被阻塞/取消的销毁器 double。"""

    def __init__(
        self,
        *,
        events: list[str] | None = None,
        block: asyncio.Event | None = None,
    ) -> None:
        self.calls: list[tuple[str, float]] = []
        self.cancelled = 0
        self._events = events
        self._block = block

    def record_event(self, session_id: str, text: str) -> None:
        """忽略事件记录。"""

    def discard_session(self, session_id: str) -> None:
        """忽略缓冲清理。"""

    async def dispose(self, session_id: str, *, delay_seconds: float = 0.0) -> bool:
        """记录销毁调用；配置 ``block`` 时挂起直到被取消或放行。"""

        self.calls.append((session_id, delay_seconds))
        if self._events is not None:
            self._events.append("dispose")
        if self._block is not None:
            try:
                await self._block.wait()
            except asyncio.CancelledError:
                self.cancelled += 1
                raise
        return True


def _make_turn_end_event(session_id: str = "session-1", sequence: int = 1) -> DshRuntimeEvent:
    """构造 turn/end 事件。"""

    return _make_event(
        rpc_id=f"turn-end-{sequence}",
        payload_type="session/event",
        session_id=session_id,
        sequence=sequence,
        event={
            "type": "turn/end",
            "seq": sequence,
            "data": {"reason": {"kind": "completed"}},
        },
    )


def _make_disposing_adapter(
    sink: AsyncMock,
    disposer: _RecordingDisposer,
    *,
    destroy_after_turn_end: bool = True,
    destroy_delay_seconds: float = 0.0,
    runtime: Any | None = None,
) -> DshTransportAdapter:
    """构造启用 turn/end 销毁的测试 Adapter。"""

    registry = DshInteractionRegistry(load_func=_load_empty, save_func=_save_memory)
    return DshTransportAdapter(
        core_sink=sink,
        runtime=runtime or _RuntimeStub(),
        interaction_registry=registry,
        stream_disposer=disposer,
        destroy_after_turn_end=destroy_after_turn_end,
        destroy_delay_seconds=destroy_delay_seconds,
    )


async def _drain_dispose_tasks(adapter: DshTransportAdapter) -> None:
    """等待调度中的销毁任务执行完成。"""

    for _ in range(100):
        if not adapter._dispose_task_infos:  # noqa: SLF001
            return
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_turn_end_schedules_dispose_after_delivery() -> None:
    """销毁必须在 turn/end 投递完成后异步调度，不能先删流后投递。"""

    order: list[str] = []
    sink = AsyncMock()

    async def _send(_envelope: Any) -> None:
        order.append("send")

    sink.send.side_effect = _send
    disposer = _RecordingDisposer(events=order)
    adapter = _make_disposing_adapter(sink, disposer)

    await adapter._handle_runtime_event(_make_turn_end_event())
    await _drain_dispose_tasks(adapter)

    assert order == ["send", "dispose"]
    assert disposer.calls == [("session-1", 0.0)]


@pytest.mark.asyncio
async def test_delayed_dispose_does_not_block_other_sessions() -> None:
    """延迟销毁不得阻塞事件监听循环，其他 session 事件照常处理。"""

    block = asyncio.Event()
    sink = AsyncMock()
    disposer = _RecordingDisposer(block=block)
    adapter = _make_disposing_adapter(
        sink,
        disposer,
        destroy_delay_seconds=30.0,
    )

    await adapter._handle_runtime_event(_make_turn_end_event("session-1", 1))
    await asyncio.wait_for(
        adapter._handle_runtime_event(
            _make_progress_event(session_id="session-2", sequence=2)
        ),
        timeout=0.5,
    )

    assert "session-2" in adapter._progress_session_ids
    # 销毁任务仍挂在延迟中。
    assert "session-1" in adapter._dispose_task_infos
    block.set()
    await _drain_dispose_tasks(adapter)
    assert disposer.calls == [("session-1", 30.0)]


@pytest.mark.asyncio
async def test_new_event_cancels_pending_dispose() -> None:
    """延迟窗口内同一 session 收到新入站事件应取消待执行销毁。"""

    block = asyncio.Event()
    sink = AsyncMock()
    disposer = _RecordingDisposer(block=block)
    adapter = _make_disposing_adapter(
        sink,
        disposer,
        destroy_delay_seconds=30.0,
    )

    await adapter._handle_runtime_event(_make_turn_end_event("session-1", 1))
    await asyncio.sleep(0)
    assert disposer.calls == [("session-1", 30.0)]

    await adapter._handle_runtime_event(
        _make_progress_event(session_id="session-1", sequence=2)
    )
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    assert disposer.cancelled == 1
    assert adapter._dispose_task_infos == {}


@pytest.mark.asyncio
async def test_unload_cancels_and_waits_pending_dispose_tasks() -> None:
    """adapter 卸载时必须取消并等待所有待执行销毁任务。"""

    block = asyncio.Event()
    sink = AsyncMock()
    disposer = _RecordingDisposer(block=block)
    runtime = _LifecycleRuntime()
    adapter = _make_disposing_adapter(
        sink,
        disposer,
        destroy_delay_seconds=30.0,
        runtime=runtime,
    )

    await adapter._handle_runtime_event(_make_turn_end_event("session-1", 1))
    await asyncio.sleep(0)
    assert "session-1" in adapter._dispose_task_infos

    await adapter.on_adapter_unloaded()

    assert disposer.cancelled == 1
    assert adapter._dispose_task_infos == {}


@pytest.mark.asyncio
async def test_turn_end_without_destroy_flag_does_not_schedule_dispose() -> None:
    """destroy_after_turn_end=False 时不得调度任何销毁任务。"""

    sink = AsyncMock()
    disposer = _RecordingDisposer()
    adapter = _make_disposing_adapter(
        sink,
        disposer,
        destroy_after_turn_end=False,
    )

    await adapter._handle_runtime_event(_make_turn_end_event())
    await _drain_dispose_tasks(adapter)

    assert disposer.calls == []
    assert adapter._dispose_task_infos == {}


@pytest.mark.parametrize("bad_delay", [float("nan"), float("inf"), -1.0])
def test_adapter_rejects_invalid_destroy_delay(bad_delay: float) -> None:
    """destroy_delay_seconds 必须是有限非负数。"""

    sink = AsyncMock()
    with pytest.raises(ValueError):
        _make_disposing_adapter(
            sink,
            _RecordingDisposer(),
            destroy_delay_seconds=bad_delay,
        )
