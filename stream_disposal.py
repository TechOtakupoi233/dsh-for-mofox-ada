"""DSH 会话摘要与消息流销毁。

Issue #1 要求「收到消息后生成摘要，然后立即销毁消息流，或在一段时间不活跃
后销毁」。本模块负责：

1. **会话摘要**：把一个 session 已渲染的事件文本累积成有上限的摘要，销毁流
   之前落盘到插件 JSON store，避免上下文被删后无从追溯；
2. **立即销毁**：``turn/end`` 后按配置延迟销毁该 session 的流，不再等
   ``idle_hours`` 超时。

关于 Issue #1 的「阻止 dsh 类消息流被 NDC 事件回看」：NDC（Neo_Default_Chatter）
会定时回看所有消息流，而 ``platform=dsh`` 会被识别为私聊交给主 LLM 处理。
这是 NDC 插件 / 框架层能力，**不在本插件可可靠控制的范围内**（框架的
``load_and_clear_context`` 会连同 ``unread_messages`` 一起清空，对刚收到消息
的流调用会误清未消费消息）。本插件通过 ``subscription_scope="mofox_initiated"``、
摘要后销毁流与闲置流自动清理，从源头减少 DSH 流残留与回看带来的 token 消耗。

所有 ``stream_api`` 调用都在方法内延迟导入，测试可注入 double。
"""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from src.app.plugin_system.api import storage_api
from src.app.plugin_system.api.log_api import get_logger

_logger = get_logger("dsh_adapter.stream_disposal", display="DSH Stream Disposal")

STORE_NAME = "dsh_adapter"
SUMMARY_DATA_NAME = "session_summaries"
PERSISTED_VERSION = 1
#: 单个 session 保留的摘要条数上限，超出后丢弃最旧的。
_MAX_SUMMARIES_PER_SESSION = 20
#: 摘要库保留的 session 总数上限。
_MAX_SESSIONS = 200
#: 未落盘摘要缓冲允许的最大活跃 session 数，超出后淘汰最久未更新的。
_MAX_BUFFER_SESSIONS = 200

LoadFunc = Callable[[str, str], Awaitable[dict[str, Any] | None]]
SaveFunc = Callable[[str, str, dict[str, Any]], Awaitable[None]]
IsSessionProtected = Callable[[str], Awaitable[bool]]


def _require_non_negative_finite(value: Any, name: str) -> float:
    """校验延迟参数为有限非负数，否则抛 ``ValueError``。"""

    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) < 0
    ):
        raise ValueError(f"{name} 必须是大于等于 0 的有限数值")
    return float(value)


@dataclass(frozen=True, slots=True)
class DshSessionSummary:
    """一条会话摘要。"""

    session_id: str
    summary: str
    created_at: str
    event_count: int

    def to_persisted_dict(self) -> dict[str, Any]:
        """返回可 JSON 序列化的持久化表示。"""

        return {
            "session_id": self.session_id,
            "summary": self.summary,
            "created_at": self.created_at,
            "event_count": self.event_count,
        }


class DshSessionSummarizer:
    """累积 session 事件文本并在销毁前生成有上限的摘要。

    摘要文本只保留每个事件的前若干字符，按时间顺序拼接后截断到
    ``max_characters``。这是**有损**摘要：目的是在流被销毁后仍能回溯会话
    大致内容，不是完整重放。

    未落盘缓冲有双重上界：单 session 仅保留足以覆盖 ``max_characters``
    的尾部滚动缓冲，活跃缓冲 session 数也受 ``max_buffer_sessions`` 限制。
    否则默认 ``destroy_after_turn_end = false`` 时缓冲会无界增长。
    """

    def __init__(
        self,
        *,
        max_characters: int = 2000,
        max_buffer_sessions: int = _MAX_BUFFER_SESSIONS,
        load_func: LoadFunc | None = None,
        save_func: SaveFunc | None = None,
        now_func: Callable[[], str] | None = None,
    ) -> None:
        """初始化摘要器；``max_characters`` 必须大于 0。"""

        if max_characters <= 0:
            raise ValueError("max_characters 必须大于 0")
        if max_buffer_sessions <= 0:
            raise ValueError("max_buffer_sessions 必须大于 0")
        self._max_characters = int(max_characters)
        self._max_buffer_sessions = int(max_buffer_sessions)
        self._load_func: LoadFunc = (
            load_func if load_func is not None else storage_api.load_json
        )
        self._save_func: SaveFunc = (
            save_func if save_func is not None else storage_api.save_json
        )
        self._now: Callable[[], str] = now_func or _utc_now_iso
        self._lock = asyncio.Lock()
        self._buffers: dict[str, list[str]] = {}
        self._event_counts: dict[str, int] = {}
        self._persisted: dict[str, list[dict[str, Any]]] = {}
        self._persistence_blocked = False

    @property
    def persistence_blocked(self) -> bool:
        """持久化文件加载失败后为 True；此时拒绝写回以免覆盖损坏的原文件。"""

        return self._persistence_blocked

    def block_persistence(self) -> None:
        """标记持久化文件已损坏，禁止后续写回（保留现场便于排查/恢复）。"""

        self._persistence_blocked = True

    async def load(self) -> None:
        """从持久化数据恢复历史摘要；数据损坏时抛 ``ValueError``。"""

        async with self._lock:
            raw = await self._load_func(STORE_NAME, SUMMARY_DATA_NAME)
            if raw is None:
                self._persisted = {}
                return
            self._persisted = self._validate_persisted(raw)

    def record(self, session_id: str, text: str) -> None:
        """把一条已渲染事件文本记入该 session 的摘要缓冲。"""

        if not isinstance(session_id, str) or not session_id:
            return
        if not isinstance(text, str) or not text.strip():
            return
        chunks = self._buffers.pop(session_id, None)
        if chunks is None:
            if len(self._buffers) >= self._max_buffer_sessions:
                # 淘汰最久未更新的 session，避免默认配置下无界增长。
                oldest = next(iter(self._buffers))
                del self._buffers[oldest]
                self._event_counts.pop(oldest, None)
            chunks = []
        # 重新插入使其成为最近更新的 session。
        self._buffers[session_id] = chunks
        chunks.append(text.strip())
        self._event_counts[session_id] = self._event_counts.get(session_id, 0) + 1
        self._trim_buffer(chunks)

    def discard(self, session_id: str) -> None:
        """丢弃某 session 的未落盘缓冲（流未销毁时调用）。"""

        self._buffers.pop(session_id, None)
        self._event_counts.pop(session_id, None)

    def pending_sessions(self) -> tuple[str, ...]:
        """返回有未落盘摘要缓冲的 session ID。"""

        return tuple(self._buffers)

    async def flush(self, session_id: str) -> DshSessionSummary | None:
        """把某 session 的缓冲生成摘要并落盘；无缓冲时返回 ``None``。

        落盘失败时回滚内存状态（缓冲保留、已落盘列表不变），便于后续重试，
        不会出现「缓冲已丢但摘要没保存」的静默数据丢失。
        """

        async with self._lock:
            chunks = self._buffers.get(session_id)
            if not chunks:
                return None
            if self._persistence_blocked:
                raise RuntimeError(
                    "session_summaries 持久化文件加载失败，已拒绝写回以保留损坏现场"
                )
            snapshot_persisted = {
                key: list(items) for key, items in self._persisted.items()
            }
            event_count = self._event_counts.get(session_id, len(chunks))
            summary = _join_and_truncate(chunks, self._max_characters)
            record = DshSessionSummary(
                session_id=session_id,
                summary=summary,
                created_at=self._now(),
                event_count=event_count,
            )
            items = list(self._persisted.get(session_id, ()))
            items.append(record.to_persisted_dict())
            self._persisted[session_id] = items[-_MAX_SUMMARIES_PER_SESSION:]
            self._trim_sessions()
            try:
                await self._save_func(STORE_NAME, SUMMARY_DATA_NAME, self._to_persisted())
            except Exception:
                self._persisted = snapshot_persisted
                raise
            self._buffers.pop(session_id, None)
            self._event_counts.pop(session_id, None)
            return record

    def summaries(self, session_id: str) -> tuple[dict[str, Any], ...]:
        """返回某 session 已落盘的历史摘要。"""

        return tuple(self._persisted.get(session_id, ()))

    def _trim_buffer(self, chunks: list[str]) -> None:
        """把单 session 缓冲裁剪到足以覆盖 ``max_characters`` 的尾部。"""

        budget = self._max_characters
        total = 0
        keep_from = len(chunks)
        for index in range(len(chunks) - 1, -1, -1):
            chunk_length = len(chunks[index])
            # 至少保留最后一条事件，即使它本身超过上限（flush 时再截断）。
            added = chunk_length if keep_from == len(chunks) else chunk_length + 1
            if total + added > budget and keep_from != len(chunks):
                break
            total += added
            keep_from = index
        if keep_from > 0:
            del chunks[:keep_from]

    def _trim_sessions(self) -> None:
        """把 session 总数压到上限以内（丢弃最早登记的）。"""

        while len(self._persisted) > _MAX_SESSIONS:
            oldest = next(iter(self._persisted))
            del self._persisted[oldest]

    def _to_persisted(self) -> dict[str, Any]:
        """序列化全部摘要为持久化格式。"""

        return {"version": PERSISTED_VERSION, "items": self._persisted}

    @staticmethod
    def _validate_persisted(raw: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
        """校验并反序列化持久化数据；任何损坏都明确抛 ValueError。"""

        if not isinstance(raw, dict):
            raise ValueError("session_summaries 数据不是 JSON 对象")
        version = raw.get("version")
        if version != PERSISTED_VERSION:
            raise ValueError(
                f"不支持的持久化版本: {version!r}（期望 {PERSISTED_VERSION}）"
            )
        raw_items = raw.get("items")
        if not isinstance(raw_items, dict):
            raise ValueError("session_summaries 的 items 字段不是 JSON 对象")
        items: dict[str, list[dict[str, Any]]] = {}
        for session_id, raw_list in raw_items.items():
            if not isinstance(raw_list, list):
                raise ValueError(f"session {session_id!r} 的摘要不是数组")
            entries: list[dict[str, Any]] = []
            for entry in raw_list:
                if not isinstance(entry, dict):
                    raise ValueError(f"session {session_id!r} 的摘要条目不是对象")
                entries.append(entry)
            items[session_id] = entries
        return items


class DshStreamDisposer:
    """销毁 DSH 消息流，并在销毁前可选生成摘要。

    销毁顺序固定：先做保护检查（pending 交互 / 内存流处理中 / 未读消息），
    再摘要落盘（保留可追溯性），最后删流并同步清理归属记录。摘要失败
    **不阻塞**销毁——否则一条存储异常会让流永远删不掉，反而加剧 Issue #1
    的 token 浪费；保护检查不通过时则放弃本次销毁，把流留给后续巡检或下一
    轮事件处理，绝不抢删未消费消息。
    """

    def __init__(
        self,
        *,
        platform: str = "dsh",
        delete_messages: bool = True,
        summarize: bool = True,
        summarizer: DshSessionSummarizer | None = None,
        stream_api: Any | None = None,
        stream_id_factory: Callable[[str, str], str] | None = None,
        sleep_func: Callable[[float], Awaitable[None]] | None = None,
        is_session_protected: IsSessionProtected | None = None,
        ownership: Any | None = None,
    ) -> None:
        """初始化销毁器。"""

        if not platform:
            raise ValueError("platform 必须是非空字符串")
        self._platform = platform
        self._delete_messages = bool(delete_messages)
        self._summarize = bool(summarize)
        self._summarizer = summarizer
        self._stream_api = stream_api
        self._stream_id_factory = stream_id_factory
        self._sleep = sleep_func or asyncio.sleep
        self._is_session_protected = is_session_protected
        self._ownership = ownership

    def record_event(self, session_id: str, text: str) -> None:
        """把一条事件文本交给摘要器（未启用摘要时忽略）。"""

        if self._summarize and self._summarizer is not None:
            self._summarizer.record(session_id, text)

    def discard_session(self, session_id: str) -> None:
        """丢弃某 session 的未落盘摘要缓冲（session 被移除时防止泄漏）。"""

        if self._summarizer is not None:
            self._summarizer.discard(session_id)

    async def dispose(
        self,
        session_id: str,
        *,
        delay_seconds: float = 0.0,
    ) -> bool:
        """销毁指定 session 的消息流；成功返回 True。"""

        if not isinstance(session_id, str) or not session_id:
            return False
        delay = _require_non_negative_finite(delay_seconds, "delay_seconds")
        if delay > 0:
            await self._sleep(delay)
        if await self._session_is_protected(session_id):
            _logger.info(
                f"session 仍有待处理交互，放弃本次流销毁: session_id={session_id!r}"
            )
            return False
        api = self._resolve_stream_api()
        try:
            stream_id = self._resolve_stream_id_factory()(self._platform, session_id)
        except Exception as exc:
            _logger.warning(f"无法计算 stream_id，放弃销毁: session_id={session_id!r}, {exc}")
            return False
        if await self._stream_is_busy(api, stream_id):
            _logger.info(
                f"消息流仍在处理或有未读消息，放弃本次销毁: stream_id={stream_id!r}"
            )
            return False
        if self._summarize and self._summarizer is not None:
            try:
                await self._summarizer.flush(session_id)
            except Exception as exc:
                # 摘要失败不阻塞销毁：否则流永远删不掉，反而加剧 token 浪费。
                _logger.warning(
                    f"生成会话摘要失败，仍继续销毁流: session_id={session_id!r}, {exc}"
                )
        try:
            removed = await api.delete_stream(
                stream_id,
                delete_messages=self._delete_messages,
            )
        except Exception as exc:
            _logger.warning(f"销毁消息流失败: stream_id={stream_id!r}, {exc}")
            return False
        if removed is not True:
            _logger.warning(f"delete_stream 未返回 True: stream_id={stream_id!r}")
            return False
        await self._forget_ownership(session_id)
        _logger.info(f"DSH 消息流已销毁: session_id={session_id!r}, stream_id={stream_id!r}")
        return True

    async def _session_is_protected(self, session_id: str) -> bool:
        """检查 session 是否仍有 pending 交互；检查失败时保守视为受保护。"""

        if self._is_session_protected is None:
            return False
        try:
            return bool(await self._is_session_protected(session_id))
        except Exception as exc:
            _logger.warning(
                f"检查 session pending 交互失败，保守放弃销毁: "
                f"session_id={session_id!r}, {exc}"
            )
            return True

    async def _stream_is_busy(self, api: Any, stream_id: str) -> bool:
        """检查内存中的流是否正在处理或有未读消息；无法确认时保守放弃。"""

        get_stream = getattr(api, "get_stream", None)
        if get_stream is None:
            return False
        try:
            live_stream = await get_stream(stream_id)
        except Exception as exc:
            _logger.warning(
                f"读取内存流状态失败，保守放弃销毁: stream_id={stream_id!r}, {exc}"
            )
            return True
        if live_stream is None:
            return False
        context = getattr(live_stream, "context", None)
        if getattr(context, "is_chatter_processing", False):
            return True
        return bool(getattr(context, "unread_messages", None))

    async def _forget_ownership(self, session_id: str) -> None:
        """删流成功后同步清理 session 归属记录（失败只记录，不影响销毁结果）。"""

        if self._ownership is None:
            return
        forget = getattr(self._ownership, "forget", None)
        if forget is None:
            return
        try:
            await forget(session_id)
        except Exception as exc:
            _logger.warning(
                f"清理 session 归属记录失败: session_id={session_id!r}, {exc}"
            )

    def _resolve_stream_api(self) -> Any:
        """返回注入的 ``stream_api`` double，或延迟导入框架 ``stream_api``。"""

        if self._stream_api is not None:
            return self._stream_api
        from src.app.plugin_system.api import stream_api as framework_stream_api

        return framework_stream_api

    def _resolve_stream_id_factory(self) -> Callable[[str, str], str]:
        """返回注入的 stream_id 工厂，或延迟导入 ``ChatStream`` 的实现。"""

        if self._stream_id_factory is not None:
            return self._stream_id_factory

        def factory(platform: str, user_id: str) -> str:
            from src.app.plugin_system.types import ChatStream

            return ChatStream.generate_stream_id(platform, user_id=user_id)

        return factory


def _utc_now_iso() -> str:
    """返回带时区的当前 UTC 时间（ISO 8601）。"""

    from datetime import UTC, datetime

    return datetime.now(UTC).isoformat()


def _join_and_truncate(chunks: list[str], max_characters: int) -> str:
    """按顺序拼接事件文本并截断到 ``max_characters``。**

    保留尾部：会话结论通常在最后几条事件里。省略号前缀也计入上限，确保
    返回值长度严格不超过 ``max_characters``。
    """

    joined = "\n".join(chunks)
    if len(joined) <= max_characters:
        return joined
    prefix = "…\n"
    if max_characters <= len(prefix):
        return joined[-max_characters:]
    return prefix + joined[-(max_characters - len(prefix)):]


__all__ = [
    "DshSessionSummarizer",
    "DshSessionSummary",
    "DshStreamDisposer",
]
