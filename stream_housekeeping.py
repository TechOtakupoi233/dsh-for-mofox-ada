"""DSH 消息流生命周期治理：自动移除长时间无更新的 MoFox 私聊流。

Adapter 把每个 DSH ``sessionId`` 映射成一条 ``platform=dsh`` 的 Neo-MoFox
私聊流，会话结束后这些流会一直留在 ``ChatStreams`` 表里。本模块按
``stream_api`` 的权威元信息巡检：

1. ``get_stream_ids_from_db("private")`` 列出 DB 中的私聊流；
2. ``clear_stream_cache`` + ``get_stream_info`` 读取 ``platform`` 与
   ``last_active_time``（``get_stream_info`` 带 ``alru_cache``，必须先让
   缓存失效，否则可能拿到过期的活跃时间而误删活跃流）；
3. 只处理 ``platform == "dsh"`` 且距今超过 ``idle_seconds`` 的流；
4. ``delete_stream(stream_id, delete_messages=...)`` 移除。

安全边界：

- ``last_active_time`` 无法解析时**保守跳过**，绝不删除；
- 存在 pending 交互（question / approval）的 session 对应流不删除；
- 其他平台的流一律不碰。

``stream_api`` 与 ``ChatStream`` 都在方法内延迟导入（框架建议不要在模块
导入期依赖它们），测试可注入 double。
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from src.app.plugin_system.api.log_api import get_logger

_logger = get_logger("dsh_adapter.stream_housekeeping", display="DSH Stream Housekeeping")

DEFAULT_PLATFORM = "dsh"
DEFAULT_IDLE_SECONDS = 24 * 60 * 60.0
#: 判定 epoch 毫秒的粗略阈值（公元 2286 年之前的秒级时间戳都远小于它）。
_MILLISECOND_THRESHOLD = 1e12

StreamIdFactory = Callable[[str, str], str]
ProtectedSessionIds = Callable[[], Awaitable[Sequence[str]]]


def parse_last_active_time(raw: Any) -> float | None:
    """把 ``last_active_time`` 解析为 epoch 秒；无法解析时返回 ``None``。

    兼容三种常见形状：epoch 秒、epoch 毫秒与 ISO 8601 字符串（``Z`` 后缀
    与无时区按 UTC 处理）。布尔值、0、负数与非法字符串一律返回 ``None``，
    由调用方保守跳过。
    """

    if isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        value = float(raw)
        if value <= 0:
            return None
        return value / 1000.0 if value > _MILLISECOND_THRESHOLD else value
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            numeric = float(text)
        except ValueError:
            numeric = None
        if numeric is not None:
            return parse_last_active_time(numeric)
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    return None


@dataclass(frozen=True, slots=True)
class DshSweepReport:
    """一次巡检的结构化结果（不含任何消息内容）。"""

    scanned: int = 0
    candidates: int = 0
    deleted: tuple[str, ...] = ()
    protected: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """返回可 JSON 序列化的巡检结果。"""

        return {
            "scanned": self.scanned,
            "candidates": self.candidates,
            "deleted": list(self.deleted),
            "protected": list(self.protected),
            "errors": list(self.errors),
        }


class DshStreamHousekeeper:
    """按 ``last_active_time`` 清理长期无更新的 DSH 私聊流。

    ``sweep`` 执行一次完整巡检并返回报告；``run`` 按固定间隔循环巡检，
    单次失败只记录日志不终止循环。所有外部依赖（``stream_api``、stream_id
    工厂、pending session 提供者、时钟）都可注入，便于测试。
    """

    def __init__(
        self,
        *,
        platform: str = DEFAULT_PLATFORM,
        idle_seconds: float = DEFAULT_IDLE_SECONDS,
        delete_messages: bool = True,
        stream_api: Any | None = None,
        stream_id_factory: StreamIdFactory | None = None,
        ownership: Any | None = None,
        protected_session_ids: ProtectedSessionIds | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """初始化巡检器；``idle_seconds`` 必须大于 0。"""

        if not platform:
            raise ValueError("platform 必须是非空字符串")
        if (
            isinstance(idle_seconds, bool)
            or not isinstance(idle_seconds, (int, float))
            or idle_seconds <= 0
        ):
            raise ValueError("idle_seconds 必须大于 0")
        self._platform = platform
        self._idle_seconds = float(idle_seconds)
        self._delete_messages = bool(delete_messages)
        self._stream_api = stream_api
        self._stream_id_factory = stream_id_factory
        self._ownership = ownership
        self._protected_session_ids = protected_session_ids
        self._clock = clock

    @property
    def platform(self) -> str:
        """返回巡检目标平台。"""

        return self._platform

    @property
    def idle_seconds(self) -> float:
        """返回无更新判定阈值（秒）。"""

        return self._idle_seconds

    @property
    def delete_messages(self) -> bool:
        """返回删除流时是否连同消息一起删除。"""

        return self._delete_messages

    async def sweep(self) -> DshSweepReport:
        """执行一次巡检并返回报告；``stream_api`` 整体不可用时抛异常。"""

        api = self._resolve_stream_api()
        stream_ids = await api.get_stream_ids_from_db("private")
        protected_stream_ids = await self._resolve_protected_stream_ids()
        now = self._clock()
        scanned = 0
        candidates = 0
        deleted: list[str] = []
        protected: list[str] = []
        errors: list[str] = []
        for stream_id in stream_ids:
            if not isinstance(stream_id, str) or not stream_id:
                continue
            scanned += 1
            try:
                # get_stream_info 带 alru_cache：先失效缓存才能读到真实活跃时间
                api.clear_stream_cache(stream_id)
                info = await api.get_stream_info(stream_id)
            except Exception as exc:
                errors.append(f"{stream_id}: 读取流信息失败: {exc}")
                continue
            if not isinstance(info, dict):
                continue
            if info.get("platform") != self._platform:
                continue
            candidates += 1
            last_active = parse_last_active_time(info.get("last_active_time"))
            if last_active is None:
                errors.append(f"{stream_id}: last_active_time 无法解析，已跳过")
                continue
            if now - last_active < self._idle_seconds:
                continue
            if stream_id in protected_stream_ids:
                protected.append(stream_id)
                continue
            try:
                removed = await api.delete_stream(
                    stream_id,
                    delete_messages=self._delete_messages,
                )
            except Exception as exc:
                errors.append(f"{stream_id}: delete_stream 失败: {exc}")
                continue
            if removed is not True:
                errors.append(f"{stream_id}: delete_stream 未返回 True")
                continue
            deleted.append(stream_id)
            api.clear_stream_cache(stream_id)
            await self._forget_ownership(info, stream_id, errors)
        report = DshSweepReport(
            scanned=scanned,
            candidates=candidates,
            deleted=tuple(deleted),
            protected=tuple(protected),
            errors=tuple(errors),
        )
        _logger.info(
            "DSH 消息流巡检完成: "
            f"scanned={report.scanned}, candidates={report.candidates}, "
            f"deleted={len(report.deleted)}, protected={len(report.protected)}, "
            f"errors={len(report.errors)}"
        )
        return report

    async def run(self, interval_seconds: float) -> None:
        """按固定间隔循环巡检；单次巡检异常只记录日志，不终止循环。"""

        if interval_seconds <= 0:
            raise ValueError("interval_seconds 必须大于 0")
        while True:
            await asyncio.sleep(interval_seconds)
            try:
                await self.sweep()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                _logger.warning(f"DSH 消息流巡检失败，将在下一周期重试: {exc}")

    def _resolve_stream_api(self) -> Any:
        """返回注入的 ``stream_api`` double，或延迟导入框架 ``stream_api``。"""

        if self._stream_api is not None:
            return self._stream_api
        from src.app.plugin_system.api import stream_api as framework_stream_api

        return framework_stream_api

    def _resolve_stream_id_factory(self) -> StreamIdFactory:
        """返回注入的 stream_id 工厂，或延迟导入 ``ChatStream`` 的实现。"""

        if self._stream_id_factory is not None:
            return self._stream_id_factory

        def factory(platform: str, user_id: str) -> str:
            from src.app.plugin_system.types import ChatStream

            return ChatStream.generate_stream_id(platform, user_id=user_id)

        return factory

    async def _resolve_protected_stream_ids(self) -> frozenset[str]:
        """把受保护 session（存在 pending 交互）换算成 stream_id 集合。"""

        if self._protected_session_ids is None:
            return frozenset()
        session_ids = await self._protected_session_ids()
        factory = self._resolve_stream_id_factory()
        protected: set[str] = set()
        for session_id in session_ids:
            if not isinstance(session_id, str) or not session_id:
                continue
            try:
                protected.add(factory(self._platform, session_id))
            except Exception as exc:
                _logger.warning(
                    f"无法为 session {session_id!r} 计算 stream_id，跳过保护: {exc}"
                )
        return frozenset(protected)

    async def _forget_ownership(
        self,
        info: dict[str, Any],
        stream_id: str,
        errors: list[str],
    ) -> None:
        """流被删除后同步移除其 session 归属记录（失败只记录，不影响删除）。"""

        if self._ownership is None:
            return
        session_id = self._resolve_session_id(info, stream_id)
        if session_id is None:
            return
        try:
            await self._ownership.forget(session_id)
        except Exception as exc:
            errors.append(f"{stream_id}: 移除 session 归属记录失败: {exc}")

    def _resolve_session_id(self, info: dict[str, Any], stream_id: str) -> str | None:
        """从流信息或归属快照反查 session ID；无法确定时返回 ``None``。"""

        for key in ("user_id", "session_id"):
            value = info.get(key)
            if isinstance(value, str) and value:
                return value
        if self._ownership is None:
            return None
        factory = self._resolve_stream_id_factory()
        for session_id in self._ownership.session_ids():
            try:
                if factory(self._platform, session_id) == stream_id:
                    return session_id
            except Exception:
                continue
        return None


__all__ = [
    "DEFAULT_IDLE_SECONDS",
    "DEFAULT_PLATFORM",
    "DshStreamHousekeeper",
    "DshSweepReport",
    "parse_last_active_time",
]
