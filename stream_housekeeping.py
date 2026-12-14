"""DSH 消息流生命周期治理：自动移除长时间无更新的 MoFox 私聊流。

Adapter 把每个 DSH ``sessionId`` 映射成一条 ``platform=dsh`` 的 Neo-MoFox
私聊流，会话结束后这些流会一直留在 ``ChatStreams`` 表里。本模块按
``stream_api`` 的权威元信息巡检。

**核验流程（两阶段，绕过 ``get_stream_info`` 的 ``alru_cache``）**

``stream_api.get_stream_info`` 带 ``@alru_cache(maxsize=256)``，而框架的
``clear_cache`` / ``delete_stream`` / ``_update_stream_active_time`` **都不会**
失效这份缓存。因此绝不能靠「先 ``clear_stream_cache`` 再读」拿真实活跃
时间——那样既读不到真实值，又会把其他平台私聊流的内存 ``ChatStream``、
``StreamContext`` 与流级锁全部驱逐。本模块改为：

1. ``get_stream_ids_from_db("private")`` 列出 DB 中的私聊流；
2. ``get_stream_info(stream_id)`` 读不可变元数据，先按
   ``platform == "dsh"`` 过滤——**非 DSH 流立即跳过，全程不触碰其内存状态**；
3. 缓存 ``last_active_time`` 未超时则直接跳过；
4. 缓存显示超时后进入两阶段核验：
   - **阶段 A（内存实时态）**：``get_stream(stream_id)`` 纯内存查表。若流正在
     处理（``is_chatter_processing``）或有未读消息，立即保护跳过；若内存
     ``last_active_time`` 未超时，跳过；
   - **阶段 B（删前 DB 二次核验）**：``build_stream_from_database(stream_id)``
     直查 ``ChatStreams`` 表，不经过 ``alru_cache``、不写入内存单例字典。
     流已不存在或真实活跃时间未超时，一律跳过；
5. 仅在真实 DB 活跃时间确认超时后才 ``delete_stream``。

安全边界：

- 保护集合无法完整构建时**中止本次巡检且零删除**（绝不静默放行）；
- ``last_active_time`` 无法解析或非有限值时保守跳过；
- 存在 pending 交互（question / approval）的 session 对应流不删除；
- 其他平台的流一律不碰。

``stream_api`` 与 ``ChatStream`` 都在方法内延迟导入（框架建议不要在模块
导入期依赖它们），测试可注入 double。
"""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from src.app.plugin_system.api.log_api import get_logger

_logger = get_logger("dsh_adapter.stream_housekeeping", display="DSH Stream Housekeeping")

DEFAULT_PLATFORM = "dsh"
DEFAULT_IDLE_SECONDS = 24 * 60 * 60.0
#: 判定 epoch 毫秒的粗略阈值（公元 2286 年之前的秒级时间戳都远小于它）。
_MILLISECOND_THRESHOLD = 1e12

StreamIdFactory = Callable[[str, str], str]
ProtectedSessionIds = Callable[[], Awaitable[Sequence[str]]]


class DshProtectionError(RuntimeError):
    """受保护流集合无法完整构建时抛出；调用方必须中止本次巡检。"""


def parse_last_active_time(raw: Any) -> float | None:
    """把 ``last_active_time`` 解析为 epoch 秒；无法解析时返回 ``None``。

    兼容三种常见形状：epoch 秒、epoch 毫秒与 ISO 8601 字符串（``Z`` 后缀
    与无时区按 UTC 处理）。布尔值、0、负数、非有限值（``NaN`` / ``inf``）
    与非法字符串一律返回 ``None``，由调用方保守跳过。

    ``NaN`` 必须被拒绝：``now - nan < idle_seconds`` 求值为 ``False``，
    若放行会直接绕过阈值判定导致误删。
    """

    if isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        value = float(raw)
        if not math.isfinite(value) or value <= 0:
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
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.timestamp()
    return None


def _require_positive_finite(value: Any, name: str) -> float:
    """校验阈值参数为有限正数，否则抛 ``ValueError``。"""

    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) <= 0
    ):
        raise ValueError(f"{name} 必须是大于 0 的有限数值")
    return float(value)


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
    """按真实活跃时间清理长期无更新的 DSH 私聊流。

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
        summarizer: Any | None = None,
        summarize_before_destroy: bool = True,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """初始化巡检器；``idle_seconds`` 必须是有限正数。"""

        if not platform:
            raise ValueError("platform 必须是非空字符串")
        self._platform = platform
        self._idle_seconds = _require_positive_finite(idle_seconds, "idle_seconds")
        self._delete_messages = bool(delete_messages)
        self._stream_api = stream_api
        self._stream_id_factory = stream_id_factory
        self._ownership = ownership
        self._protected_session_ids = protected_session_ids
        self._summarizer = summarizer
        self._summarize_before_destroy = bool(summarize_before_destroy)
        self._clock = clock
        self._stream_to_session: dict[str, str] | None = None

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
        """执行一次巡检并返回报告。

        ``stream_api`` 整体不可用或保护集合无法构建时抛异常，**且保证零删除**。
        """

        api = self._resolve_stream_api()
        stream_ids = await api.get_stream_ids_from_db("private")
        # 保护集合必须先完整构建：失败则抛 DshProtectionError，绝不在保护
        # 机制失效的情况下执行任何删除。
        protected_stream_ids = await self._resolve_protected_stream_ids()
        self._stream_to_session = None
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
                # 只读不可变元数据；绝不调用 clear_stream_cache（它会驱逐
                # 全平台流的内存实例与流级锁，且不会失效 get_stream_info 缓存）。
                info = await api.get_stream_info(stream_id)
            except Exception as exc:
                errors.append(f"{stream_id}: 读取流信息失败: {exc}")
                continue
            if not isinstance(info, dict):
                continue
            # 先按平台过滤：非 DSH 流立即跳过，完全不触碰其内存状态。
            if info.get("platform") != self._platform:
                continue
            candidates += 1
            if stream_id in protected_stream_ids:
                protected.append(stream_id)
                continue
            cached_last_active = parse_last_active_time(info.get("last_active_time"))
            if cached_last_active is None:
                errors.append(f"{stream_id}: last_active_time 无法解析，已跳过")
                continue
            if now - cached_last_active < self._idle_seconds:
                continue
            verdict = await self._confirm_idle(api, stream_id, now, protected, errors)
            if verdict is not True:
                continue
            await self._finalize_summary(stream_id)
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
            await self._forget_ownership(stream_id, errors)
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

    async def _confirm_idle(
        self,
        api: Any,
        stream_id: str,
        now: float,
        protected: list[str],
        errors: list[str],
    ) -> bool:
        """缓存显示超时后，两阶段核验真实活跃状态；确认超时才返回 ``True``。

        阶段 A 查内存实时态（纯内存查表，不查 DB、不驱逐缓存）；
        阶段 B 删前直查 DB（绕过 ``alru_cache``，不污染内存单例）。
        任一阶段无法确认或显示仍活跃，一律返回 ``False`` 保守跳过。
        """

        # ── 阶段 A：内存实时态 ──────────────────────────────────────────
        try:
            live_stream = await api.get_stream(stream_id)
        except Exception as exc:
            errors.append(f"{stream_id}: 读取内存流失败: {exc}")
            return False
        if live_stream is not None:
            context = getattr(live_stream, "context", None)
            if getattr(context, "is_chatter_processing", False):
                protected.append(stream_id)
                return False
            if getattr(context, "unread_messages", None):
                protected.append(stream_id)
                return False
            live_last_active = parse_last_active_time(
                getattr(live_stream, "last_active_time", None)
            )
            if live_last_active is None:
                errors.append(f"{stream_id}: 内存流 last_active_time 无法解析，已跳过")
                return False
            if now - live_last_active < self._idle_seconds:
                return False

        # ── 阶段 B：删前 DB 二次核验 ────────────────────────────────────
        try:
            db_stream = await api.build_stream_from_database(stream_id)
        except Exception as exc:
            errors.append(f"{stream_id}: 删前 DB 核验失败: {exc}")
            return False
        if db_stream is None:
            # 流已不存在，无需删除。
            return False
        real_last_active = parse_last_active_time(
            getattr(db_stream, "last_active_time", None)
        )
        if real_last_active is None:
            errors.append(f"{stream_id}: DB 流 last_active_time 无法解析，已跳过")
            return False
        return now - real_last_active >= self._idle_seconds

    async def run(
        self,
        interval_seconds: float,
        *,
        first_delay_seconds: float | None = None,
    ) -> None:
        """按固定间隔循环巡检；单次巡检异常只记录日志，不终止循环。

        ``first_delay_seconds`` 控制首轮巡检前的等待时间。默认用较短延迟
        （上限 60 秒）先跑一次，避免重启后要等满一个完整间隔才清理闲置流。
        """

        interval = _require_positive_finite(interval_seconds, "interval_seconds")
        delay = (
            interval
            if first_delay_seconds is None
            else _require_positive_finite(first_delay_seconds, "first_delay_seconds")
        )
        first = True
        while True:
            await asyncio.sleep(delay if first else interval)
            first = False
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
        """返回注入的 stream_id 工厂，或延迟导入 ``ChatStream`` 的实现。

        工厂解析或导入失败（如框架调整了 ``ChatStream`` 路径）时抛异常，
        由 :meth:`_resolve_protected_stream_ids` 上抛中止巡检。
        """

        if self._stream_id_factory is not None:
            return self._stream_id_factory

        def factory(platform: str, user_id: str) -> str:
            from src.app.plugin_system.types import ChatStream

            return ChatStream.generate_stream_id(platform, user_id=user_id)

        return factory

    async def _resolve_protected_stream_ids(self) -> frozenset[str]:
        """把受保护 session（存在 pending 交互）换算成 stream_id 集合。

        无法为任一 session 计算 stream_id 时抛 :class:`DshProtectionError`：
        保护集合不完整意味着可能删掉仍有 pending 交互的活跃流，必须中止。
        """

        if self._protected_session_ids is None:
            return frozenset()
        session_ids = await self._protected_session_ids()
        factory = self._resolve_stream_id_factory()
        protected: set[str] = set()
        for session_id in session_ids:
            if not isinstance(session_id, str) or not session_id:
                raise DshProtectionError(
                    f"受保护 session ID 非法: {session_id!r}，中止巡检以免误删"
                )
            try:
                protected.add(factory(self._platform, session_id))
            except Exception as exc:
                raise DshProtectionError(
                    f"无法为 session {session_id!r} 计算 stream_id，中止巡检以免误删: {exc}"
                ) from exc
        return frozenset(protected)

    async def _finalize_summary(self, stream_id: str) -> None:
        """删除闲置流前按配置落盘摘要或丢弃缓冲（失败只记录，不阻塞删除）。"""

        if self._summarizer is None:
            return
        session_id = self._resolve_session_id(stream_id)
        if session_id is None:
            return
        if not self._summarize_before_destroy:
            self._summarizer.discard(session_id)
            return
        try:
            await self._summarizer.flush(session_id)
        except Exception as exc:
            _logger.warning(
                f"清理闲置流前生成会话摘要失败（不阻塞删除）: "
                f"session_id={session_id!r}, {exc}"
            )

    async def _forget_ownership(self, stream_id: str, errors: list[str]) -> None:
        """流被删除后同步移除其 session 归属记录（失败只记录，不影响删除）。"""

        if self._ownership is None:
            return
        session_id = self._resolve_session_id(stream_id)
        if session_id is None:
            return
        try:
            await self._ownership.forget(session_id)
        except Exception as exc:
            errors.append(f"{stream_id}: 移除 session 归属记录失败: {exc}")

    def _resolve_session_id(self, stream_id: str) -> str | None:
        """按 stream_id 反查 session ID；无法确定时返回 ``None``。

        ``StreamManager.get_stream_info`` 只返回 ``stream_id / platform /
        chat_type / group_id / group_name / person_id / message_count /
        last_active_time / created_at``，**不含** ``user_id`` 或 ``session_id``，
        因此只能从归属表反查。映射表在单次 ``sweep`` 内按需构建一次并复用，
        避免每删一条流都重算全部 session。
        """

        if self._ownership is None:
            return None
        if self._stream_to_session is None:
            factory = self._resolve_stream_id_factory()
            mapping: dict[str, str] = {}
            for session_id in self._ownership.session_ids():
                if not isinstance(session_id, str) or not session_id:
                    continue
                try:
                    mapping[factory(self._platform, session_id)] = session_id
                except Exception as exc:
                    _logger.debug(f"跳过无法换算 stream_id 的 session {session_id!r}: {exc}")
            self._stream_to_session = mapping
        return self._stream_to_session.get(stream_id)


__all__ = [
    "DEFAULT_IDLE_SECONDS",
    "DEFAULT_PLATFORM",
    "DshProtectionError",
    "DshStreamHousekeeper",
    "DshSweepReport",
    "parse_last_active_time",
]
