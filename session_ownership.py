"""DSH session 归属登记：记录哪些 session 由 MoFox 侧主动发起。

「MoFox 侧主动发起」指 MoFox 通过本插件向 DSH 发起的会话动作：

- ``session.create`` / ``session.fork`` 创建出来的会话；
- ``session.prompt`` 提示过的会话（包含 Adapter 把私聊流文本转成的 prompt）。

用户直接在 DSH Web UI 里新建并对话的会话不在此列。Adapter 在
``interaction.subscription_scope = "mofox_initiated"`` 时只放行已登记的
session 事件。

本模块只做登记与查询，不访问网络。持久化默认走 ``storage_api`` 的 JSON
store：进程重启后归属关系必须仍然有效，否则重启会把历史会话的事件全部
丢弃。所有 mutation 在 ``asyncio.Lock`` 内完成「改内存 + 落盘」，落盘失败
回滚内存状态。
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

from src.app.plugin_system.api import storage_api

STORE_NAME = "dsh_adapter"
DATA_NAME = "session_ownership"
PERSISTED_VERSION = 1

#: 视为「MoFox 主动发起」的 DSH 一元 RPC（点分方法名）。
#:
#: ``subagent.prompt`` 纳入登记：它由 MoFox 侧发起并派生新子会话，其事件
#: 同样应被 ``mofox_initiated`` 范围放行，否则子代理进度会被静默丢弃。
INITIATING_METHODS: frozenset[str] = frozenset(
    {"session.create", "session.fork", "session.prompt", "subagent.prompt"}
)
#: 方法 payload 中代表「本次操作目标 session」的键。
_PAYLOAD_SESSION_KEYS: tuple[str, ...] = ("sessionId", "session_id")
#: 结果值中代表「新建 / 目标会话」标识的键（仅读顶层，不递归）。
_RESULT_SESSION_KEYS: tuple[str, ...] = (
    "sessionId",
    "session_id",
    "id",
    "childSessionId",
)
#: ``{"session": {...}}`` / ``{"data": {"session": {...}}}`` 形状里允许的内层键。
_NESTED_SESSION_KEYS: tuple[str, ...] = ("id", "sessionId", "session_id")
#: 只允许下钻的单对象包装键；**绝不**遍历 ``source`` / ``parent`` /
#: ``parentSession`` / ``origin`` 等父会话字段，也绝不遍历列表或深层嵌套。
_NESTED_WRAPPER_KEYS: tuple[str, ...] = ("session", "data")
_MAX_COLLECTED_IDS = 8

LoadFunc = Callable[[str, str], Awaitable[dict[str, Any] | None]]
SaveFunc = Callable[[str, str, dict[str, Any]], Awaitable[None]]


def _utc_now_iso() -> str:
    """返回带时区的当前 UTC 时间（ISO 8601）。"""

    return datetime.now(UTC).isoformat()


def _read_session_keys(container: dict[str, Any], keys: tuple[str, ...]) -> list[str]:
    """从单个 dict 的指定键中读取非空 session ID（按 keys 顺序）。"""

    found: list[str] = []
    for key in keys:
        value = container.get(key)
        if isinstance(value, str) and value.strip():
            found.append(value.strip())
    return found


def _collect_result_session_ids(value: Any) -> list[str]:
    """显式读取 RPC 结果中代表「新建 / 目标会话」的 ID。

    只读三个明确位置，**不做无差别深度递归**：

    1. 顶层 ``value["sessionId"] / ["session_id"] / ["id"] / ["childSessionId"]``；
    2. ``value["session"]``（dict）内的同组键；
    3. ``value["data"]``（dict）的顶层键，或其 ``data["session"]``（dict）。

    特意不遍历 ``source`` / ``parent`` / ``parentSession`` / ``origin``、任何
    列表与更深层嵌套：``session.fork`` 结果里带父会话 ID 时，父会话不是本次
    发起的新会话，登记它会让用户自建会话被误判为 MoFox 侧会话。
    """

    if not isinstance(value, dict):
        return []
    found = _read_session_keys(value, _RESULT_SESSION_KEYS)
    for wrapper_key in _NESTED_WRAPPER_KEYS:
        wrapper = value.get(wrapper_key)
        if not isinstance(wrapper, dict):
            continue
        found.extend(_read_session_keys(wrapper, _RESULT_SESSION_KEYS))
        inner_session = wrapper.get("session")
        if isinstance(inner_session, dict):
            found.extend(_read_session_keys(inner_session, _NESTED_SESSION_KEYS))
    return found


def extract_initiated_session_ids(
    method: str,
    payload: dict[str, Any],
    *,
    ok: bool,
    value: Any = None,
) -> tuple[str, ...]:
    """从一次 MoFox 侧 DSH RPC 中提取「主动发起」的 session ID。

    只有成功（``ok=True``）的 ``session.create`` / ``session.fork`` /
    ``session.prompt`` / ``subagent.prompt`` 才算发起；失败调用不登记，避免把
    根本没建起来的会话误判为 MoFox 侧会话。

    ``session.fork`` 与 ``subagent.prompt`` 的 payload 里带的是**父会话** ID，
    特意不登记：父会话可能是用户在 DSH Web UI 自建的，登记它会让外部会话被
    误判为 MoFox 侧会话。这两类方法只从结果值取新建的子会话。

    Args:
        method: 点分方法名（``session.prompt`` 等）。
        payload: 调用时使用的扁平业务参数。
        ok: RPC 业务结果是否成功。
        value: RPC 成功时的结果值（用于 ``create`` / ``fork`` 取新会话 ID）。

    Returns:
        去重后按发现顺序排列的 session ID，最多 ``_MAX_COLLECTED_IDS`` 个。
    """

    if not ok:
        return ()
    name = method.strip()
    if name not in INITIATING_METHODS:
        return ()
    collected: list[str] = []
    if name in {"session.create", "session.prompt"} and isinstance(payload, dict):
        for key in _PAYLOAD_SESSION_KEYS:
            raw = payload.get(key)
            if isinstance(raw, str) and raw.strip():
                collected.append(raw.strip())
                break
    collected.extend(_collect_result_session_ids(value))
    unique: list[str] = []
    for session_id in collected:
        if session_id not in unique:
            unique.append(session_id)
        if len(unique) >= _MAX_COLLECTED_IDS:
            break
    return tuple(unique)


@dataclass(frozen=True, slots=True)
class DshSessionOwnershipRecord:
    """表示一条 session 归属登记记录。"""

    session_id: str
    source: str
    first_marked_at: str
    last_marked_at: str

    def to_persisted_dict(self) -> dict[str, Any]:
        """返回可 JSON 序列化的持久化表示。"""

        return {
            "session_id": self.session_id,
            "source": self.source,
            "first_marked_at": self.first_marked_at,
            "last_marked_at": self.last_marked_at,
        }

    @classmethod
    def from_persisted_dict(
        cls,
        raw: dict[str, Any],
        *,
        key: str,
    ) -> DshSessionOwnershipRecord:
        """从持久化字典恢复记录；形状损坏时抛 ValueError。"""

        session_id = raw.get("session_id")
        if not isinstance(session_id, str) or not session_id:
            raise ValueError(f"归属记录 {key!r} 的 session_id 缺失或不是非空字符串")
        if session_id != key:
            raise ValueError(
                f"存储键 {key!r} 与记录 session_id {session_id!r} 不一致"
            )
        source = raw.get("source")
        if not isinstance(source, str) or not source:
            raise ValueError(f"归属记录 {key!r} 的 source 缺失或不是非空字符串")
        first_marked_at = raw.get("first_marked_at")
        last_marked_at = raw.get("last_marked_at")
        if not isinstance(first_marked_at, str) or not first_marked_at:
            raise ValueError(f"归属记录 {key!r} 的 first_marked_at 非法")
        if not isinstance(last_marked_at, str) or not last_marked_at:
            raise ValueError(f"归属记录 {key!r} 的 last_marked_at 非法")
        return cls(
            session_id=session_id,
            source=source,
            first_marked_at=first_marked_at,
            last_marked_at=last_marked_at,
        )


class DshSessionOwnership:
    """管理「MoFox 主动发起」的 DSH session 归属关系。

    ``mark`` / ``forget`` 在 ``asyncio.Lock`` 内完成读改写并落盘，保存失败
    回滚内存状态；``is_initiated`` 是无锁内存读，供 Adapter 高频过滤使用。
    ``load_func`` / ``save_func`` 默认使用 ``storage_api.load_json`` /
    ``storage_api.save_json``，测试可注入内存 double。

    另外维护一份**仅内存**的 in-flight 引用计数：``session.prompt`` 在 HTTP
    响应返回前就可能被 DSH 经 WebSocket 推送早期事件，调用前预登记可避免这些
    事件在 ``mofox_initiated`` 范围下被误丢弃。in-flight 条目不落盘，调用
    失败且此前未归属时回滚。使用引用计数而非集合：同一 session 并发发起多次
    调用时，先返回/先失败的一次不会清掉另一次仍在进行中的保护。
    """

    def __init__(
        self,
        *,
        load_func: LoadFunc | None = None,
        save_func: SaveFunc | None = None,
        now_func: Callable[[], str] | None = None,
    ) -> None:
        """初始化归属登记表；测试可注入内存持久化与固定时钟。"""

        self._load_func: LoadFunc = (
            load_func if load_func is not None else storage_api.load_json
        )
        self._save_func: SaveFunc = (
            save_func if save_func is not None else storage_api.save_json
        )
        self._now: Callable[[], str] = now_func if now_func is not None else _utc_now_iso
        self._lock = asyncio.Lock()
        self._items: dict[str, DshSessionOwnershipRecord] = {}
        self._inflight: dict[str, int] = {}
        self._persistence_blocked = False

    @property
    def persistence_blocked(self) -> bool:
        """持久化文件加载失败后为 True；此时拒绝写回以免覆盖损坏的原文件。"""

        return self._persistence_blocked

    def block_persistence(self) -> None:
        """标记持久化文件已损坏，禁止后续写回（保留现场便于排查/恢复）。"""

        self._persistence_blocked = True

    async def load(self) -> None:
        """从持久化数据恢复全部归属记录；数据不存在时初始化为空。

        先完整校验再整体替换内存状态：损坏数据抛 ``ValueError`` 且不影响
        当前内存状态。调用方应捕获后调用 :meth:`block_persistence`，避免
        后续 ``mark`` 用只有 1 条记录的新表覆盖掉损坏的原文件。
        """

        async with self._lock:
            raw = await self._load_func(STORE_NAME, DATA_NAME)
            if raw is None:
                self._items = {}
                return
            self._items = self._validate_persisted(raw)

    def mark_inflight(self, session_id: str) -> None:
        """预登记一个 in-flight session（仅内存，不落盘，引用计数 +1）。"""

        if isinstance(session_id, str) and session_id.strip():
            normalized = session_id.strip()
            self._inflight[normalized] = self._inflight.get(normalized, 0) + 1

    def discard_inflight(self, session_id: str) -> None:
        """撤销一次 in-flight 预登记（引用计数 -1，归零时移除）。"""

        normalized = session_id.strip() if isinstance(session_id, str) else ""
        count = self._inflight.get(normalized)
        if count is None:
            return
        if count <= 1:
            del self._inflight[normalized]
        else:
            self._inflight[normalized] = count - 1

    def inflight_count(self, session_id: str) -> int:
        """返回指定 session 当前 in-flight 引用计数（供测试与诊断）。"""

        if not isinstance(session_id, str) or not session_id:
            return 0
        return self._inflight.get(session_id, 0)

    async def mark(self, session_id: str, *, source: str) -> bool:
        """登记一个 MoFox 主动发起的 session；返回 True 表示首次登记。

        已登记的 session 只刷新 ``last_marked_at`` 与 ``source``，保留首次
        登记时间，便于排查归属来源。
        """

        if not isinstance(session_id, str) or not session_id.strip():
            raise ValueError("session_id 必须是非空字符串")
        if not isinstance(source, str) or not source.strip():
            raise ValueError("source 必须是非空字符串")
        normalized = session_id.strip()
        now = self._now()
        async with self._lock:
            snapshot = dict(self._items)
            existing = self._items.get(normalized)
            if existing is None:
                self._items[normalized] = DshSessionOwnershipRecord(
                    session_id=normalized,
                    source=source.strip(),
                    first_marked_at=now,
                    last_marked_at=now,
                )
            else:
                self._items[normalized] = replace(
                    existing,
                    source=source.strip(),
                    last_marked_at=now,
                )
            await self._persist_or_rollback(snapshot)
            return existing is None

    def is_initiated(self, session_id: str) -> bool:
        """判断指定 session 是否由 MoFox 侧主动发起（无锁内存读）。

        in-flight 预登记的 session 也算已发起：``session.prompt`` 的早期事件
        可能在 RPC 响应返回前就到达，此时必须放行。
        """

        if not isinstance(session_id, str) or not session_id:
            return False
        return session_id in self._items or session_id in self._inflight

    async def forget(self, session_id: str) -> bool:
        """移除一条归属记录；返回 True 表示确实存在并已移除。"""

        if not isinstance(session_id, str) or not session_id:
            return False
        async with self._lock:
            if session_id not in self._items:
                return False
            snapshot = dict(self._items)
            del self._items[session_id]
            await self._persist_or_rollback(snapshot)
            return True

    def session_ids(self) -> tuple[str, ...]:
        """返回当前已登记的全部 session ID（按登记顺序）。"""

        return tuple(self._items)

    def snapshot(self) -> dict[str, dict[str, Any]]:
        """返回与内部状态分离的归属记录快照。"""

        return {
            session_id: record.to_persisted_dict()
            for session_id, record in self._items.items()
        }

    def _to_persisted(self) -> dict[str, Any]:
        """序列化全部归属记录为持久化格式。"""

        return {
            "version": PERSISTED_VERSION,
            "items": {
                session_id: record.to_persisted_dict()
                for session_id, record in self._items.items()
            },
        }

    @staticmethod
    def _validate_persisted(raw: dict[str, Any]) -> dict[str, DshSessionOwnershipRecord]:
        """校验并反序列化持久化数据；任何损坏都明确抛 ValueError。"""

        if not isinstance(raw, dict):
            raise ValueError("session_ownership 数据不是 JSON 对象")
        version = raw.get("version")
        if version != PERSISTED_VERSION:
            raise ValueError(
                f"不支持的持久化版本: {version!r}（期望 {PERSISTED_VERSION}）"
            )
        raw_items = raw.get("items")
        if not isinstance(raw_items, dict):
            raise ValueError("session_ownership 的 items 字段不是 JSON 对象")
        items: dict[str, DshSessionOwnershipRecord] = {}
        for session_id, raw_item in raw_items.items():
            if not isinstance(raw_item, dict):
                raise ValueError(f"归属记录 {session_id!r} 不是 JSON 对象")
            items[session_id] = DshSessionOwnershipRecord.from_persisted_dict(
                raw_item, key=session_id
            )
        return items

    async def _persist_or_rollback(
        self,
        snapshot: dict[str, DshSessionOwnershipRecord],
    ) -> None:
        """在锁内持久化当前状态；失败时回滚内存到快照并重抛异常。

        加载阶段已确认文件损坏（:meth:`block_persistence`）时**拒绝写回**：
        否则首次 ``mark`` 会用只有 1 条记录的新表覆盖掉损坏的原文件，彻底
        销毁排查与恢复的可能。
        """

        if self._persistence_blocked:
            self._items = snapshot
            raise RuntimeError(
                "session_ownership 持久化文件加载失败，已拒绝写回以保留损坏现场；"
                "请修复或删除该文件后重启插件"
            )
        try:
            await self._save_func(STORE_NAME, DATA_NAME, self._to_persisted())
        except Exception:
            self._items = snapshot
            raise


__all__ = [
    "INITIATING_METHODS",
    "DshSessionOwnership",
    "DshSessionOwnershipRecord",
    "extract_initiated_session_ids",
]
