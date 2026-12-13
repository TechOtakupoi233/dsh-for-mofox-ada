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
from datetime import datetime, timezone
from typing import Any

from src.app.plugin_system.api import storage_api

STORE_NAME = "dsh_adapter"
DATA_NAME = "session_ownership"
PERSISTED_VERSION = 1

#: 视为「MoFox 主动发起」的 DSH 一元 RPC（点分方法名）。
INITIATING_METHODS: frozenset[str] = frozenset(
    {"session.create", "session.fork", "session.prompt"}
)
#: 方法 payload 中代表「本次操作目标 session」的键。
_PAYLOAD_SESSION_KEYS: tuple[str, ...] = ("sessionId", "session_id")
#: 结果值中代表 session 标识的键。
_RESULT_SESSION_KEYS: tuple[str, ...] = ("sessionId", "session_id")
#: ``{"session": {"id": ...}}`` 形状里允许的内层键。
_NESTED_SESSION_KEYS: tuple[str, ...] = ("id", "sessionId", "session_id")
_MAX_RESULT_DEPTH = 5
_MAX_COLLECTED_IDS = 8

LoadFunc = Callable[[str, str], Awaitable[dict[str, Any] | None]]
SaveFunc = Callable[[str, str, dict[str, Any]], Awaitable[None]]


def _utc_now_iso() -> str:
    """返回带时区的当前 UTC 时间（ISO 8601）。"""

    return datetime.now(timezone.utc).isoformat()


def _collect_result_session_ids(value: Any, depth: int = 0) -> list[str]:
    """在 RPC 结果值中递归收集 session 标识（深度与数量均有上限）。"""

    if depth > _MAX_RESULT_DEPTH:
        return []
    found: list[str] = []
    if isinstance(value, dict):
        for key, item in value.items():
            if key in _RESULT_SESSION_KEYS:
                if isinstance(item, str) and item.strip():
                    found.append(item.strip())
                continue
            if key == "session" and isinstance(item, dict):
                for inner_key in _NESTED_SESSION_KEYS:
                    inner = item.get(inner_key)
                    if isinstance(inner, str) and inner.strip():
                        found.append(inner.strip())
            found.extend(_collect_result_session_ids(item, depth + 1))
    elif isinstance(value, list):
        for item in value:
            found.extend(_collect_result_session_ids(item, depth + 1))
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
    ``session.prompt`` 才算发起；失败调用不登记，避免把根本没建起来的会话
    误判为 MoFox 侧会话。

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

    async def load(self) -> None:
        """从持久化数据恢复全部归属记录；数据不存在时初始化为空。

        先完整校验再整体替换内存状态：损坏数据抛 ``ValueError`` 且不影响
        当前内存状态。
        """

        async with self._lock:
            raw = await self._load_func(STORE_NAME, DATA_NAME)
            if raw is None:
                self._items = {}
                return
            self._items = self._validate_persisted(raw)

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
        """判断指定 session 是否由 MoFox 侧主动发起（无锁内存读）。"""

        if not isinstance(session_id, str) or not session_id:
            return False
        return session_id in self._items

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
        """在锁内持久化当前状态；失败时回滚内存到快照并重抛异常。"""

        try:
            await self._save_func(STORE_NAME, DATA_NAME, self._to_persisted())
        except Exception:
            self._items = snapshot
            raise


__all__ = [
    "DshSessionOwnership",
    "DshSessionOwnershipRecord",
    "INITIATING_METHODS",
    "extract_initiated_session_ids",
]
