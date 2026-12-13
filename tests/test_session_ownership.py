"""DSH session 归属登记与「MoFox 主动发起」判定测试。"""

from __future__ import annotations

from typing import Any

import pytest

from plugins.dsh_adapter.session_ownership import (
    DshSessionOwnership,
    extract_initiated_session_ids,
)


class _MemoryStore:
    """提供可断言的内存 JSON 持久化 double。"""

    def __init__(self) -> None:
        self.data: dict[tuple[str, str], dict[str, Any]] = {}
        self.fail_on_save = False

    async def load(self, store: str, name: str) -> dict[str, Any] | None:
        """返回已保存的数据；未保存时返回 None。"""

        return self.data.get((store, name))

    async def save(self, store: str, name: str, data: dict[str, Any]) -> None:
        """保存数据；``fail_on_save`` 时抛异常模拟磁盘失败。"""

        if self.fail_on_save:
            raise RuntimeError("disk full")
        self.data[(store, name)] = data


def _make_ownership(
    store: _MemoryStore,
) -> DshSessionOwnership:
    """构造使用内存持久化与固定时钟的归属表。"""

    return DshSessionOwnership(
        load_func=store.load,
        save_func=store.save,
        now_func=lambda: "2026-08-15T00:00:00+00:00",
    )


def test_extract_prompt_session_id() -> None:
    """成功的 session.prompt 应登记 payload 里的 sessionId。"""

    assert extract_initiated_session_ids(
        "session.prompt", {"sessionId": "s-1"}, ok=True
    ) == ("s-1",)


def test_extract_ignores_failed_and_unrelated_calls() -> None:
    """失败调用与只读调用都不算「主动发起」。"""

    assert extract_initiated_session_ids(
        "session.prompt", {"sessionId": "s-1"}, ok=False
    ) == ()
    assert extract_initiated_session_ids(
        "session.list", {}, ok=True, value={"sessionId": "s-1"}
    ) == ()
    assert extract_initiated_session_ids("session.prompt", {}, ok=True) == ()


def test_extract_create_and_fork_result_ids() -> None:
    """create 合并 payload 与结果 ID；fork 只取结果里的新会话。"""

    assert extract_initiated_session_ids(
        "session.create",
        {"sessionId": "given"},
        ok=True,
        value={"session": {"id": "created"}},
    ) == ("given", "created")
    assert extract_initiated_session_ids(
        "session.fork",
        {"sessionId": "source"},
        ok=True,
        value={"sessionId": "child"},
    ) == ("child",)


def test_extract_dedupes_and_bounds_result_scan() -> None:
    """结果扫描要去重，并且不会无限递归。"""

    value = {
        "items": [{"sessionId": "a"}, {"sessionId": "a"}, {"sessionId": "b"}],
        "deep": {"l1": {"l2": {"l3": {"l4": {"l5": {"sessionId": "too-deep"}}}}}},
    }

    assert extract_initiated_session_ids("session.create", {}, ok=True, value=value) == (
        "a",
        "b",
    )


@pytest.mark.asyncio
async def test_mark_is_idempotent_and_persisted() -> None:
    """重复 mark 只刷新时间戳，且归属关系可跨重启恢复。"""

    store = _MemoryStore()
    ownership = _make_ownership(store)

    assert ownership.is_initiated("s-1") is False
    assert await ownership.mark("s-1", source="session.prompt") is True
    assert await ownership.mark("s-1", source="session.create") is False
    assert ownership.is_initiated("s-1") is True
    assert ownership.session_ids() == ("s-1",)
    assert ownership.snapshot()["s-1"]["source"] == "session.create"

    reloaded = DshSessionOwnership(load_func=store.load, save_func=store.save)
    await reloaded.load()
    assert reloaded.is_initiated("s-1") is True


@pytest.mark.asyncio
async def test_forget_removes_record() -> None:
    """forget 移除记录并落盘；重复移除返回 False。"""

    store = _MemoryStore()
    ownership = _make_ownership(store)
    await ownership.mark("s-1", source="session.prompt")

    assert await ownership.forget("s-1") is True
    assert await ownership.forget("s-1") is False
    assert ownership.is_initiated("s-1") is False


@pytest.mark.asyncio
async def test_save_failure_rolls_back_memory() -> None:
    """落盘失败必须回滚内存状态，避免「以为已登记」的假象。"""

    store = _MemoryStore()
    store.fail_on_save = True
    ownership = _make_ownership(store)

    with pytest.raises(RuntimeError):
        await ownership.mark("s-1", source="session.prompt")

    assert ownership.is_initiated("s-1") is False


@pytest.mark.asyncio
async def test_mark_rejects_empty_arguments() -> None:
    """空 session_id 或空 source 必须明确失败。"""

    ownership = _make_ownership(_MemoryStore())

    with pytest.raises(ValueError):
        await ownership.mark("  ", source="session.prompt")
    with pytest.raises(ValueError):
        await ownership.mark("s-1", source=" ")


@pytest.mark.asyncio
async def test_load_rejects_corrupted_payload() -> None:
    """损坏的持久化数据必须抛 ValueError，且不影响已有内存状态。"""

    store = _MemoryStore()
    store.data[("dsh_adapter", "session_ownership")] = {"version": 99, "items": {}}
    ownership = _make_ownership(store)

    with pytest.raises(ValueError):
        await ownership.load()

    store.data[("dsh_adapter", "session_ownership")] = {
        "version": 1,
        "items": {"s-1": {"session_id": "s-2", "source": "x"}},
    }
    with pytest.raises(ValueError):
        await ownership.load()
