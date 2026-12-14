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


def test_extract_dedupes_top_level_ids() -> None:
    """顶层可读位置的结果 ID 要去重，且不扫描列表与深层嵌套。"""

    value = {
        "sessionId": "a",
        "session_id": "a",
        "id": "b",
        "items": [{"sessionId": "in-list"}],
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


def test_extract_reads_top_level_id() -> None:
    """顶层 ``{"id": ...}`` 必须被提取（DSH create 结果的常见形状）。"""

    assert extract_initiated_session_ids(
        "session.create", {}, ok=True, value={"id": "s1"}
    ) == ("s1",)


def test_fork_result_does_not_pollute_parent_session() -> None:
    """session.fork 结果带父会话时只返回新子会话，不污染父会话。"""

    result = extract_initiated_session_ids(
        "session.fork",
        {"sessionId": "parent-web"},
        ok=True,
        value={
            "sessionId": "child-1",
            "source": {"sessionId": "parent-web"},
            "parent": {"sessionId": "parent-web"},
            "parentSession": "parent-web",
            "origin": {"sessionId": "parent-web"},
        },
    )

    assert result == ("child-1",)
    assert "parent-web" not in result


def test_extract_does_not_scan_deep_nesting_or_lists() -> None:
    """不做无差别深度递归：深层与列表里的 session ID 一律不提取。"""

    assert extract_initiated_session_ids(
        "session.create",
        {},
        ok=True,
        value={
            "a": {"b": {"c": {"sessionId": "deep"}}},
            "items": [{"sessionId": "in-list"}],
        },
    ) == ()


def test_extract_reads_nested_session_and_data_wrappers() -> None:
    """``{"session": {...}}`` 与 ``{"data": ...}`` 包装形状都要支持。"""

    assert extract_initiated_session_ids(
        "session.create", {}, ok=True, value={"session": {"id": "created"}}
    ) == ("created",)
    assert extract_initiated_session_ids(
        "session.create", {}, ok=True, value={"data": {"sessionId": "d1"}}
    ) == ("d1",)
    assert extract_initiated_session_ids(
        "session.create", {}, ok=True, value={"data": {"session": {"id": "d2"}}}
    ) == ("d2",)


def test_subagent_prompt_registers_child_session() -> None:
    """subagent.prompt 派生的子会话要登记，父会话不登记。"""

    result = extract_initiated_session_ids(
        "subagent.prompt",
        {"parentSessionId": "parent-1"},
        ok=True,
        value={"childSessionId": "child-1"},
    )

    assert result == ("child-1",)
    assert "parent-1" not in result


def test_inflight_registration_is_visible_to_is_initiated() -> None:
    """in-flight 预登记的 session 也要能被 is_initiated 放行。"""

    ownership = _make_ownership(_MemoryStore())

    assert ownership.is_initiated("s1") is False
    ownership.mark_inflight("s1")
    assert ownership.is_initiated("s1") is True
    ownership.discard_inflight("s1")
    assert ownership.is_initiated("s1") is False


def test_inflight_does_not_persist() -> None:
    """in-flight 预登记不落盘，避免把未确认的会话写进持久化文件。"""

    store = _MemoryStore()
    ownership = _make_ownership(store)
    ownership.mark_inflight("s1")

    assert store.data == {}
    assert ownership.session_ids() == ()


def test_concurrent_inflight_uses_reference_count() -> None:
    """同一 session 并发预登记时，单次释放不得清掉仍在进行的保护。"""

    ownership = _make_ownership(_MemoryStore())
    ownership.mark_inflight("s1")
    ownership.mark_inflight("s1")
    assert ownership.inflight_count("s1") == 2

    ownership.discard_inflight("s1")
    assert ownership.is_initiated("s1") is True
    assert ownership.inflight_count("s1") == 1

    ownership.discard_inflight("s1")
    assert ownership.is_initiated("s1") is False
    assert ownership.inflight_count("s1") == 0
    # 多余的释放不应变成负数。
    ownership.discard_inflight("s1")
    assert ownership.inflight_count("s1") == 0


@pytest.mark.asyncio
async def test_block_persistence_refuses_to_overwrite_corrupted_file() -> None:
    """加载失败后必须拒绝写回，保留损坏现场。"""

    store = _MemoryStore()
    ownership = _make_ownership(store)
    ownership.block_persistence()

    assert ownership.persistence_blocked is True
    with pytest.raises(RuntimeError):
        await ownership.mark("s1", source="session.create")
    # 内存状态必须回滚，且不得写坏原文件。
    assert ownership.session_ids() == ()
    assert store.data == {}
