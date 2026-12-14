"""DSH 会话摘要与消息流销毁测试（全部使用注入 double）。"""

from __future__ import annotations

from typing import Any

import pytest

from plugins.dsh_adapter.stream_disposal import (
    DshSessionSummarizer,
    DshStreamDisposer,
)


class _MemoryStore:
    """提供可断言的内存 JSON 持久化 double。"""

    def __init__(self) -> None:
        self.data: dict[tuple[str, str], dict[str, Any]] = {}
        self.fail_save = False

    async def load(self, store: str, name: str) -> dict[str, Any] | None:
        """返回已保存的数据；未保存时返回 None。"""

        return self.data.get((store, name))

    async def save(self, store: str, name: str, data: dict[str, Any]) -> None:
        """保存数据；``fail_save`` 时模拟存储失败。"""

        if self.fail_save:
            raise RuntimeError("disk full")
        self.data[(store, name)] = data


class _FakeContext:
    """模拟 ``StreamContext`` 的处理中与未读状态。"""

    def __init__(
        self,
        *,
        is_chatter_processing: bool = False,
        unread_messages: list[Any] | None = None,
    ) -> None:
        self.is_chatter_processing = is_chatter_processing
        self.unread_messages = unread_messages or []


class _FakeStream:
    """模拟 ``ChatStream`` 的内存对象。"""

    def __init__(self, context: _FakeContext | None = None) -> None:
        self.context = context or _FakeContext()


class _FakeStreamApi:
    """记录销毁与内存流状态查询调用的 stream_api double。"""

    def __init__(
        self,
        *,
        delete_result: bool = True,
        memory_streams: dict[str, _FakeStream] | None = None,
    ) -> None:
        self.deleted: list[tuple[str, bool]] = []
        self._delete_result = delete_result
        self.memory_streams = dict(memory_streams or {})

    async def get_stream(self, stream_id: str) -> _FakeStream | None:
        """返回内存流对象。"""

        return self.memory_streams.get(stream_id)

    async def delete_stream(self, stream_id: str, delete_messages: bool = True) -> bool:
        """记录删除调用。"""

        self.deleted.append((stream_id, delete_messages))
        return self._delete_result


class _FakeOwnership:
    """记录 forget 调用的归属表 double。"""

    def __init__(self) -> None:
        self.forgotten: list[str] = []

    async def forget(self, session_id: str) -> bool:
        """记录归属清理。"""

        self.forgotten.append(session_id)
        return True


def _factory(platform: str, user_id: str) -> str:
    """把 session ID 映射为可预测的 stream_id。"""

    return f"stream::{platform}::{user_id}"


def _make_summarizer(store: _MemoryStore, **kwargs: Any) -> DshSessionSummarizer:
    """构造使用内存持久化与固定时钟的摘要器。"""

    return DshSessionSummarizer(
        load_func=store.load,
        save_func=store.save,
        now_func=lambda: "2026-12-14T00:00:00+00:00",
        **kwargs,
    )


def test_summarizer_rejects_invalid_max_characters() -> None:
    """非法的摘要长度上限必须在构造期失败。"""

    with pytest.raises(ValueError):
        DshSessionSummarizer(max_characters=0)
    with pytest.raises(ValueError):
        DshSessionSummarizer(max_buffer_sessions=0)


@pytest.mark.asyncio
async def test_flush_generates_bounded_summary() -> None:
    """摘要要按顺序拼接并严格截断到上限（含省略号前缀）。"""

    store = _MemoryStore()
    summarizer = _make_summarizer(store, max_characters=20)
    summarizer.record("s1", "第一条事件")
    summarizer.record("s1", "B" * 40)

    record = await summarizer.flush("s1")

    assert record is not None
    assert record.session_id == "s1"
    assert record.event_count == 2
    assert len(record.summary) <= 20
    assert record.summary.startswith("…\n")
    assert summarizer.pending_sessions() == ()
    assert len(summarizer.summaries("s1")) == 1


@pytest.mark.asyncio
async def test_truncation_handles_tiny_limits() -> None:
    """上限 <= 省略号前缀长度时直接截取尾部，长度仍不超限。"""

    store = _MemoryStore()
    for limit in (1, 2):
        summarizer = _make_summarizer(store, max_characters=limit)
        summarizer.record("s1", "ABCDEFG")

        record = await summarizer.flush("s1")

        assert record is not None
        assert len(record.summary) == limit
        assert record.summary == "ABCDEFG"[-limit:]


@pytest.mark.asyncio
async def test_flush_without_buffer_returns_none() -> None:
    """无缓冲时 flush 返回 None，不写持久化。"""

    store = _MemoryStore()
    summarizer = _make_summarizer(store)

    assert await summarizer.flush("s1") is None
    assert store.data == {}


@pytest.mark.asyncio
async def test_summary_keeps_tail_when_truncating() -> None:
    """截断时保留尾部：会话结论通常在最后几条事件里。"""

    store = _MemoryStore()
    summarizer = _make_summarizer(store, max_characters=10)
    summarizer.record("s1", "A" * 50)
    summarizer.record("s1", "TAIL")

    record = await summarizer.flush("s1")

    assert record is not None
    assert record.summary.endswith("TAIL")


@pytest.mark.asyncio
async def test_flush_rolls_back_on_save_failure() -> None:
    """落盘失败时缓冲与已落盘列表都必须回滚，不能静默丢摘要。"""

    store = _MemoryStore()
    summarizer = _make_summarizer(store, max_characters=100)
    summarizer.record("s1", "会话内容")
    store.fail_save = True

    with pytest.raises(RuntimeError):
        await summarizer.flush("s1")

    assert summarizer.pending_sessions() == ("s1",)
    assert summarizer.summaries("s1") == ()
    # 恢复后可以重试成功。
    store.fail_save = False
    record = await summarizer.flush("s1")
    assert record is not None
    assert len(summarizer.summaries("s1")) == 1


@pytest.mark.asyncio
async def test_block_persistence_refuses_to_overwrite_corrupted_file() -> None:
    """加载失败后必须拒绝写回，保留缓冲与损坏现场。"""

    store = _MemoryStore()
    summarizer = _make_summarizer(store)
    summarizer.record("s1", "内容")
    summarizer.block_persistence()

    assert summarizer.persistence_blocked is True
    with pytest.raises(RuntimeError):
        await summarizer.flush("s1")
    assert summarizer.pending_sessions() == ("s1",)
    assert store.data == {}


def test_record_bounds_single_session_buffer() -> None:
    """单 session 缓冲只保留覆盖上限的尾部，不会无界增长。"""

    summarizer = _make_summarizer(_MemoryStore(), max_characters=10)
    for index in range(100):
        summarizer.record("s1", f"event-{index:03d}")
    summarizer.record("s1", "TAIL")

    chunks = summarizer._buffers["s1"]  # noqa: SLF001
    assert len(chunks) <= 4
    assert chunks[-1] == "TAIL"


def test_record_bounds_active_buffer_sessions() -> None:
    """活跃缓冲 session 数达到上限后淘汰最久未更新的 session。"""

    summarizer = _make_summarizer(_MemoryStore(), max_buffer_sessions=2)
    summarizer.record("s1", "a")
    summarizer.record("s2", "b")
    # 更新 s1 后它成为最近更新，再新增 s3 应淘汰 s2。
    summarizer.record("s1", "c")
    summarizer.record("s3", "d")

    assert set(summarizer.pending_sessions()) == {"s1", "s3"}


@pytest.mark.asyncio
async def test_summaries_survive_reload() -> None:
    """摘要可跨重启恢复。"""

    store = _MemoryStore()
    first = _make_summarizer(store)
    first.record("s1", "内容")
    await first.flush("s1")

    second = _make_summarizer(store)
    await second.load()

    assert len(second.summaries("s1")) == 1


@pytest.mark.asyncio
async def test_load_rejects_corrupted_payload() -> None:
    """损坏的持久化数据必须明确抛错，不静默吞掉。"""

    store = _MemoryStore()
    store.data[("dsh_adapter", "session_summaries")] = {"version": 999, "items": {}}
    summarizer = _make_summarizer(store)

    with pytest.raises(ValueError):
        await summarizer.load()


def test_discard_drops_pending_buffer() -> None:
    """discard 应丢弃未落盘缓冲。"""

    summarizer = _make_summarizer(_MemoryStore())
    summarizer.record("s1", "内容")
    summarizer.discard("s1")

    assert summarizer.pending_sessions() == ()


@pytest.mark.asyncio
async def test_dispose_summarizes_then_deletes() -> None:
    """销毁顺序固定：先摘要落盘，再删流。"""

    store = _MemoryStore()
    summarizer = _make_summarizer(store)
    api = _FakeStreamApi()
    ownership = _FakeOwnership()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarizer=summarizer,
        ownership=ownership,
    )
    disposer.record_event("s1", "会话内容")

    assert await disposer.dispose("s1") is True
    assert api.deleted == [(_factory("dsh", "s1"), True)]
    assert len(summarizer.summaries("s1")) == 1
    assert ownership.forgotten == ["s1"]


@pytest.mark.asyncio
async def test_dispose_continues_when_summary_fails() -> None:
    """摘要失败不得阻塞销毁，否则流永远删不掉。"""

    class _FailingSummarizer(DshSessionSummarizer):
        async def flush(self, session_id: str) -> Any:
            raise RuntimeError("disk full")

    api = _FakeStreamApi()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarizer=_FailingSummarizer(max_characters=100),
    )

    assert await disposer.dispose("s1") is True
    assert api.deleted == [(_factory("dsh", "s1"), True)]


@pytest.mark.asyncio
async def test_dispose_skips_session_with_pending_interaction() -> None:
    """有 pending 交互的 session 不得抢删。"""

    async def _protected(session_id: str) -> bool:
        return session_id == "s1"

    store = _MemoryStore()
    summarizer = _make_summarizer(store)
    api = _FakeStreamApi()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarizer=summarizer,
        is_session_protected=_protected,
    )
    disposer.record_event("s1", "还未回答的问题")

    assert await disposer.dispose("s1") is False
    assert api.deleted == []
    # 缓冲必须保留，等后续真正销毁时再落盘。
    assert summarizer.pending_sessions() == ("s1",)


@pytest.mark.asyncio
async def test_dispose_skips_busy_or_unread_stream() -> None:
    """流正在处理或存在未读消息时放弃销毁。"""

    stream_id = _factory("dsh", "s1")
    for stream in (
        _FakeStream(_FakeContext(is_chatter_processing=True)),
        _FakeStream(_FakeContext(unread_messages=["msg"])),
    ):
        api = _FakeStreamApi(memory_streams={stream_id: stream})
        disposer = DshStreamDisposer(
            stream_api=api,
            stream_id_factory=_factory,
            summarize=False,
        )

        assert await disposer.dispose("s1") is False
        assert api.deleted == []


@pytest.mark.asyncio
async def test_dispose_tolerates_protection_check_error() -> None:
    """保护检查异常时保守放弃销毁。"""

    async def _boom(session_id: str) -> bool:
        raise RuntimeError("registry down")

    api = _FakeStreamApi()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarize=False,
        is_session_protected=_boom,
    )

    assert await disposer.dispose("s1") is False
    assert api.deleted == []


@pytest.mark.asyncio
async def test_dispose_honours_delete_messages_flag() -> None:
    """delete_messages=False 时只删流记录。"""

    api = _FakeStreamApi()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        delete_messages=False,
        summarize=False,
    )

    await disposer.dispose("s1")

    assert api.deleted == [(_factory("dsh", "s1"), False)]


@pytest.mark.asyncio
async def test_dispose_reports_delete_failure() -> None:
    """delete_stream 返回 False 时销毁失败。"""

    api = _FakeStreamApi(delete_result=False)
    ownership = _FakeOwnership()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarize=False,
        ownership=ownership,
    )

    assert await disposer.dispose("s1") is False
    assert ownership.forgotten == []


@pytest.mark.asyncio
async def test_dispose_rejects_empty_session_id() -> None:
    """空 session ID 直接返回 False，不触碰 stream_api。"""

    api = _FakeStreamApi()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarize=False,
    )

    assert await disposer.dispose("") is False
    assert api.deleted == []


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_delay", [float("nan"), float("inf"), -1.0])
async def test_dispose_rejects_invalid_delay(bad_delay: float) -> None:
    """销毁延迟必须是有限非负数。"""

    api = _FakeStreamApi()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarize=False,
    )

    with pytest.raises(ValueError):
        await disposer.dispose("s1", delay_seconds=bad_delay)
    assert api.deleted == []


@pytest.mark.asyncio
async def test_dispose_waits_before_deleting() -> None:
    """destroy_delay_seconds 生效：延迟后才删流。"""

    delays: list[float] = []

    async def _record_sleep(seconds: float) -> None:
        delays.append(seconds)

    api = _FakeStreamApi()
    disposer = DshStreamDisposer(
        stream_api=api,
        stream_id_factory=_factory,
        summarize=False,
        sleep_func=_record_sleep,
    )

    await disposer.dispose("s1", delay_seconds=2.5)

    assert delays == [2.5]
    assert api.deleted == [(_factory("dsh", "s1"), True)]


def test_disposer_rejects_empty_platform() -> None:
    """空平台必须在构造期失败。"""

    with pytest.raises(ValueError):
        DshStreamDisposer(platform="")
