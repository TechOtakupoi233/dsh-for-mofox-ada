"""DSH 消息流巡检清理测试（全部使用注入 double，不触碰真实数据库）。

``_FakeStreamApi`` 刻意模拟真实 ``StreamManager`` 的关键语义：

- ``get_stream_info`` 带**持久化缓存**（首次读后不再查 DB），且
  ``clear_stream_cache`` **不会**失效它——与框架源码一致；
- 内存 ``get_stream`` 与 DB ``build_stream_from_database`` 是两套独立数据源；
- ``clear_stream_cache`` 调用次数必须恒为 0：真实实现只 pop 内存实例与流级
  锁，不会失效 ``get_stream_info`` 的 ``alru_cache``，调它既读不到真实活跃
  时间，又会驱逐全平台私聊流的内存状态。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from plugins.dsh_adapter.stream_housekeeping import (
    DshProtectionError,
    DshStreamHousekeeper,
    parse_last_active_time,
)

NOW = 1_800_000_000.0
IDLE_SECONDS = 24 * 60 * 60.0
IDLE = NOW - IDLE_SECONDS - 10
FRESH = NOW - 60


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
    """模拟 ``ChatStream`` 对象。"""

    def __init__(
        self,
        last_active_time: Any,
        *,
        context: _FakeContext | None = None,
    ) -> None:
        self.last_active_time = last_active_time
        self.context = context


class _FakeStreamApi:
    """模拟真实 StreamManager 语义的 stream_api double。"""

    def __init__(
        self,
        infos: dict[str, dict[str, Any] | None],
        *,
        memory_streams: dict[str, _FakeStream] | None = None,
        db_streams: dict[str, _FakeStream] | None = None,
    ) -> None:
        self.infos = dict(infos)
        self.memory_streams = dict(memory_streams or {})
        self.db_streams = dict(db_streams or {})
        self.deleted: list[tuple[str, bool]] = []
        self.cleared: list[str | None] = []
        self.chat_types: list[str] = []
        self.build_from_db_calls: list[str] = []
        self.get_stream_calls: list[str] = []
        self._info_cache: dict[str, dict[str, Any] | None] = {}

    async def get_stream_ids_from_db(self, chat_type: str = "") -> list[str]:
        """返回全部预设流 ID，并记录请求的 chat_type。"""

        self.chat_types.append(chat_type)
        return list(self.infos)

    def clear_stream_cache(self, stream_id: str | None = None) -> None:
        """记录缓存失效调用（真实实现不会失效 get_stream_info 缓存）。"""

        self.cleared.append(stream_id)

    async def get_stream_info(self, stream_id: str) -> dict[str, Any] | None:
        """返回流信息；带持久化缓存，第二次起不再查 DB。"""

        if stream_id in self._info_cache:
            return self._info_cache[stream_id]
        value = self.infos.get(stream_id)
        self._info_cache[stream_id] = value
        return value

    async def get_stream(self, stream_id: str) -> _FakeStream | None:
        """纯内存查表，不查 DB、不驱逐缓存。"""

        self.get_stream_calls.append(stream_id)
        return self.memory_streams.get(stream_id)

    async def build_stream_from_database(self, stream_id: str) -> _FakeStream | None:
        """直查 DB，不经过 get_stream_info 的缓存，也不写入内存单例。"""

        self.build_from_db_calls.append(stream_id)
        return self.db_streams.get(stream_id)

    async def delete_stream(self, stream_id: str, delete_messages: bool = True) -> bool:
        """记录删除调用并从全部数据源移除该流。"""

        self.deleted.append((stream_id, delete_messages))
        self.infos.pop(stream_id, None)
        self.memory_streams.pop(stream_id, None)
        self.db_streams.pop(stream_id, None)
        return True


class _FakeOwnership:
    """记录 forget 调用的归属表 double。"""

    def __init__(self, session_ids: tuple[str, ...] = ()) -> None:
        self._session_ids = session_ids
        self.forgotten: list[str] = []

    def session_ids(self) -> tuple[str, ...]:
        """返回已登记的 session ID。"""

        return self._session_ids

    async def forget(self, session_id: str) -> bool:
        """记录归属移除。"""

        self.forgotten.append(session_id)
        return True


def _factory(platform: str, user_id: str) -> str:
    """把 session ID 映射为可预测的 stream_id。"""

    return f"stream::{platform}::{user_id}"


def _make_housekeeper(
    api: _FakeStreamApi,
    *,
    ownership: _FakeOwnership | None = None,
    protected: list[str] | None = None,
    delete_messages: bool = True,
    summarizer: Any | None = None,
    summarize_before_destroy: bool = True,
) -> DshStreamHousekeeper:
    """构造注入全部依赖的巡检器。"""

    async def protected_provider() -> list[str]:
        return protected or []

    return DshStreamHousekeeper(
        idle_seconds=IDLE_SECONDS,
        delete_messages=delete_messages,
        stream_api=api,
        stream_id_factory=_factory,
        ownership=ownership,
        protected_session_ids=protected_provider if protected is not None else None,
        summarizer=summarizer,
        summarize_before_destroy=summarize_before_destroy,
        clock=lambda: NOW,
    )


def test_parse_last_active_time_accepts_common_shapes() -> None:
    """epoch 秒、epoch 毫秒与 ISO 字符串都必须可解析。"""

    assert parse_last_active_time(NOW) == NOW
    assert parse_last_active_time(NOW * 1000) == NOW
    assert parse_last_active_time("2026-01-01T00:00:00Z") is not None
    assert parse_last_active_time("2026-01-01T00:00:00") is not None
    assert parse_last_active_time(str(NOW)) == NOW


def test_parse_last_active_time_rejects_unusable_values() -> None:
    """无法判定活跃时间时必须返回 None，由调用方保守跳过。"""

    assert parse_last_active_time(None) is None
    assert parse_last_active_time(True) is None
    assert parse_last_active_time(0) is None
    assert parse_last_active_time(-1) is None
    assert parse_last_active_time("") is None
    assert parse_last_active_time("not-a-time") is None


def test_parse_last_active_time_rejects_non_finite_values() -> None:
    """NaN / inf 必须被拒绝：now - nan < idle 求值为 False，会绕过阈值误删。"""

    assert parse_last_active_time(float("nan")) is None
    assert parse_last_active_time(float("inf")) is None
    assert parse_last_active_time(float("-inf")) is None
    assert parse_last_active_time("nan") is None
    assert parse_last_active_time("inf") is None
    assert parse_last_active_time("-inf") is None
    assert parse_last_active_time("NaN") is None


def test_constructor_rejects_invalid_idle_seconds() -> None:
    """非法的空闲阈值必须在构造期失败（含非有限值）。"""

    with pytest.raises(ValueError):
        DshStreamHousekeeper(idle_seconds=0)
    with pytest.raises(ValueError):
        DshStreamHousekeeper(idle_seconds=True)
    with pytest.raises(ValueError):
        DshStreamHousekeeper(platform="")
    with pytest.raises(ValueError):
        DshStreamHousekeeper(idle_seconds=float("nan"))
    with pytest.raises(ValueError):
        DshStreamHousekeeper(idle_seconds=float("inf"))
    with pytest.raises(ValueError):
        DshStreamHousekeeper(idle_seconds=float("-inf"))


@pytest.mark.asyncio
async def test_run_rejects_non_finite_interval() -> None:
    """run() 的间隔必须同样是有限正数。"""

    housekeeper = _make_housekeeper(_FakeStreamApi({}))
    with pytest.raises(ValueError):
        await housekeeper.run(float("nan"))
    with pytest.raises(ValueError):
        await housekeeper.run(float("inf"))
    with pytest.raises(ValueError):
        await housekeeper.run(0)


@pytest.mark.asyncio
async def test_sweep_deletes_only_idle_dsh_streams() -> None:
    """只删除 platform=dsh 且 DB 真实活跃时间超过阈值的流。"""

    api = _FakeStreamApi(
        {
            "idle-dsh": {"platform": "dsh", "last_active_time": IDLE},
            "fresh-dsh": {"platform": "dsh", "last_active_time": FRESH},
            "idle-qq": {"platform": "qq", "last_active_time": IDLE},
            "broken-dsh": {"platform": "dsh", "last_active_time": "nope"},
            "gone": None,
        },
        db_streams={"idle-dsh": _FakeStream(IDLE)},
    )

    report = await _make_housekeeper(api).sweep()

    assert api.chat_types == ["private"]
    assert report.scanned == 5
    assert report.candidates == 3
    assert report.deleted == ("idle-dsh",)
    assert api.deleted == [("idle-dsh", True)]
    assert any("broken-dsh" in err for err in report.errors)
    # 关键回归：全程不得调用 clear_stream_cache。
    assert api.cleared == []


@pytest.mark.asyncio
async def test_non_dsh_streams_are_never_touched() -> None:
    """非 DSH 私聊流必须零 clear_stream_cache、零 DB 核验、零删除。"""

    api = _FakeStreamApi(
        {
            "idle-qq": {"platform": "qq", "last_active_time": IDLE},
            "idle-tg": {"platform": "telegram", "last_active_time": IDLE},
        },
        memory_streams={"idle-qq": _FakeStream(IDLE)},
        db_streams={"idle-qq": _FakeStream(IDLE)},
    )

    report = await _make_housekeeper(api).sweep()

    assert report.scanned == 2
    assert report.candidates == 0
    assert report.deleted == ()
    assert api.cleared == []
    assert api.get_stream_calls == []
    assert api.build_from_db_calls == []
    assert api.deleted == []


@pytest.mark.asyncio
async def test_stale_cache_but_live_memory_stream_is_not_deleted() -> None:
    """缓存 get_stream_info 过期、但内存流活跃时间已更新时绝不误删。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        memory_streams={"dsh-1": _FakeStream(FRESH)},
        db_streams={"dsh-1": _FakeStream(IDLE)},
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ()
    assert api.deleted == []
    assert api.get_stream_calls == ["dsh-1"]
    # 内存已确认活跃，无需再查 DB。
    assert api.build_from_db_calls == []


@pytest.mark.asyncio
async def test_stale_cache_but_fresh_db_stream_is_not_deleted() -> None:
    """缓存过期、内存无此流、但 DB 真实活跃时间未超时时不删。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        memory_streams={},
        db_streams={"dsh-1": _FakeStream(FRESH)},
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ()
    assert api.deleted == []
    assert api.build_from_db_calls == ["dsh-1"]


@pytest.mark.asyncio
async def test_processing_stream_is_protected() -> None:
    """正在处理中的 DSH 流必须跳过。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        memory_streams={
            "dsh-1": _FakeStream(
                IDLE, context=_FakeContext(is_chatter_processing=True)
            )
        },
        db_streams={"dsh-1": _FakeStream(IDLE)},
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ()
    assert report.protected == ("dsh-1",)
    assert api.deleted == []


@pytest.mark.asyncio
async def test_stream_with_unread_messages_is_protected() -> None:
    """有未读消息的 DSH 流必须跳过。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        memory_streams={
            "dsh-1": _FakeStream(
                IDLE, context=_FakeContext(unread_messages=[{"text": "hi"}])
            )
        },
        db_streams={"dsh-1": _FakeStream(IDLE)},
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ()
    assert report.protected == ("dsh-1",)


@pytest.mark.asyncio
async def test_stream_missing_in_db_is_skipped() -> None:
    """DB 核验发现流已不存在时跳过，不调用 delete_stream。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        memory_streams={},
        db_streams={},
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ()
    assert api.deleted == []


@pytest.mark.asyncio
async def test_unparsable_db_time_is_skipped() -> None:
    """DB 真实活跃时间无法解析时保守跳过。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        memory_streams={},
        db_streams={"dsh-1": _FakeStream("garbage")},
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ()
    assert api.deleted == []
    assert any("DB 流 last_active_time" in err for err in report.errors)


@pytest.mark.asyncio
async def test_sweep_keeps_streams_with_pending_interactions() -> None:
    """存在 pending 交互的 session 对应流必须受保护。"""

    api = _FakeStreamApi(
        {
            "idle-dsh": {"platform": "dsh", "last_active_time": IDLE},
            _factory("dsh", "session-1"): {
                "platform": "dsh",
                "last_active_time": IDLE,
            },
        },
        db_streams={
            "idle-dsh": _FakeStream(IDLE),
            _factory("dsh", "session-1"): _FakeStream(IDLE),
        },
    )

    report = await _make_housekeeper(api, protected=["session-1"]).sweep()

    assert report.deleted == ("idle-dsh",)
    assert report.protected == (_factory("dsh", "session-1"),)


@pytest.mark.asyncio
async def test_sweep_aborts_when_stream_id_factory_fails() -> None:
    """stream_id 工厂异常时必须中止巡检且零删除（保护机制不能静默失效）。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        db_streams={"dsh-1": _FakeStream(IDLE)},
    )

    def _broken_factory(platform: str, user_id: str) -> str:
        raise ImportError("ChatStream 路径已变更")

    async def protected_provider() -> list[str]:
        return ["session-1"]

    housekeeper = DshStreamHousekeeper(
        idle_seconds=IDLE_SECONDS,
        stream_api=api,
        stream_id_factory=_broken_factory,
        protected_session_ids=protected_provider,
        clock=lambda: NOW,
    )

    with pytest.raises(DshProtectionError):
        await housekeeper.sweep()

    assert api.deleted == []
    assert api.cleared == []


@pytest.mark.asyncio
async def test_sweep_aborts_on_invalid_protected_session_id() -> None:
    """受保护 session ID 非法时中止巡检，不做删除。"""

    api = _FakeStreamApi(
        {"dsh-1": {"platform": "dsh", "last_active_time": IDLE}},
        db_streams={"dsh-1": _FakeStream(IDLE)},
    )

    async def protected_provider() -> list[Any]:
        return [""]

    housekeeper = DshStreamHousekeeper(
        idle_seconds=IDLE_SECONDS,
        stream_api=api,
        stream_id_factory=_factory,
        protected_session_ids=protected_provider,
        clock=lambda: NOW,
    )

    with pytest.raises(DshProtectionError):
        await housekeeper.sweep()

    assert api.deleted == []


@pytest.mark.asyncio
async def test_sweep_forgets_ownership_after_delete() -> None:
    """流删除后同步移除对应 session 的归属记录。"""

    api = _FakeStreamApi(
        {_factory("dsh", "session-1"): {"platform": "dsh", "last_active_time": IDLE}},
        db_streams={_factory("dsh", "session-1"): _FakeStream(IDLE)},
    )
    ownership = _FakeOwnership(session_ids=("session-1",))

    report = await _make_housekeeper(api, ownership=ownership).sweep()

    assert report.deleted == (_factory("dsh", "session-1"),)
    assert ownership.forgotten == ["session-1"]


@pytest.mark.asyncio
async def test_sweep_honours_delete_messages_flag() -> None:
    """delete_messages=False 时只删流记录、保留消息。"""

    api = _FakeStreamApi(
        {"idle-dsh": {"platform": "dsh", "last_active_time": IDLE}},
        db_streams={"idle-dsh": _FakeStream(IDLE)},
    )

    await _make_housekeeper(api, delete_messages=False).sweep()

    assert api.deleted == [("idle-dsh", False)]


@pytest.mark.asyncio
async def test_sweep_reports_delete_failures() -> None:
    """delete_stream 抛异常或返回 False 时只记录错误，不影响其他流。"""

    class _FailingApi(_FakeStreamApi):
        async def delete_stream(self, stream_id: str, delete_messages: bool = True) -> bool:
            if stream_id == "boom":
                raise RuntimeError("db locked")
            if stream_id == "refused":
                return False
            return await super().delete_stream(stream_id, delete_messages)

    api = _FailingApi(
        {
            "boom": {"platform": "dsh", "last_active_time": IDLE},
            "refused": {"platform": "dsh", "last_active_time": IDLE},
            "ok": {"platform": "dsh", "last_active_time": IDLE},
        },
        db_streams={
            "boom": _FakeStream(IDLE),
            "refused": _FakeStream(IDLE),
            "ok": _FakeStream(IDLE),
        },
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ("ok",)
    assert len(report.errors) == 2


@pytest.mark.asyncio
async def test_run_survives_single_sweep_failure() -> None:
    """单次巡检异常只记录日志，循环必须继续。"""

    calls = {"count": 0}

    class _FlakyApi(_FakeStreamApi):
        async def get_stream_ids_from_db(self, chat_type: str = "") -> list[str]:
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("db down")
            return []

    housekeeper = _make_housekeeper(_FlakyApi({}))
    task = asyncio.ensure_future(housekeeper.run(0.01))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert calls["count"] >= 2


@pytest.mark.asyncio
async def test_run_first_sweep_uses_short_delay() -> None:
    """首轮巡检用短延迟，不让闲置流多等一个完整间隔。"""

    calls = {"count": 0}

    class _CountingApi(_FakeStreamApi):
        async def get_stream_ids_from_db(self, chat_type: str = "") -> list[str]:
            calls["count"] += 1
            return []

    housekeeper = _make_housekeeper(_CountingApi({}))
    task = asyncio.ensure_future(
        housekeeper.run(3600.0, first_delay_seconds=0.01)
    )
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert calls["count"] >= 1


class _RecordingSummarizer:
    """记录 flush / discard 调用的摘要器 double。"""

    def __init__(self, *, fail: bool = False) -> None:
        self.flushed: list[str] = []
        self.discarded: list[str] = []
        self._fail = fail

    async def flush(self, session_id: str) -> None:
        """记录摘要落盘；``fail`` 时抛异常。"""

        if self._fail:
            raise RuntimeError("disk full")
        self.flushed.append(session_id)

    def discard(self, session_id: str) -> None:
        """记录缓冲丢弃。"""

        self.discarded.append(session_id)


@pytest.mark.asyncio
async def test_sweep_flushes_summary_before_deleting_idle_stream() -> None:
    """删除闲置流前应把未落盘摘要 flush 落盘。"""

    ownership = _FakeOwnership(("s1",))
    summarizer = _RecordingSummarizer()
    api = _FakeStreamApi(
        {"idle-dsh": {"platform": "dsh", "last_active_time": IDLE}},
        db_streams={"idle-dsh": _FakeStream(IDLE)},
    )
    # idle-dsh 必须对应 s1 才能反查到 session。
    housekeeper = _make_housekeeper(
        api,
        ownership=ownership,
        summarizer=summarizer,
    )
    housekeeper._stream_id_factory = lambda platform, user_id: "idle-dsh"  # noqa: SLF001

    report = await housekeeper.sweep()

    assert report.deleted == ("idle-dsh",)
    assert summarizer.flushed == ["s1"]
    assert summarizer.discarded == []


@pytest.mark.asyncio
async def test_sweep_discards_buffer_when_summarize_disabled() -> None:
    """关闭 summarize_before_destroy 时删除前丢弃缓冲，避免泄漏。"""

    ownership = _FakeOwnership(("s1",))
    summarizer = _RecordingSummarizer()
    api = _FakeStreamApi(
        {"idle-dsh": {"platform": "dsh", "last_active_time": IDLE}},
        db_streams={"idle-dsh": _FakeStream(IDLE)},
    )
    housekeeper = _make_housekeeper(
        api,
        ownership=ownership,
        summarizer=summarizer,
        summarize_before_destroy=False,
    )
    housekeeper._stream_id_factory = lambda platform, user_id: "idle-dsh"  # noqa: SLF001

    await housekeeper.sweep()

    assert summarizer.flushed == []
    assert summarizer.discarded == ["s1"]


@pytest.mark.asyncio
async def test_sweep_summary_failure_does_not_block_delete() -> None:
    """摘要落盘失败只记日志，不得阻止闲置流删除。"""

    ownership = _FakeOwnership(("s1",))
    summarizer = _RecordingSummarizer(fail=True)
    api = _FakeStreamApi(
        {"idle-dsh": {"platform": "dsh", "last_active_time": IDLE}},
        db_streams={"idle-dsh": _FakeStream(IDLE)},
    )
    housekeeper = _make_housekeeper(
        api,
        ownership=ownership,
        summarizer=summarizer,
    )
    housekeeper._stream_id_factory = lambda platform, user_id: "idle-dsh"  # noqa: SLF001

    report = await housekeeper.sweep()

    assert report.deleted == ("idle-dsh",)
    assert api.deleted == [("idle-dsh", True)]
