"""DSH 消息流巡检清理测试（全部使用注入 double，不触碰真实数据库）。"""

from __future__ import annotations

from typing import Any

import pytest

from plugins.dsh_adapter.stream_housekeeping import (
    DshStreamHousekeeper,
    parse_last_active_time,
)

NOW = 1_800_000_000.0
IDLE_SECONDS = 24 * 60 * 60.0


class _FakeStreamApi:
    """记录调用并返回预设流信息的 stream_api double。"""

    def __init__(self, infos: dict[str, dict[str, Any] | None]) -> None:
        self.infos = dict(infos)
        self.deleted: list[tuple[str, bool]] = []
        self.cleared: list[str | None] = []
        self.chat_types: list[str] = []

    async def get_stream_ids_from_db(self, chat_type: str = "") -> list[str]:
        """返回全部预设流 ID，并记录请求的 chat_type。"""

        self.chat_types.append(chat_type)
        return list(self.infos)

    def clear_stream_cache(self, stream_id: str | None = None) -> None:
        """记录缓存失效调用。"""

        self.cleared.append(stream_id)

    async def get_stream_info(self, stream_id: str) -> dict[str, Any] | None:
        """返回预设流信息；流已被删除时返回 None。"""

        return self.infos.get(stream_id)

    async def delete_stream(self, stream_id: str, delete_messages: bool = True) -> bool:
        """记录删除调用并从预设中移除该流。"""

        self.deleted.append((stream_id, delete_messages))
        self.infos.pop(stream_id, None)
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


def test_constructor_rejects_invalid_idle_seconds() -> None:
    """非法的空闲阈值必须在构造期失败。"""

    with pytest.raises(ValueError):
        DshStreamHousekeeper(idle_seconds=0)
    with pytest.raises(ValueError):
        DshStreamHousekeeper(idle_seconds=True)
    with pytest.raises(ValueError):
        DshStreamHousekeeper(platform="")


@pytest.mark.asyncio
async def test_sweep_deletes_only_idle_dsh_streams() -> None:
    """只删除 platform=dsh 且超过阈值的流，并先让 get_stream_info 缓存失效。"""

    api = _FakeStreamApi(
        {
            "idle-dsh": {"platform": "dsh", "last_active_time": NOW - IDLE_SECONDS - 10},
            "fresh-dsh": {"platform": "dsh", "last_active_time": NOW - 60},
            "idle-qq": {"platform": "qq", "last_active_time": NOW - IDLE_SECONDS - 10},
            "broken-dsh": {"platform": "dsh", "last_active_time": "nope"},
            "gone": None,
        }
    )

    report = await _make_housekeeper(api).sweep()

    assert api.chat_types == ["private"]
    assert report.scanned == 5
    assert report.candidates == 3
    assert report.deleted == ("idle-dsh",)
    assert api.deleted == [("idle-dsh", True)]
    assert "broken-dsh" in report.errors[0]
    assert "idle-dsh" in api.cleared


@pytest.mark.asyncio
async def test_sweep_keeps_streams_with_pending_interactions() -> None:
    """存在 pending 交互的 session 对应流必须受保护。"""

    api = _FakeStreamApi(
        {
            "idle-dsh": {"platform": "dsh", "last_active_time": NOW - IDLE_SECONDS - 10},
            _factory("dsh", "session-1"): {
                "platform": "dsh",
                "last_active_time": NOW - IDLE_SECONDS - 10,
            },
        }
    )

    report = await _make_housekeeper(api, protected=["session-1"]).sweep()

    assert report.deleted == ("idle-dsh",)
    assert report.protected == (_factory("dsh", "session-1"),)


@pytest.mark.asyncio
async def test_sweep_forgets_ownership_after_delete() -> None:
    """流删除后同步移除对应 session 的归属记录。"""

    api = _FakeStreamApi(
        {
            _factory("dsh", "session-1"): {
                "platform": "dsh",
                "last_active_time": NOW - IDLE_SECONDS - 10,
            }
        }
    )
    ownership = _FakeOwnership(session_ids=("session-1",))

    report = await _make_housekeeper(api, ownership=ownership).sweep()

    assert report.deleted == (_factory("dsh", "session-1"),)
    assert ownership.forgotten == ["session-1"]


@pytest.mark.asyncio
async def test_sweep_honours_delete_messages_flag() -> None:
    """delete_messages=False 时只删流记录、保留消息。"""

    api = _FakeStreamApi(
        {"idle-dsh": {"platform": "dsh", "last_active_time": NOW - IDLE_SECONDS - 10}}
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
            "boom": {"platform": "dsh", "last_active_time": NOW - IDLE_SECONDS - 10},
            "refused": {"platform": "dsh", "last_active_time": NOW - IDLE_SECONDS - 10},
            "ok": {"platform": "dsh", "last_active_time": NOW - IDLE_SECONDS - 10},
        }
    )

    report = await _make_housekeeper(api).sweep()

    assert report.deleted == ("ok",)
    assert len(report.errors) == 2


@pytest.mark.asyncio
async def test_run_survives_single_sweep_failure() -> None:
    """单次巡检异常只记录日志，循环必须继续。"""

    import asyncio

    calls = {"count": 0}

    class _FlakyApi(_FakeStreamApi):
        async def get_stream_ids_from_db(self, chat_type: str = "") -> list[str]:
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("db down")
            return []

    housekeeper = _make_housekeeper(_FlakyApi({}))
    task = asyncio.create_task(housekeeper.run(0.01))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert calls["count"] >= 2
