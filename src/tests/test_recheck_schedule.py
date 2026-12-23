"""Recheck scheduling: a recheck that has fired must not block the next."""
from __future__ import annotations

import asyncio

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.test_asset_cm import (  # noqa: F401  (fixture is autouse)
    StubCtx, _now_ns, _silver_event_dict, am, install_registry_and_publisher,
)
from events import asset_cm
from events.asset_cm import observe, recheck_compliance

KEY = "dis:1:1:4773"
W_NS = asset_cm.STALENESS_WINDOW_S * 1_000_000_000


def _rechecks(ctx):
    return [s for s in ctx.scheduled if s["handler"] == "recheck_compliance"]


def _fire_last(ctx):
    """Advance the clock to the newest scheduled recheck and run it."""
    ctx._now_ns += int(_rechecks(ctx)[-1]["send_delay_s"] * 1_000_000_000)
    asyncio.run(recheck_compliance(ctx, {}))


def test_observe_after_fired_recheck_schedules_again():
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_rechecks(ctx)) == 1
    _fire_last(ctx)
    before = len(_rechecks(ctx))
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_rechecks(ctx)) == before + 1


def test_silent_asset_goes_stale_through_rechecks():
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    due: list[int] = []  # absolute fire times of sends not yet fired
    seen = 0

    def collect():
        nonlocal seen
        for send in _rechecks(ctx)[seen:]:
            due.append(ctx._now_ns + int(send["send_delay_s"] * 1_000_000_000))
        seen = len(_rechecks(ctx))

    asyncio.run(observe(ctx, _silver_event_dict()))
    collect()
    ctx._now_ns += W_NS // 2
    asyncio.run(observe(ctx, _silver_event_dict()))
    collect()
    # Fire each scheduled recheck once, at its own time; each may schedule more.
    for _ in range(4):
        if not due:
            break
        ctx._now_ns = due.pop(0)
        asyncio.run(recheck_compliance(ctx, {}))
        collect()
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_STALE


def test_pending_mod_due_after_first_recheck_gets_recheck():
    # Real baseline's safety mod is due 2025-12-31; start the day before.
    start = _now_ns("2025-12-30T12:00:00Z")
    due_ns = _now_ns("2025-12-31T00:00:00Z")
    ctx = StubCtx(key=KEY, now_ns=start)
    asyncio.run(observe(ctx, _silver_event_dict()))
    _fire_last(ctx)  # staleness recheck fires first
    last = _rechecks(ctx)[-1]
    assert len(_rechecks(ctx)) >= 2
    fires_at = ctx._now_ns + int(last["send_delay_s"] * 1_000_000_000)
    assert fires_at >= due_ns - 1_000_000_000


def test_two_observes_before_recheck_schedule_one():
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_rechecks(ctx)) == 1


def test_recheck_without_record_returns_and_schedules_nothing():
    ctx = StubCtx(key="dis:9:9:9", now_ns=_now_ns())
    ctx.set(asset_cm._KEY_NEXT_RECHECK, 1)
    asyncio.run(recheck_compliance(ctx, {}))
    assert ctx.scheduled == []
    assert asset_cm._KEY_NEXT_RECHECK not in ctx._state


def test_a_stored_time_in_the_past_left_by_the_old_code_does_not_block():
    # The code before the fix never cleared the key when a recheck fired, so
    # an asset can hold a stored next-recheck time that has already passed.
    # Its next observe must schedule a recheck: a stored time at or before
    # now counts as no recheck pending.
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx.scheduled.clear()
    ctx._now_ns += W_NS + 60 * 1_000_000_000
    ctx.set(asset_cm._KEY_NEXT_RECHECK, ctx._now_ns - 1_000_000_000)
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_rechecks(ctx)) == 1
    assert ctx._state[asset_cm._KEY_NEXT_RECHECK] > ctx._now_ns
