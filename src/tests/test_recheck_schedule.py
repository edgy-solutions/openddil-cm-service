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


def test_two_observes_inside_the_floor_window_send_one_recheck(monkeypatch):
    # The target falls inside the delay floor, so the recheck fires later
    # than the target. A second observe between the target and the fire
    # time must see the first recheck as pending and send no second one.
    monkeypatch.setattr(asset_cm, "STALENESS_WINDOW_S", 10)
    floor_s = asset_cm.RECHECK_MIN_DELAY_S
    assert floor_s > 15
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    start = ctx._now_ns
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_rechecks(ctx)) == 1
    assert ctx._state[asset_cm._KEY_NEXT_RECHECK] == start + floor_s * 1_000_000_000
    ctx._now_ns += 15 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_rechecks(ctx)) == 1


def test_a_replaced_recheck_schedules_nothing_and_keeps_the_stored_time():
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    (send,) = _rechecks(ctx)
    stored = ctx._state[asset_cm._KEY_NEXT_RECHECK]
    assert send["arg"] == {asset_cm._ARG_FIRE_NS: stored}
    # A recheck stored under another, earlier time fires while this one is
    # still pending: it has been replaced, so it starts no chain of its own.
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(recheck_compliance(ctx, {asset_cm._ARG_FIRE_NS: ctx._now_ns}))
    assert len(_rechecks(ctx)) == 1
    assert ctx._state[asset_cm._KEY_NEXT_RECHECK] == stored


def test_the_live_recheck_clears_and_schedules_its_successor():
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    (send,) = _rechecks(ctx)
    # It runs while the asset is still active, so a staleness check is
    # still ahead and the successor has a time to fire at.
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(recheck_compliance(ctx, send["arg"]))
    assert len(_rechecks(ctx)) == 2
    assert ctx._state[asset_cm._KEY_NEXT_RECHECK] > ctx._now_ns


def test_an_older_recheck_firing_late_with_the_stored_time_past_runs_as_live():
    # A recheck stored under another time fires after the stored time has
    # passed. Its fire time differs from the stored one, but the stored one is
    # no longer pending, so this recheck is the live one: it clears the stored
    # time and schedules the successor.
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    (send,) = _rechecks(ctx)
    stored = send["arg"][asset_cm._ARG_FIRE_NS]
    # A later observe moves the staleness check on, so the recheck that runs
    # below still has a successor to schedule.
    ctx._now_ns = stored - W_NS // 2
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_rechecks(ctx)) == 1  # the stored one is still pending
    # Ten seconds past the stored time.
    ctx._now_ns = stored + 10 * 1_000_000_000
    older = stored - 1_000_000_000
    asyncio.run(recheck_compliance(ctx, {asset_cm._ARG_FIRE_NS: older}))
    assert len(_rechecks(ctx)) == 2
    assert ctx._state[asset_cm._KEY_NEXT_RECHECK] > ctx._now_ns
    assert _rechecks(ctx)[-1]["arg"] == {
        asset_cm._ARG_FIRE_NS: ctx._state[asset_cm._KEY_NEXT_RECHECK]}


def test_an_earlier_schedule_replaces_a_pending_later_one_and_one_chain_goes_on(
        monkeypatch):
    # The first observe stores a recheck at the end of the staleness window.
    # A second observe, with a shorter window, wants one earlier: it is sent
    # and becomes the stored one. Fired in order, the earlier recheck is live
    # and schedules its successor; the later one then finds itself replaced
    # and schedules nothing, so one chain goes on.
    window_s = asset_cm.STALENESS_WINDOW_S
    short_s = asset_cm.RECHECK_MIN_DELAY_S + 60
    assert short_s < window_s
    ctx = StubCtx(key=KEY, now_ns=_now_ns())
    start = ctx._now_ns
    asyncio.run(observe(ctx, _silver_event_dict()))
    (later,) = _rechecks(ctx)
    later_ns = later["arg"][asset_cm._ARG_FIRE_NS]

    ctx._now_ns = start + 1_000_000_000
    monkeypatch.setattr(asset_cm, "STALENESS_WINDOW_S", short_s)
    asyncio.run(observe(ctx, _silver_event_dict()))
    monkeypatch.setattr(asset_cm, "STALENESS_WINDOW_S", window_s)
    assert len(_rechecks(ctx)) == 2
    earlier = _rechecks(ctx)[-1]
    earlier_ns = earlier["arg"][asset_cm._ARG_FIRE_NS]
    assert ctx._now_ns < earlier_ns < later_ns
    assert ctx._state[asset_cm._KEY_NEXT_RECHECK] == earlier_ns

    ctx._now_ns = earlier_ns
    asyncio.run(recheck_compliance(ctx, earlier["arg"]))
    assert len(_rechecks(ctx)) == 3
    successor_ns = ctx._state[asset_cm._KEY_NEXT_RECHECK]
    assert successor_ns > later_ns

    ctx._now_ns = later_ns
    asyncio.run(recheck_compliance(ctx, later["arg"]))
    assert len(_rechecks(ctx)) == 3
    assert ctx._state[asset_cm._KEY_NEXT_RECHECK] == successor_ns
