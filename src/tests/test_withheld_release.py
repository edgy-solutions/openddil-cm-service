"""A close withheld for want of labels or a tier is released when the asset
first has both (ADR-0050 amendment, 2026-12-09)."""
from __future__ import annotations

import asyncio
import copy
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from events import asset_cm
from events import failure_episodes as fe
from events.asset_cm import apply_cm_event, observe
from tests.test_asset_cm import (
    StubCtx, _episode_cm_event, _now_ns, _resolve_cm_event, _silver_event_dict,
    REAL_BASELINES_DIR,
)
from tests.test_failure_episodes import JournalCtx
from baselines.loader import make_registry

ASSET = "asset-r-0001"
LABELS = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
TIER = {"edge_id": "edge-a", "region_id": "region-a"}
MIN = 60 * 1_000_000_000


@pytest.fixture(autouse=True)
def published():
    asset_cm.set_baseline_registry(make_registry(REAL_BASELINES_DIR))
    out: list[tuple[str, str, bytes]] = []
    asset_cm.set_kafka_publisher(lambda t, k, v: out.append((t, k, v)))
    yield out
    asset_cm.set_baseline_registry(None)
    asset_cm.set_kafka_publisher(None)


def _event(nation=False, tier=False, event_id="evt"):
    ev = _silver_event_dict(asset_id=ASSET)
    ev["eventId"] = event_id
    if nation:
        ev["provenance"].update(originatorNation="ATL", releasableTo=["BDR"])
    if tier:
        ev["provenance"].update(edgeId="edge-a", regionId="region-a")
    return ev


def _observe(ctx, **kw):
    asyncio.run(observe(ctx, _event(**kw)))


def _open_close(ctx, n=0, fault_code="F-1234"):
    ctx._now_ns += MIN
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id=f"open-{n}", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code=fault_code)))
    ctx._now_ns += MIN
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event(
        event_id=f"res-{n}", fault_code=fault_code)))


def _topic(published, topic):
    return [p for p in published if p[0] == topic]


def _released(outcome, reason=""):
    from metrics import cm_failure_episode_release_total as c
    return c.labels(outcome=outcome, reason=reason)._value.get()


def _unlabelled_with_closes(n=1, **first):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    _observe(ctx, **first)
    for i in range(n):
        _open_close(ctx, i, fault_code=f"F-{1000 + i}")
    return ctx


# -- the gate ---------------------------------------------------------------

def test_gate_is_build_records_asset_level_refusal():
    ep = {"discrepancy_id": "ep-1", "detected_at_ns": 1}
    for labels in (None, {"originator_nation": "", "releasable_to": []},
                   {"originator_nation": None}, LABELS,
                   {"originator_nation": "ATL", "releasable_to": []}):
        for tier in (None, {}, {"edge_id": "", "region_id": ""},
                     {"edge_id": "edge-a"}, {"region_id": "region-a"}, TIER):
            _, refusal = fe.build_record(ASSET, labels, tier, ep)
            gate = fe.label_tier_refusal(labels, tier)
            assert (refusal or {}).get("reason") == gate, (labels, tier)
            assert gate is None or gate in fe.RELEASABLE_REASONS


# -- the release ------------------------------------------------------------

def test_unlabelled_close_is_released_once_with_its_own_close_time(published):
    ctx = _unlabelled_with_closes()
    assert _topic(published, fe.TOPIC) == []
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 1
    closed = ctx._state["am_state"]["closed_episodes"][0]
    before = _released("released")

    ctx._now_ns += 3 * MIN
    _observe(ctx, nation=True, tier=True)
    got = _topic(published, fe.TOPIC)
    want, refusal = fe.build_record(ASSET, LABELS, TIER, closed)
    assert refusal is None
    assert got == [(fe.TOPIC, ASSET, want)]
    rec = json.loads(got[0][2])
    assert rec["cleared_at_ns"] == closed["cleared_at_ns"] < ctx._now_ns
    assert rec["detected_at_ns"] == closed["detected_at_ns"]
    assert [lbl for lbl, _ in ctx.runs].count("publish-failure-episode-release") == 1
    assert _released("released") == before + 1
    # No new withheld record, and the stored close is unchanged.
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 1
    assert ctx._state["am_state"]["closed_episodes"] == [closed]

    # Repeated labelled events release nothing more.
    for i in range(3):
        ctx._now_ns += MIN
        _observe(ctx, nation=True, tier=True, event_id=f"again-{i}")
    assert len(_topic(published, fe.TOPIC)) == 1


def test_labels_first_then_tier_releases_at_the_tier(published):
    ctx = _unlabelled_with_closes()
    ctx._now_ns += MIN
    _observe(ctx, nation=True)
    assert _topic(published, fe.TOPIC) == []
    ctx._now_ns += MIN
    _observe(ctx, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 1
    assert json.loads(_topic(published, fe.TOPIC)[0][2])["edge_id"] == "edge-a"


def test_tier_first_then_labels_releases_at_the_labels(published):
    ctx = _unlabelled_with_closes(tier=True)
    w = _topic(published, fe.WITHHELD_TOPIC)
    assert len(w) == 1 and json.loads(w[0][2])["reason"] == "unlabelled"
    ctx._now_ns += MIN
    _observe(ctx, nation=True)
    assert len(_topic(published, fe.TOPIC)) == 1


def test_every_withheld_close_is_released_each_once(published):
    ctx = _unlabelled_with_closes(n=3)
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 3
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    got = _topic(published, fe.TOPIC)
    keys = {(json.loads(v)["episode_id"], json.loads(v)["detected_at_ns"]) for _, _, v in got}
    assert len(got) == 3 and len(keys) == 3


def test_a_duplicate_identity_pair_in_state_is_released_once(published):
    ctx = _unlabelled_with_closes()
    eps = ctx._state["am_state"]["closed_episodes"]
    eps.append(copy.deepcopy(eps[0]))
    dup = _released("release_skipped", "duplicate_pair")
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 1
    assert _released("release_skipped", "duplicate_pair") == dup + 1


def test_a_close_refused_for_its_own_reason_is_kept_and_publishes_nothing(published):
    ctx = _unlabelled_with_closes()
    ctx._state["am_state"]["closed_episodes"][0]["discrepancy_id"] = ""
    n_withheld = len(_topic(published, fe.WITHHELD_TOPIC))
    kept = _released("kept", "no_discrepancy_id")
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    assert _topic(published, fe.TOPIC) == []
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == n_withheld
    assert _released("kept", "no_discrepancy_id") == kept + 1


def test_replay_of_the_releasing_event_publishes_no_second_record(published):
    ctx = _unlabelled_with_closes()
    before = copy.deepcopy(ctx._state)
    first = JournalCtx(ASSET, ctx._now_ns + MIN)
    first._state = copy.deepcopy(before)
    asyncio.run(observe(first, _event(nation=True, tier=True)))
    assert len(_topic(published, fe.TOPIC)) == 1
    retry = JournalCtx(ASSET, ctx._now_ns + MIN, journal=first.journal)
    retry._state = copy.deepcopy(before)
    asyncio.run(observe(retry, _event(nation=True, tier=True)))
    assert len(_topic(published, fe.TOPIC)) == 1


def test_an_exportable_asset_releases_nothing_on_later_events(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    _observe(ctx, nation=True, tier=True)
    _open_close(ctx)
    assert len(_topic(published, fe.TOPIC)) == 1
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="later")
    ctx._now_ns += MIN
    _observe(ctx, event_id="thin")
    assert len(_topic(published, fe.TOPIC)) == 1
    assert not any(lbl == "publish-failure-episode-release" for lbl, _ in ctx.runs)


def test_a_fault_before_first_telemetry_stays_withheld(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="early", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code="F-9")))
    w = _topic(published, fe.WITHHELD_TOPIC)
    assert len(w) == 1 and json.loads(w[0][2])["reason"] == "before_first_telemetry"
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    assert _topic(published, fe.TOPIC) == []
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 1


# -- closes withheld before a Restate state wipe: read from the table -------


def _withheld_bodies(published):
    return [json.loads(v) for _, _, v in _topic(published, fe.WITHHELD_TOPIC)]


@pytest.fixture
def store(monkeypatch):
    """Store configured; reads of other restore paths find nothing."""
    calls: list[tuple] = []
    state = {"rows": [], "error": None}

    async def none_manual(dsn, asset_id):
        return None

    async def none_hist(dsn, asset_id):
        return None

    async def none_decl(dsn, asset_id):
        return None

    async def fake_withheld(dsn, asset_id, reasons):
        calls.append((dsn, asset_id, list(reasons)))
        if state["error"]:
            raise state["error"]
        return copy.deepcopy(state["rows"])

    monkeypatch.setattr(asset_cm, "store_configured", lambda: True)
    monkeypatch.setattr(asset_cm, "read_manual_discrepancies", none_manual)
    monkeypatch.setattr(asset_cm, "read_maintained_history", none_hist)
    monkeypatch.setattr(asset_cm, "read_declared_baseline", none_decl)
    monkeypatch.setattr(asset_cm, "read_withheld_closes", fake_withheld)
    state["calls"] = calls
    return state


def _wiped(published, store, n=1):
    """n closes withheld, then live state wiped: a fresh ctx, rows in the
    store. Returns the fresh ctx; publish log cleared."""
    old = _unlabelled_with_closes(n=n)
    store["rows"] = _withheld_bodies(published)
    assert len(store["rows"]) == n
    published.clear()
    return StubCtx(key=ASSET, now_ns=old._now_ns + MIN)


def test_close_withheld_before_a_wipe_is_released_from_the_table(published, store):
    ctx = _wiped(published, store)
    _observe(ctx, nation=True, tier=True)
    got = _topic(published, fe.TOPIC)
    assert len(got) == 1
    rec = json.loads(got[0][2])
    assert rec["originator_nation"] == "ATL" and rec["edge_id"] == "edge-a"
    assert rec["detected_at_ns"] == store["rows"][0]["detected_at_ns"]
    assert store["calls"][0][1] == ASSET
    assert set(store["calls"][0][2]) == set(fe.RELEASABLE_REASONS)
    assert _topic(published, fe.WITHHELD_TOPIC) == []


def test_a_close_in_live_state_and_the_table_is_emitted_once(published, store):
    ctx = _unlabelled_with_closes()
    store["rows"] = _withheld_bodies(published)
    published.clear()
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 1


def test_two_table_rows_emit_two_records(published, store):
    ctx = _wiped(published, store, n=2)
    _observe(ctx, nation=True, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 2


def _release_lines(caplog, text):
    return [r for r in caplog.records
            if "failure_episode_release " in r.getMessage()
            and text in r.getMessage()]


def test_store_not_configured_reads_no_table(published, store, monkeypatch, caplog):
    monkeypatch.setattr(asset_cm, "store_configured", lambda: False)
    ctx = _wiped(published, store)
    skipped = _released("release_skipped", "no_store")
    with caplog.at_level("INFO"):
        _observe(ctx, nation=True, tier=True)
    assert store["calls"] == []
    assert _topic(published, fe.TOPIC) == []
    assert _released("release_skipped", "no_store") == skipped + 1
    assert len(_release_lines(caplog, "skipped=no_store:1")) == 1
    assert "withheld_catch_up_done" not in ctx._state


def test_an_asset_that_crosses_the_gate_with_no_store_is_read_once_a_store_exists(
        published, store, monkeypatch):
    monkeypatch.setattr(asset_cm, "store_configured", lambda: False)
    ctx = _wiped(published, store)
    rows = store["rows"]
    _observe(ctx, nation=True, tier=True)
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="still-no-store")
    assert _topic(published, fe.TOPIC) == []
    monkeypatch.setattr(asset_cm, "store_configured", lambda: True)
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="store-added")
    got = _topic(published, fe.TOPIC)
    assert len(got) == 1
    assert json.loads(got[0][2])["detected_at_ns"] == rows[0]["episode"]["detected_at_ns"]
    assert len(store["calls"]) == 1
    assert ctx._state["withheld_catch_up_done"] is True


def test_a_close_released_with_no_store_is_published_again_once_a_store_exists(
        published, store, monkeypatch):
    # Pins today's behaviour. With no store the transition releases the live
    # close and leaves the catch-up owed. Once a store is configured the
    # catch-up reads the table; until the projector has written the first
    # record, the close's row is still there, so the close is published a
    # second time, with the same key and the same bytes.
    monkeypatch.setattr(asset_cm, "store_configured", lambda: False)
    ctx = _unlabelled_with_closes()
    store["rows"] = _withheld_bodies(published)
    published.clear()
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    first = _topic(published, fe.TOPIC)
    assert len(first) == 1
    assert store["calls"] == []
    assert "withheld_catch_up_done" not in ctx._state
    monkeypatch.setattr(asset_cm, "store_configured", lambda: True)
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="store-added")
    got = _topic(published, fe.TOPIC)
    assert len(got) == 2
    assert got[1] == got[0]
    assert len(store["calls"]) == 1
    assert ctx._state["withheld_catch_up_done"] is True


SECRET = "planted-body-value-q7"


def _no_line_carries(caplog, value):
    return all(value not in r.getMessage() for r in caplog.records)


def test_each_skipped_release_body_is_counted_under_its_own_reason(
        published, store, caplog):
    ctx = _unlabelled_with_closes()
    live_row = _withheld_bodies(published)[0]
    table_only = copy.deepcopy(live_row)
    table_only["episode"]["detected_at_ns"] -= 1
    table_only["episode"]["note"] = SECRET
    store["rows"] = [SECRET, {"episode": [SECRET]}, {"episode": SECRET},
                     live_row, table_only, copy.deepcopy(table_only)]
    published.clear()
    reasons = ("body_not_object", "episode_not_object", "in_live_state",
               "duplicate_pair")
    before = {r: _released("release_skipped", r) for r in reasons}
    from_store = _released("released", "store")
    with caplog.at_level("INFO"):
        ctx._now_ns += MIN
        _observe(ctx, nation=True, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 2
    assert _released("released", "store") == from_store + 1
    want = {"body_not_object": 1, "episode_not_object": 2, "in_live_state": 1,
            "duplicate_pair": 1}
    for r in reasons:
        assert _released("release_skipped", r) == before[r] + want[r], r
    lines = _release_lines(caplog, "released=2")
    assert len(lines) == 1
    assert ("from_store=1 skipped=body_not_object:1,duplicate_pair:1,"
            "episode_not_object:2,in_live_state:1") in lines[0].getMessage()
    assert caplog.records and _no_line_carries(caplog, SECRET)
    assert ctx._state["withheld_catch_up_done"] is True


def test_a_store_error_propagates(published, store):
    ctx = _wiped(published, store)
    store["error"] = RuntimeError("store down")
    with pytest.raises(RuntimeError, match="store down"):
        _observe(ctx, nation=True, tier=True)
    assert _topic(published, fe.TOPIC) == []


def test_replay_of_a_table_release_publishes_nothing_twice(published, store):
    old = _wiped(published, store)
    first = JournalCtx(ASSET, old._now_ns)
    asyncio.run(observe(first, _event(nation=True, tier=True)))
    assert len(_topic(published, fe.TOPIC)) == 1
    retry = JournalCtx(ASSET, old._now_ns, journal=first.journal)
    asyncio.run(observe(retry, _event(nation=True, tier=True)))
    assert len(_topic(published, fe.TOPIC)) == 1


def test_a_table_row_the_builder_still_refuses_publishes_nothing(published, store):
    ctx = _wiped(published, store)
    store["rows"][0]["episode"]["discrepancy_id"] = ""
    kept = _released("kept", "no_discrepancy_id")
    _observe(ctx, nation=True, tier=True)
    assert _topic(published, fe.TOPIC) == []
    assert _topic(published, fe.WITHHELD_TOPIC) == []
    assert _released("kept", "no_discrepancy_id") == kept + 1


def test_withheld_closes_query_is_read_only_and_filtered(monkeypatch):
    from as_maintained import store_read
    seen = {}

    class Conn:
        async def fetch(self, query, *args):
            seen["query"], seen["args"] = query, args
            return [{"body": json.dumps({"episode": {"a": 1}})},
                    {"body": b'[1]'}, {"body": {"episode": {}}}]

        async def close(self):
            seen["closed"] = True

    async def fake_connect(dsn, **kw):
        seen["kw"] = kw
        return Conn()

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    out = asyncio.run(store_read.read_withheld_closes(
        "dsn", ASSET, sorted(fe.RELEASABLE_REASONS)))
    q = seen["query"]
    assert out == [{"episode": {"a": 1}}, {"episode": {}}]
    assert "w.stage IN ('emit','backfill')" in q
    assert "w.reason = ANY($2::text[])" in q
    assert "NOT EXISTS (SELECT 1 FROM failure_episodes f" in q
    assert q.lstrip().startswith("SELECT")
    assert seen["kw"]["server_settings"] == {"default_transaction_read_only": "on"}
    assert seen["kw"]["timeout"] == 5 and seen["closed"]
    assert seen["args"] == (ASSET, sorted(fe.RELEASABLE_REASONS))


# -- the one-time catch-up of closes withheld before the deploy -------------

KEY = "withheld_catch_up_done"


def _pre_deploy(published, store, n=1):
    """An exportable asset whose n withheld closes are in the table and whose
    catch-up key is absent. The key is deleted from the stub's state to stand
    for state written before the deploy; the table read count is reset."""
    old = _unlabelled_with_closes(n=n)
    rows = _withheld_bodies(published)
    assert len(rows) == n
    published.clear()
    ctx = StubCtx(key=ASSET, now_ns=old._now_ns + MIN)
    store["rows"] = []
    _observe(ctx, nation=True, tier=True)       # becomes exportable, empty table
    assert ctx._state.get(KEY, True) is True
    ctx._state.pop(KEY, None)                    # state as before the deploy
    store["rows"] = rows
    store["calls"].clear()
    published.clear()
    ctx.runs.clear()
    return ctx, rows


def test_a_close_withheld_before_the_deploy_is_released_once_for_an_already_exportable_asset(
        published, store):
    ctx, rows = _pre_deploy(published, store)
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="next")
    got = _topic(published, fe.TOPIC)
    assert len(got) == 1
    rec = json.loads(got[0][2])
    assert rec["cleared_at_ns"] == rows[0]["episode"]["cleared_at_ns"] < ctx._now_ns
    assert rec["detected_at_ns"] == rows[0]["episode"]["detected_at_ns"]
    assert len(store["calls"]) == 1
    assert ctx._state[KEY] is True
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="after")
    assert len(_topic(published, fe.TOPIC)) == 1
    assert len(store["calls"]) == 1


def test_a_scheduled_recheck_also_runs_the_catch_up(published, store):
    ctx, rows = _pre_deploy(published, store)
    ctx._now_ns += MIN
    asyncio.run(asset_cm.recheck_compliance(ctx, {}))
    got = _topic(published, fe.TOPIC)
    assert len(got) == 1
    assert json.loads(got[0][2])["detected_at_ns"] == rows[0]["episode"]["detected_at_ns"]
    assert len(store["calls"]) == 1 and ctx._state[KEY] is True
    ctx._now_ns += MIN
    asyncio.run(asset_cm.recheck_compliance(ctx, {}))
    assert len(_topic(published, fe.TOPIC)) == 1
    assert len(store["calls"]) == 1


def test_the_catch_up_does_not_republish_a_live_close_absent_from_the_table(
        published, store):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    store["rows"] = []
    _observe(ctx, nation=True, tier=True)
    _open_close(ctx)
    assert len(_topic(published, fe.TOPIC)) == 1
    assert len(ctx._state["am_state"]["closed_episodes"]) == 1
    ctx._state.pop(KEY, None)                    # state as before the deploy
    published.clear()
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="next")
    assert _topic(published, fe.TOPIC) == []
    assert ctx._state[KEY] is True


def test_a_close_in_live_state_and_the_table_is_caught_up_once_from_live_state(
        published, store):
    ctx = _unlabelled_with_closes()
    rows = _withheld_bodies(published)
    live = ctx._state["am_state"]["closed_episodes"][0]
    store["rows"] = []
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)        # transition release, empty table
    ctx._state.pop(KEY, None)                    # state as before the deploy
    published.clear()
    rows[0]["episode"]["cleared_at_ns"] = live["cleared_at_ns"] + 12345
    store["rows"] = rows
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="next")
    got = _topic(published, fe.TOPIC)
    assert len(got) == 1
    assert json.loads(got[0][2])["cleared_at_ns"] == live["cleared_at_ns"]


def test_two_table_rows_with_one_identity_pair_are_caught_up_once(published, store):
    ctx, rows = _pre_deploy(published, store)
    store["rows"] = rows + copy.deepcopy(rows)
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="next")
    assert len(_topic(published, fe.TOPIC)) == 1


def _skip_lines(caplog, reason):
    return [r for r in caplog.records
            if "failure_episode_catch_up" in r.getMessage()
            and reason in r.getMessage()]


def test_the_catch_up_without_a_store_reads_and_publishes_nothing_and_stays_owed(
        published, store, monkeypatch, caplog):
    ctx, _ = _pre_deploy(published, store)
    monkeypatch.setattr(asset_cm, "store_configured", lambda: False)
    skipped = _released("catch_up_skipped", "no_store")
    with caplog.at_level("INFO"):
        for i in range(2):
            ctx._now_ns += MIN
            _observe(ctx, nation=True, tier=True, event_id=f"n{i}")
    assert store["calls"] == []
    assert _topic(published, fe.TOPIC) == []
    assert len(_skip_lines(caplog, "skipped=no_store")) == 2
    assert _released("catch_up_skipped", "no_store") == skipped + 2
    assert KEY not in ctx._state


def test_an_asset_passed_with_no_store_is_caught_up_once_a_store_is_configured(
        published, store, monkeypatch):
    ctx, rows = _pre_deploy(published, store)
    monkeypatch.setattr(asset_cm, "store_configured", lambda: False)
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="no-store")
    asyncio.run(asset_cm.recheck_compliance(ctx, {}))
    assert _topic(published, fe.TOPIC) == []
    monkeypatch.setattr(asset_cm, "store_configured", lambda: True)
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="store-added")
    got = _topic(published, fe.TOPIC)
    assert len(got) == 1
    assert json.loads(got[0][2])["detected_at_ns"] == rows[0]["episode"]["detected_at_ns"]
    assert len(store["calls"]) == 1 and ctx._state[KEY] is True
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="after")
    assert len(_topic(published, fe.TOPIC)) == 1 and len(store["calls"]) == 1


def test_each_skipped_catch_up_body_is_counted_under_its_own_reason(
        published, store, caplog):
    ctx, rows = _pre_deploy(published, store)
    store["rows"] = [SECRET, {"episode": [SECRET]},
                     {"episode": None}, rows[0], copy.deepcopy(rows[0])]
    before = {r: _released("catch_up_skipped", r)
              for r in ("body_not_object", "episode_not_object", "duplicate_pair")}
    with caplog.at_level("INFO"):
        ctx._now_ns += MIN
        _observe(ctx, nation=True, tier=True, event_id="next")
    assert len(_topic(published, fe.TOPIC)) == 1
    assert _released("catch_up_skipped", "body_not_object") == before["body_not_object"] + 1
    assert _released("catch_up_skipped", "episode_not_object") == before["episode_not_object"] + 2
    assert _released("catch_up_skipped", "duplicate_pair") == before["duplicate_pair"] + 1
    lines = _skip_lines(caplog, "released=1")
    assert len(lines) == 1
    msg = lines[0].getMessage()
    assert ("skipped=body_not_object:1,duplicate_pair:1,episode_not_object:2"
            in msg)
    assert caplog.records and _no_line_carries(caplog, SECRET)


def test_a_catch_up_of_only_unreadable_bodies_is_logged_and_marked_done(
        published, store, caplog):
    ctx, _ = _pre_deploy(published, store)
    store["rows"] = [42]
    with caplog.at_level("INFO"):
        ctx._now_ns += MIN
        _observe(ctx, nation=True, tier=True, event_id="next")
    assert _topic(published, fe.TOPIC) == []
    assert len(_skip_lines(caplog, "skipped=body_not_object:1")) == 1
    assert ctx._state[KEY] is True


@pytest.mark.parametrize("via", ["observe", "recheck"])
def test_a_failing_catch_up_still_schedules_the_next_recheck(published, store, via):
    ctx, _ = _pre_deploy(published, store)
    ctx._state.pop("next_recheck_ns", None)
    ctx.scheduled.clear()
    store["error"] = RuntimeError("store down")
    ctx._now_ns += MIN
    with pytest.raises(RuntimeError, match="store down"):
        if via == "observe":
            _observe(ctx, nation=True, tier=True, event_id="next")
        else:
            asyncio.run(asset_cm.recheck_compliance(ctx, {}))
    assert [s["handler"] for s in ctx.scheduled] == ["recheck_compliance"]
    assert KEY not in ctx._state


def test_a_failing_transition_release_still_schedules_the_next_recheck(
        published, store):
    ctx = _wiped(published, store)
    ctx.scheduled.clear()
    store["error"] = RuntimeError("store down")
    with pytest.raises(RuntimeError, match="store down"):
        _observe(ctx, nation=True, tier=True)
    assert [s["handler"] for s in ctx.scheduled] == ["recheck_compliance"]


def test_a_catch_up_store_error_propagates_and_leaves_the_key_unset(published, store):
    ctx, _ = _pre_deploy(published, store)
    store["error"] = RuntimeError("store down")
    ctx._now_ns += MIN
    with pytest.raises(RuntimeError, match="store down"):
        _observe(ctx, nation=True, tier=True, event_id="next")
    assert _topic(published, fe.TOPIC) == []
    assert KEY not in ctx._state


def test_the_transition_release_sets_the_key_so_no_catch_up_follows(published, store):
    ctx = _wiped(published, store)
    _observe(ctx, nation=True, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 1
    assert ctx._state[KEY] is True
    assert len(store["calls"]) == 1
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="later")
    asyncio.run(asset_cm.recheck_compliance(ctx, {}))
    assert len(store["calls"]) == 1
    assert len(_topic(published, fe.TOPIC)) == 1


def test_a_catch_up_row_the_builder_still_refuses_publishes_nothing(published, store):
    ctx, rows = _pre_deploy(published, store)
    store["rows"][0]["episode"]["discrepancy_id"] = ""
    kept = _released("kept", "no_discrepancy_id")
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="next")
    assert _topic(published, fe.TOPIC) == []
    assert _topic(published, fe.WITHHELD_TOPIC) == []
    assert _released("kept", "no_discrepancy_id") == kept + 1


def test_replay_of_a_catch_up_publishes_nothing_twice(published, store):
    ctx, _ = _pre_deploy(published, store)
    before = copy.deepcopy(ctx._state)
    first = JournalCtx(ASSET, ctx._now_ns + MIN)
    first._state = copy.deepcopy(before)
    asyncio.run(observe(first, _event(nation=True, tier=True, event_id="next")))
    assert len(_topic(published, fe.TOPIC)) == 1
    retry = JournalCtx(ASSET, ctx._now_ns + MIN, journal=first.journal)
    retry._state = copy.deepcopy(before)
    asyncio.run(observe(retry, _event(nation=True, tier=True, event_id="next")))
    assert len(_topic(published, fe.TOPIC)) == 1


def test_a_not_exportable_asset_runs_no_catch_up(published, store):
    ctx = _unlabelled_with_closes()
    store["rows"] = _withheld_bodies(published)
    store["calls"].clear()
    ctx._now_ns += MIN
    _observe(ctx, event_id="next")
    asyncio.run(asset_cm.recheck_compliance(ctx, {}))
    assert store["calls"] == []
    assert KEY not in ctx._state
