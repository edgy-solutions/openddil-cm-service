"""
Prometheus metrics for openddil-cm-service.

Exposed on a plain HTTP server (prometheus_client.start_http_server),
started once by main.py at process boot — separate from the Restate
ASGI endpoint on CM_HTTP_PORT. Port is METRICS_PORT (default 9464, the
Prometheus-assigned default exporter port).

Counters here are incremented directly from handler bodies in
events/asset_cm.py, NOT via ctx.run(). Restate's at-least-once delivery
means a crashed-and-retried invocation re-executes the handler function
from the top, including any `.inc()` call that already fired before the
crash point — so these counters count HANDLER INVOCATIONS, not distinct
logical events. A retried invocation for the same inbound message can
increment the same counter twice. Treat these as liveness/volume signals,
not an exact event tally.
"""
from __future__ import annotations

from prometheus_client import Counter

cm_removal_unknown_asset_dropped_total = Counter(
    "cm_removal_unknown_asset_dropped_total",
    "Remove Entity claims for an asset_id with no AssetCM state, dropped",
)

cm_failure_episode_withheld_total = Counter(
    "cm_failure_episode_withheld_total",
    "Refused failure episodes kept on failure-episodes-withheld",
    ["stage", "reason"],
)

cm_failure_episode_release_total = Counter(
    "cm_failure_episode_release_total",
    "Withheld closes read for release. Outcome released (emitted to "
    "failure-episodes) has reason empty (from live state, when an asset "
    "first has both labels and a tier), store (from the withheld table, at "
    "that same transition) or catch_up (the one-time catch-up of closes "
    "withheld before the deploy). Outcome kept (still refused, left "
    "withheld) has the builder's reason, on either path. Outcome "
    "release_skipped (the transition) has reason no_store (table not read; "
    "the catch-up stays owed), body_not_object, episode_not_object, "
    "in_live_state (pair already read from live state) or duplicate_pair "
    "(a second close in live state, or a second table row, with a pair "
    "already read). "
    "Outcome catch_up_skipped has reason no_store (every run while no store "
    "is configured; the catch-up is not marked done), body_not_object, "
    "episode_not_object or duplicate_pair",
    ["outcome", "reason"],
)
