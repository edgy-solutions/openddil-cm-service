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
    "Closed episodes read when an asset first had both labels and a tier: "
    "outcome released (emitted to failure-episodes) or kept (still refused, "
    "left withheld; reason is the builder's, for the transition release and "
    "the catch-up alike). The one-time catch-up of closes withheld before "
    "the deploy counts released with reason catch_up, and catch_up_skipped "
    "with reason no_store (every run while no store is configured; the "
    "catch-up is not marked done), body_not_object, episode_not_object or "
    "duplicate_pair",
    ["outcome", "reason"],
)
