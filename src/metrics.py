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

The input-handled gauge is different: it is set only after the handler body
has returned, so a crashed or retried invocation does not move it before the
work is done. A retry that then succeeds sets it once more, at its own end.
"""
from __future__ import annotations

from prometheus_client import Counter, Gauge

cm_removal_unknown_asset_dropped_total = Counter(
    "cm_removal_unknown_asset_dropped_total",
    "Remove Entity claims for an asset_id with no AssetCM state, dropped",
)

cm_failure_episode_withheld_total = Counter(
    "cm_failure_episode_withheld_total",
    "Refused failure episodes kept on failure-episodes-withheld",
    ["stage", "reason"],
)

cm_input_last_handled_timestamp_seconds = Gauge(
    "cm_input_last_handled_timestamp_seconds",
    "Wall-clock time (Unix seconds) at which the handler last returned "
    "normally for a message; 0 means none handled since start",
    ["handler"],
)
# Create both series now so they export at 0 before the first message.
cm_input_last_handled_timestamp_seconds.labels(handler="observe")
cm_input_last_handled_timestamp_seconds.labels(handler="apply_cm_event")
