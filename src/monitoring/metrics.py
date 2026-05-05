"""Counter helpers shared by collectors and the health monitor.

Right now the writer carries the canonical counters (events written, bytes,
drops). Per-stream rate is computed by ``HealthMonitor`` from writer state.
This module is reserved for future Prometheus/StatsD style exporters; today
it's intentionally empty — see healthcheck.py for the runtime metric loop.
"""
from __future__ import annotations
