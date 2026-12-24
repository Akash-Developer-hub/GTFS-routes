"""
realtime
========
Netherlands GTFS-Realtime Integration Package.
Provides cached polling, normalization, and API routes for:
  - Trip Updates (bus & train)
  - Vehicle Positions
  - Service Alerts
"""

import logging as _logging
import os as _os

# uvicorn only configures its own loggers; without a handler here, every INFO
# line from gtfs_realtime.* (poller/cache) is dropped. Set REALTIME_LOG_LEVEL to tune.
_rt_log = _logging.getLogger("gtfs_realtime")
if not _rt_log.handlers:
    _h = _logging.StreamHandler()
    _h.setFormatter(_logging.Formatter("%(levelname)-7s %(name)s: %(message)s"))
    _rt_log.addHandler(_h)
    _rt_log.setLevel(_os.environ.get("REALTIME_LOG_LEVEL", "INFO").upper())
    _rt_log.propagate = False

from .models import (
    Alert,
    FeedMetadata,
    HealthState,
    ResponseEnvelope,
    RouteRealtime,
    StopRealtime,
    StopTimeUpdate,
    TripRealtime,
    TripUpdate,
    VehiclePosition,
)
from .cache import CacheStore, MemoryCacheStore, RedisCacheStore, get_cache_store
from .poller import RealtimePoller, get_realtime_poller
from .router import realtime_router

__all__ = [
    "Alert",
    "FeedMetadata",
    "HealthState",
    "ResponseEnvelope",
    "RouteRealtime",
    "StopRealtime",
    "StopTimeUpdate",
    "TripRealtime",
    "TripUpdate",
    "VehiclePosition",
    "CacheStore",
    "MemoryCacheStore",
    "RedisCacheStore",
    "get_cache_store",
    "RealtimePoller",
    "get_realtime_poller",
    "realtime_router",
]

