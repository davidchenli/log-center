import threading
from dataclasses import dataclass, field

import structlog

logger = structlog.get_logger("pubsub-router")


@dataclass
class RouterStats:
    received: int = 0
    matched: int = 0
    published_ok: int = 0
    published_fail: int = 0
    parse_error: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def inc(self, field_name: str, count: int = 1) -> None:
        with self._lock:
            setattr(self, field_name, getattr(self, field_name) + count)

    def snapshot_and_reset(self) -> dict:
        with self._lock:
            data = {
                "received": self.received,
                "matched": self.matched,
                "published_ok": self.published_ok,
                "published_fail": self.published_fail,
                "parse_error": self.parse_error,
            }
            self.received = 0
            self.matched = 0
            self.published_ok = 0
            self.published_fail = 0
            self.parse_error = 0
            return data


def start_heartbeat_loop(
    stats: RouterStats,
    stop_event: threading.Event,
    interval_sec: int = 60,
) -> threading.Thread:
    def _run() -> None:
        while not stop_event.wait(interval_sec):
            logger.info(
                "router_heartbeat",
                interval_sec=interval_sec,
                stats=stats.snapshot_and_reset(),
            )

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return t


def log_router_error(stage: str, reason: str, detail: str = "") -> None:
    logger.error(
        "router_error",
        stage=stage,
        reason=reason,
        detail=detail[:500],
    )