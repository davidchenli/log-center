import json
import time
from typing import Any

import structlog

from repositories.message_sources import PubSubMessage, PubSubMessageSource
from repositories.publish_resource import AsyncPubSubPublisher
from repositories.router_telemetry import RouterStats, log_router_error
from repositories.topic_filter import TopicResolver, build_resolver

logger = structlog.get_logger()


def _to_dlq_bytes(message: PubSubMessage, payload: Any) -> bytes:
    raw_bytes = getattr(message, "raw_data", None)
    if isinstance(raw_bytes, (bytes, bytearray)):
        return bytes(raw_bytes)
    if isinstance(payload, (dict, list)):
        return json.dumps(payload, ensure_ascii=False).encode("utf-8")
    return str(payload).encode("utf-8")


class ProcessMessage:
    def __init__(
        self,
        message_source: PubSubMessageSource,
        publisher: AsyncPubSubPublisher,
        resolver: TopicResolver | None = None,
        report_interval: float = 10.0,
        stats: RouterStats | None = None,
    ) -> None:
        self._message_source = message_source
        self._publisher = publisher
        self._resolver = resolver or build_resolver()
        self._stats = stats or RouterStats()
        self._report_interval = report_interval

        self._total_count = 0
        self._routed_count = 0
        self._skipped_count = 0
        self._last_report_time = time.monotonic()

    def _maybe_log_summary(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_report_time
        if elapsed < self._report_interval:
            return

        logger.info(
            "Processing summary",
            elapsed_sec=round(elapsed, 1),
            total=self._total_count,
            routed=self._routed_count,
            skipped=self._skipped_count,
        )
        self._total_count = 0
        self._routed_count = 0
        self._skipped_count = 0
        self._last_report_time = now

    def _resolve_topic(self, payload: dict[str, Any]) -> str:
        return self._resolver.resolve_target_topic(self._stats, payload)

    def _publish_to_dlq(
        self,
        message: PubSubMessage,
        payload: Any,
        *,
        reason: str,
        detail: str,
    ) -> bool:
        dlq_topic = self._resolver.dlq_topic
        insert_id = payload.get("insertId") if isinstance(payload, dict) else None
        dlq_bytes = _to_dlq_bytes(message, payload)

        try:
            self._publisher.publish_async(
                dlq_topic,
                dlq_bytes,
                insert_id=insert_id,
            )
            self._stats.inc("dlq_published")
            return True
        except Exception as exc:
            self._stats.inc("published_fail")
            log_router_error(
                stage="dlq_publish",
                reason=f"{reason}_dlq_failed",
                detail=f"dlq_topic={dlq_topic}, orig_detail={detail}, error={exc}",
            )
            return False

    def _process_message(self, message: PubSubMessage) -> None:
        self._total_count += 1
        self._stats.inc("received")

        try:
            payload = message.data
            if not isinstance(payload, dict):
                self._stats.inc("parse_error")
                detail = f"expected dict payload, got {type(payload).__name__}"
                log_router_error(
                    stage="parse",
                    reason="invalid_message_data",
                    detail=detail,
                )
                if self._publish_to_dlq(
                    message,
                    payload,
                    reason="invalid_message_data",
                    detail=detail,
                ):
                    self._routed_count += 1
                else:
                    self._skipped_count += 1
                return

            try:
                target_topic = self._resolve_topic(payload)
            except Exception as exc:
                self._stats.inc("parse_error")
                detail = str(exc)
                log_router_error(
                    stage="route",
                    reason="resolve_target_topic_failed",
                    detail=detail,
                )
                if self._publish_to_dlq(
                    message,
                    payload,
                    reason="resolve_target_topic_failed",
                    detail=detail,
                ):
                    self._routed_count += 1
                else:
                    self._skipped_count += 1
                return

            raw_bytes = getattr(message, "raw_data", None)
            if not isinstance(raw_bytes, (bytes, bytearray)):
                self._stats.inc("parse_error")
                detail = f"target_topic={target_topic}, insertId={payload.get('insertId')}"
                log_router_error(
                    stage="parse",
                    reason="missing_raw_bytes",
                    detail=detail,
                )
                if self._publish_to_dlq(
                    message,
                    payload,
                    reason="missing_raw_bytes",
                    detail=detail,
                ):
                    self._routed_count += 1
                else:
                    self._skipped_count += 1
                return

            try:
                self._publisher.publish_async(
                    target_topic,
                    bytes(raw_bytes),
                    insert_id=payload.get("insertId"),
                )
            except Exception as exc:
                self._stats.inc("published_fail")
                detail = f"target_topic={target_topic}, error={exc}"
                log_router_error(
                    stage="publish",
                    reason="publish_async_failed",
                    detail=detail,
                )
                if self._publish_to_dlq(
                    message,
                    payload,
                    reason="publish_async_failed",
                    detail=detail,
                ):
                    self._routed_count += 1
                else:
                    self._skipped_count += 1
                return

            self._routed_count += 1
            self._stats.inc("published_ok")
        finally:
            self._maybe_log_summary()

    def run(self) -> None:
        logger.info("Starting message processing...")
        self._message_source.start(self._process_message)

    def stop(self) -> None:
        logger.info("Stopping message processing...")
        self._message_source.stop()
        self._publisher.flush()
        self._last_report_time = 0.0
        self._maybe_log_summary()