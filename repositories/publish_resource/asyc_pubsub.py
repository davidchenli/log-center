from concurrent.futures import FIRST_COMPLETED, Future, wait
from threading import Lock

import structlog
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1 import PublisherClient
from google.cloud.pubsub_v1.types import BatchSettings

logger = structlog.get_logger()


class AsyncPubSubPublisher:
    def __init__(
        self,
        project_id: str,
        max_inflight_futures: int = 2000,
        batch_max_messages: int = 200,
        batch_max_bytes: int = 1024 * 1024,
        batch_max_latency: float = 0.02,
    ):
        self.project_id = project_id
        self._max_inflight = max_inflight_futures
        batch_settings = BatchSettings(
            max_messages=batch_max_messages,
            max_bytes=batch_max_bytes,
            max_latency=batch_max_latency,
        )
        self.publisher: PublisherClient = pubsub_v1.PublisherClient(batch_settings=batch_settings)
        self._lock = Lock()
        self._futures: set[Future] = set()

    def publish_async(
        self,
        topic_id: str,
        data: bytes,
        insert_id: str | None = None,
    ) -> Future:
        topic_path = self.publisher.topic_path(self.project_id, topic_id)
        future = self.publisher.publish(topic_path, data)

        with self._lock:
            self._futures.add(future)

        def _on_done(fut: Future) -> None:
            with self._lock:
                self._futures.discard(fut)
            exc = fut.exception()
            if exc is not None:
                logger.error(
                    "Failed to publish message to Pub/Sub",
                    topic_id=topic_id,
                    insert_id=insert_id,
                    error=str(exc),
                )

        future.add_done_callback(_on_done)

        while True:
            with self._lock:
                if len(self._futures) < self._max_inflight:
                    return future
                pending = list(self._futures)
            wait(pending, timeout=0.05, return_when=FIRST_COMPLETED)

    def flush(self, timeout: float = 30.0) -> None:
        with self._lock:
            pending = list(self._futures)
        if pending:
            wait(pending, timeout=timeout)