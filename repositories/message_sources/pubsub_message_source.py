import json
from collections.abc import Callable

import structlog
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.subscriber import futures
from google.cloud.pubsub_v1.subscriber.message import Message

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any



@dataclass
class PubSubMessage:
    ack_id: str
    data: dict[str, Any]
    raw_data: bytes
    publish_time: datetime
    attributes: dict[str, str] = field(default_factory=dict)


logger = structlog.get_logger()


class PubSubMessageSource:
    def __init__(self, project_id: str, subscription_id: str, max_messages: int = 1):
        self._subscriber = pubsub_v1.SubscriberClient()
        self._subscription_path = self._subscriber.subscription_path(project_id, subscription_id)
        self._max_messages = max_messages
        self._streaming_pull_future: futures.StreamingPullFuture | None = None
        logger.info(
            "PubSub adapter initialized",
            project_id=project_id,
            subscription_id=subscription_id,
            max_messages=self._max_messages,
        )

    def start(self, handler: Callable[[PubSubMessage], None]) -> None:
        if self._streaming_pull_future:
            logger.warning("Streaming pull is already running.")
            return

        def _callback_wrapper(message: Message) -> None:
            try:
                logger.debug("Message received", ack_id=message.ack_id)
                data = json.loads(message.data.decode("utf-8"))

                domain_message = PubSubMessage(
                    ack_id=message.ack_id,
                    data=data,
                    raw_data=message.data,
                    publish_time=message.publish_time,
                    attributes=dict(message.attributes),
                )

                handler(domain_message)

                message.ack()
                logger.debug("Message acknowledged", ack_id=message.ack_id)
            except Exception as e:
                logger.error(
                    "Failed to process message, nacking it.",
                    error=str(e),
                    ack_id=message.ack_id,
                )
                message.nack()

        self._streaming_pull_future = self._subscriber.subscribe(
            self._subscription_path, callback=_callback_wrapper,
            flow_control=pubsub_v1.types.FlowControl(
                max_messages=self._max_messages,
            )
        )
        logger.info(
            "Streaming pull started. Listening for messages...",
            subscription=self._subscription_path
        )

    def stop(self) -> None:
        if self._streaming_pull_future:
            logger.info("Stopping streaming pull...")
            self._streaming_pull_future.cancel()
            try:
                self._streaming_pull_future.result(timeout=30)
            except TimeoutError:
                logger.warning("Timeout waiting for streaming pull to shut down.")
            except Exception as e:
                logger.error("Error during streaming pull shutdown", error=str(e))

            self._subscriber.close()
            self._streaming_pull_future = None
            logger.info("Streaming pull stopped.")
        else:
            logger.info("Streaming pull is not running.")
