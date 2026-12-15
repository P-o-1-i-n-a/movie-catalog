import asyncio
import logging
from typing import Any

from confluent_kafka import KafkaException
from confluent_kafka.aio import AIOProducer

from app.schemas import TitleEvent


logger = logging.getLogger(__name__)


class KafkaProducerError(Exception):
    """Base exception for Kafka publishing errors."""


class KafkaProducerUnavailableError(KafkaProducerError):
    """Raised when Kafka Producer is not initialized."""


class KafkaDeliveryError(KafkaProducerError):
    """Raised when Kafka does not confirm message delivery."""


class CatalogEventProducer:
    """
    Asynchronous Kafka Producer for catalog domain events.

    One instance should be created per application process
    and shared between requests.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        client_id: str = "movie-catalog-backend",
    ) -> None:
        if not bootstrap_servers.strip():
            raise ValueError("Kafka bootstrap servers must not be empty")

        if not topic.strip():
            raise ValueError("Kafka topic must not be empty")

        self._topic = topic
        self._producer: AIOProducer | None = None

        self._config: dict[str, Any] = {
            "bootstrap.servers": bootstrap_servers,
            "client.id": client_id,

            # Delivery guarantees
            "acks": "all",
            "enable.idempotence": True,

            # Reliability and timeouts
            "message.timeout.ms": 120_000,
            "request.timeout.ms": 30_000,
            "retry.backoff.ms": 500,

            # Batching and compression
            "compression.type": "gzip",
            "linger.ms": 5,
            "batch.size": 65536,
        }

    async def start(self) -> None:
        """Initialize the underlying Kafka Producer."""

        if self._producer is not None:
            return

        try:
            self._producer = AIOProducer(self._config)

            logger.info(
                "Kafka Producer initialized. Topic: %s",
                self._topic,
            )

        except Exception:
            logger.exception("Failed to initialize Kafka Producer")
            raise

    async def publish(self, event: TitleEvent) -> None:
        """
        Publish a validated catalog event.

        The method returns only after Kafka confirms delivery.
        """

        if self._producer is None:
            raise KafkaProducerUnavailableError(
                "Kafka Producer has not been started"
            )

        event_key = str(event.title_id)
        event_value = event.model_dump_json().encode("utf-8")

        try:
            delivery_future = await self._producer.produce(
                topic=self._topic,
                key=event_key,
                value=event_value,
            )

            message = await asyncio.wait_for(
                delivery_future,
                timeout=125,
            )

            logger.info(
                "Kafka event delivered: event_id=%s "
                "event_type=%s topic=%s partition=%s offset=%s",
                event.event_id,
                event.event_type,
                message.topic(),
                message.partition(),
                message.offset(),
            )

        except asyncio.TimeoutError as exc:
            logger.exception(
                "Kafka delivery confirmation timed out: event_id=%s",
                event.event_id,
            )

            raise KafkaDeliveryError(
                f"Delivery confirmation timed out for event "
                f"{event.event_id}"
            ) from exc

        except Exception as exc:
            logger.exception(
                "Failed to publish Kafka event: event_id=%s",
                event.event_id,
            )

            raise KafkaDeliveryError(
                f"Failed to deliver event {event.event_id}"
            ) from exc

    async def close(self) -> None:
        """Flush pending messages and release Producer resources."""

        producer = self._producer

        if producer is None:
            return

        self._producer = None

        try:
            await producer.flush()
            logger.info("Kafka Producer flushed successfully")

        finally:
            await producer.close()
            logger.info("Kafka Producer closed successfully")