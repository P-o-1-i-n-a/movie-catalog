import asyncio
import os

from datetime import datetime, timezone
from uuid import uuid4

from app.kafka.producer import CatalogEventProducer
from app.schemas import GenreResponse, TitleEvent, TitleEventData


async def run_integration_test() -> None:
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092",
    )

    topic = os.getenv(
        "KAFKA_TOPIC",
        "catalog-events",
    )

    producer = CatalogEventProducer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
    )

    now = datetime.now(timezone.utc)

    title_data = TitleEventData(
        id=999,
        name="Kafka Integration Test",
        description="Testing real Kafka message delivery",
        type="movie",
        release_year=2026,
        duration=120,
        seasons_count=None,
        rating=8.5,
        created_at=now,
        updated_at=now,
        genres=[
            GenreResponse(
                id=1,
                name="Test",
            )
        ],
    )

    event = TitleEvent(
        event_id=uuid4(),
        event_type="title.created",
        event_time=now,
        schema_version=1,
        title_id=title_data.id,
        title=title_data,
    )

    try:
        await producer.start()
        await producer.publish(event)

        print("SUCCESS: Kafka confirmed message delivery")

    finally:
        await producer.close()


if __name__ == "__main__":
    asyncio.run(run_integration_test())