"""SSE endpoint streaming enriched vehicle positions produced by Flink from Kafka."""

from __future__ import annotations

import asyncio
import logging
import uuid

from fastapi import APIRouter
from fastapi.sse import EventSourceResponse, ServerSentEvent

from transit.infra import topics
from transit.infra.kafka import make_consumer

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/stream", tags=["stream"])


@router.get("/vehicle-positions", response_class=EventSourceResponse)
async def stream_vehicle_positions():
    consumer = make_consumer(
        group_id=f"{topics.VEHICLE_POSITIONS_ENRICHED}-{uuid.uuid4()}",
        topics=[topics.VEHICLE_POSITIONS_ENRICHED],
        extra_config={
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        },
    )

    try:
        while True:
            # Grab up to 500 enriched messages at once without blocking the event loop
            msgs = await asyncio.to_thread(consumer.consume, 500, 0.2)

            if not msgs:
                continue

            for msg in msgs:
                if msg.error():
                    logger.error("Kafka consumer error: %s", msg.error())
                    continue
                payload = msg.value()
                if payload:
                    yield ServerSentEvent(raw_data=payload.decode("utf-8"))

    finally:
        consumer.close()
