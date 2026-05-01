import json
import aio_pika
from loguru import logger
from aio_pika.abc import AbstractRobustChannel


async def publish_event(channel: AbstractRobustChannel, routing_key: str, payload: dict):
    try:
        exchange = await channel.declare_exchange(
            "payments_events", aio_pika.ExchangeType.TOPIC, durable=True
        )

        await exchange.publish(
            aio_pika.Message(body=json.dumps(payload).encode()),
            routing_key=routing_key,
        )
        logger.info(f"Event published to {routing_key}")
    except Exception as e:
        logger.error(f"Failed to publish event to RabbitMQ: {e}")
        raise
