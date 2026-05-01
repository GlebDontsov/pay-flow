import json
import aio_pika
from loguru import logger
from _pay_flow.core.config import settings


async def publish_event(routing_key: str, payload: dict):
    try:
        connection = await aio_pika.connect_robust(settings.rabbitmq_url)
        async with connection:
            channel = await connection.channel()
            await channel.declare_exchange(
                "payments_events", aio_pika.ExchangeType.TOPIC, durable=True
            )

            await channel.default_exchange.publish(
                aio_pika.Message(body=json.dumps(payload).encode()),
                routing_key=routing_key,
            )
            logger.info(f"Event published to {routing_key}")
    except Exception as e:
        logger.error(f"Failed to publish event to RabbitMQ: {e}")
        raise
