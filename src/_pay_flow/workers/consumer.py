import asyncio
import json
import aio_pika
from aio_pika.abc import AbstractRobustChannel
from sqlalchemy import select, update
from loguru import logger

from _pay_flow.core.config import settings
from _pay_flow.db.engine import AsyncSessionLocal
from _pay_flow.db.models import Payment, PaymentStatus, OutboxMessage
from _pay_flow.workers.gateway import call_external_gateway, GatewayError
from _pay_flow.events.publisher import publish_event


_publisher_connection = None
_publisher_channel = None


async def get_publisher_channel() -> AbstractRobustChannel:
    """Создает или возвращает уже существующий канал для публикации событий."""
    global _publisher_connection, _publisher_channel

    if _publisher_channel is None or _publisher_channel.is_closed:
        logger.info("Initializing single RabbitMQ connection for publisher...")
        _publisher_connection = await aio_pika.connect_robust(settings.rabbitmq_url)
        _publisher_channel = await _publisher_connection.channel()

    return _publisher_channel


async def process_payment_task(payment_id: int):
    async with AsyncSessionLocal() as session:
        try:
            await session.execute(
                update(Payment).where(Payment.id == payment_id).values(status=PaymentStatus.PROCESSING))
            await session.commit()

            await call_external_gateway(payment_id, settings.gateway_url, settings.gateway_timeout)
            status = PaymentStatus.SUCCESS
        except GatewayError:
            status = PaymentStatus.FAILED

        await session.execute(update(Payment).where(Payment.id == payment_id).values(status=status))
        await session.commit()

        channel = await get_publisher_channel()
        await publish_event(
            channel=channel,
            routing_key="payment.status.updated",
            payload={"payment_id": payment_id, "status": status.value}
        )


async def run_outbox_poller():
    logger.info("Outbox poller started.")

    while True:
        try:
            channel = await get_publisher_channel()

            async with AsyncSessionLocal() as session:
                stmt = select(OutboxMessage).where(OutboxMessage.processed == False).limit(100)
                result = await session.execute(stmt)
                messages = result.scalars().all()

                if messages:
                    for msg in messages:
                        try:
                            payload = json.loads(msg.payload)
                            await publish_event(
                                channel=channel,
                                routing_key="payment.created",
                                payload=payload
                            )
                            msg.processed = True
                        except Exception as e:
                            logger.error(f"Outbox processing failed for msg {msg.id}: {e}")
                            global _publisher_channel, _publisher_connection
                            _publisher_channel = None
                            _publisher_connection = None
                            break

                    await session.commit()
        except Exception as e:
            logger.error(f"Outbox poller error: {e}")

        await asyncio.sleep(5)


async def run_rabbitmq_consumer():
    logger.info("RabbitMQ consumer started.")
    retry_delay = 5

    while True:
        try:
            connection = await aio_pika.connect_robust(settings.rabbitmq_url)
            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=1)
                queue = await channel.declare_queue("payments_process_queue", durable=True)

                logger.info("Waiting for messages in queue...")
                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        async with message.process():
                            payload = json.loads(message.body.decode())
                            payment_id = payload.get("payment_id")
                            logger.info(f"Received task for payment_id: {payment_id}")
                            await process_payment_task(payment_id)
                retry_delay = 5
        except Exception as e:
            logger.error(f"RabbitMQ connection lost: {e}. Reconnecting in {retry_delay}s...")
            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 30)