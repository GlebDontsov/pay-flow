import json
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from _pay_flow.api.schemas import PaymentCreateRequest
from _pay_flow.db.models import Payment, PaymentStatus, OutboxMessage


class PaymentService:
    @staticmethod
    async def create_payment(session: AsyncSession, data: PaymentCreateRequest) -> Payment:
        payment = Payment(
            amount=data.amount,
            currency=data.currency,
            description=data.description,
            status=PaymentStatus.PENDING,
        )
        session.add(payment)
        await session.flush()

        outbox_entry = OutboxMessage(
            payload=json.dumps({"event_type": "payment_created", "payment_id": payment.id})
        )
        session.add(outbox_entry)

        logger.info(f"Payment {payment.id} created and added to outbox")
        return payment

    @staticmethod
    async def update_status(session: AsyncSession, payment_id: int, status: PaymentStatus) -> None:
        stmt = select(Payment).where(Payment.id == payment_id)
        result = await session.execute(stmt)
        payment = result.scalar_one_or_none()

        if payment:
            payment.status = status
