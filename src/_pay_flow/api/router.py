from loguru import logger
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from _pay_flow.api.schemas import PaymentCreateRequest, PaymentResponse
from _pay_flow.db.engine import get_db_session
from _pay_flow.services.payment import PaymentService

router = APIRouter(prefix="/api/v1", tags=["payments"])


@router.post("/payments", response_model=PaymentResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_payment(
    data: PaymentCreateRequest, session: AsyncSession = Depends(get_db_session)
):
    try:
        payment = await PaymentService.create_payment(session, data)
        return payment
    except Exception as e:
        logger.error(f"Failed to create payment: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")
