from pydantic import BaseModel, Field
from _pay_flow.db.models import PaymentStatus


class PaymentCreateRequest(BaseModel):
    amount: float = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    description: str | None = None


class PaymentResponse(BaseModel):
    id: int
    amount: float
    currency: str
    description: str | None
    status: PaymentStatus

    class Config:
        from_attributes = True
