import re
import uuid

from pydantic import BaseModel, Field, field_validator

UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE)


class OrderItem(BaseModel):
    name: str
    qty: int = Field(gt=0)
    priceCents: int = Field(ge=0)


class CreateOrderRequest(BaseModel):
    id: str | None = None
    customerId: str
    restaurantId: str
    items: list[OrderItem] = Field(min_length=1, max_length=20)

    @field_validator("id")
    @classmethod
    def validate_id(cls, v):
        if v is not None and not UUID_RE.match(v):
            raise ValueError("id must be a UUID")
        return v

    def resolved_id(self) -> str:
        return self.id if self.id else str(uuid.uuid4())
