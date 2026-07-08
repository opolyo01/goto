from typing import TypedDict


class OrderState(TypedDict, total=False):
    order_id: str
    customer_id: str
    restaurant_id: str
    courier_id: str | None
    status: str
