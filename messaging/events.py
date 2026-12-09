from typing import Annotated

from pydantic import BaseModel, Field, StrictBool, ValidationError

TENANT_PATTERN = r"^[A-Za-z0-9._-]{1,80}$"
Tenant = Annotated[str, Field(pattern=TENANT_PATTERN)]


class OrderCreatedV1(BaseModel):
    tenant: Tenant
    amount_cents: Annotated[int, Field(strict=True, gt=0, le=10**12)]
    simulate_failure: StrictBool = False


def rejection_reason(event):
    if event["event_type"] != "order.created.v1":
        return "unsupported event type"
    try:
        payload = OrderCreatedV1.model_validate(event["payload"])
    except ValidationError:
        return "invalid order.created.v1 payload"
    if payload.simulate_failure:
        return "simulated handler failure"
    return None
