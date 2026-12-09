import os
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from psycopg import OperationalError
from psycopg.errors import LockNotAvailable, QueryCanceled, UndefinedTable
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout, TooManyRequests
from pydantic import BaseModel

from messaging.auth import load_credentials, tenant_identity
from messaging.db import database_url
from messaging.events import OrderCreatedV1
from messaging.store import IdempotencyConflict, TenantBacklogFull, place_order
from messaging.telemetry import queue_metrics


@asynccontextmanager
async def lifespan(app):
    app.state.credentials = load_credentials()
    app.state.pending_limit = int(os.environ.get("TENANT_PENDING_LIMIT", "0"))
    if app.state.pending_limit < 0:
        raise ValueError("TENANT_PENDING_LIMIT must be nonnegative")
    with ConnectionPool(
        database_url(), min_size=1, max_size=10, max_waiting=32, timeout=2,
        configure=configure_api_connection,
        kwargs={"row_factory": dict_row, "connect_timeout": 5}, open=False,
    ) as pool:
        app.state.pool = pool
        yield


def configure_api_connection(conn):
    with conn.transaction():
        conn.execute("SET statement_timeout = '2s'")
        conn.execute("SET lock_timeout = '500ms'")


app = FastAPI(title="PostgreSQL Messaging Lab", lifespan=lifespan)
Identity = Annotated[str | None, Depends(tenant_identity)]
DATABASE_UNAVAILABLE = (PoolTimeout, TooManyRequests, OperationalError, LockNotAvailable, QueryCanceled)


class OrderInput(OrderCreatedV1):
    simulate_failure: bool = False


class OrderAccepted(BaseModel):
    order_id: UUID


class OrderStatus(OrderAccepted):
    tenant: str
    amount_cents: int
    state: str
    attempts: int
    completed_at: datetime | None
    last_error: str | None
    projected: bool


@app.get("/livez")
def live():
    return {"alive": True}


@app.get("/readyz")
def ready(request: Request):
    try:
        with request.app.state.pool.connection() as conn:
            conn.execute("SELECT 1 FROM outbox LIMIT 0")
    except (*DATABASE_UNAVAILABLE, UndefinedTable) as error:
        raise HTTPException(503, "Database unavailable") from error
    return {"ready": True}


@app.get("/metrics", include_in_schema=False)
def metrics(request: Request):
    try:
        with request.app.state.pool.connection() as conn:
            body = queue_metrics(conn)
    except (*DATABASE_UNAVAILABLE, UndefinedTable) as error:
        raise HTTPException(503, "Metrics temporarily unavailable") from error
    return Response(body, media_type="text/plain; version=0.0.4")


@app.post("/orders", status_code=202, responses={
    409: {"description": "Idempotency conflict"},
    429: {"description": "Tenant backlog at capacity"},
    503: {"description": "Database unavailable or busy"},
})
def create_order(
    order: OrderInput,
    request: Request,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=128)],
    identity: Identity,
) -> OrderAccepted:
    if identity is not None and (identity != order.tenant or order.simulate_failure):
        raise HTTPException(403, "Order is outside the caller's permissions")
    try:
        with request.app.state.pool.connection() as conn:
            order_id = place_order(
                conn, order.tenant, idempotency_key, order.amount_cents, order.simulate_failure,
                pending_limit=request.app.state.pending_limit,
            )
    except IdempotencyConflict as error:
        raise HTTPException(409, "Idempotency key already used for a different order") from error
    except TenantBacklogFull as error:
        raise HTTPException(
            429, "Tenant backlog at capacity", headers={"Retry-After": "1"},
        ) from error
    except DATABASE_UNAVAILABLE as error:
        raise HTTPException(
            503, "Database unavailable; retry with the same key", headers={"Retry-After": "1"},
        ) from error
    return OrderAccepted(order_id=order_id)


@app.get("/orders/{order_id}")
def get_order(order_id: UUID, request: Request, identity: Identity) -> OrderStatus:
    try:
        with request.app.state.pool.connection() as conn:
            row = conn.execute(
                """
                SELECT o.id AS order_id, o.tenant, o.amount_cents, e.state,
                       e.attempts, e.completed_at, e.last_error,
                       p.order_id IS NOT NULL AS projected
                FROM orders o JOIN outbox e ON e.order_id = o.id
                LEFT JOIN order_projection p ON p.order_id = o.id
                WHERE o.id = %s AND (%s::text IS NULL OR o.tenant = %s)
                """,
                (order_id, identity, identity),
            ).fetchone()
    except DATABASE_UNAVAILABLE as error:
        raise HTTPException(503, "Database unavailable") from error
    if row is None:
        raise HTTPException(404, "Order not found")
    return OrderStatus.model_validate(row)
