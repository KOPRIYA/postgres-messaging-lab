from uuid import uuid4

from psycopg.types.json import Jsonb


class IdempotencyConflict(Exception):
    pass


class TenantBacklogFull(Exception):
    pass


def place_order(conn, tenant, key, amount_cents, simulate_failure, *, pending_limit=0):
    with conn.transaction():
        if pending_limit:
            # Serialize admission for this tenant across API replicas. Workers can
            # still drain the queue while a writer holds this transaction lock.
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 417202))",
                (tenant,),
            )
            existing = find_order(conn, tenant, key)
            if existing is not None:
                return replay_order(existing, amount_cents, simulate_failure)
            full = conn.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM orders o JOIN outbox e ON e.order_id = o.id
                    WHERE o.tenant = %s AND e.state IN ('ready', 'leased')
                    OFFSET %s LIMIT 1
                ) AS full
                """,
                (tenant, pending_limit - 1),
            ).fetchone()["full"]
            if full:
                raise TenantBacklogFull

        row = conn.execute(
            """
            INSERT INTO orders (id, tenant, idempotency_key, amount_cents, simulate_failure)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (tenant, idempotency_key) DO NOTHING
            RETURNING id
            """,
            (uuid4(), tenant, key, amount_cents, simulate_failure),
        ).fetchone()
        if row is None:
            # A separate statement at READ COMMITTED sees the winning commit.
            return replay_order(find_order(conn, tenant, key), amount_cents, simulate_failure)

        conn.execute(
            "INSERT INTO outbox (order_id, event_type, payload) VALUES (%s, %s, %s)",
            (row["id"], "order.created.v1", Jsonb({
                "tenant": tenant, "amount_cents": amount_cents, "simulate_failure": simulate_failure,
            })),
        )
        return row["id"]


def find_order(conn, tenant, key):
    return conn.execute(
        """
        SELECT id, amount_cents, simulate_failure FROM orders
        WHERE tenant = %s AND idempotency_key = %s
        """,
        (tenant, key),
    ).fetchone()


def replay_order(existing, amount_cents, simulate_failure):
    if (existing["amount_cents"], existing["simulate_failure"]) != (amount_cents, simulate_failure):
        raise IdempotencyConflict
    return existing["id"]


def claim(conn, batch_size, lease_seconds):
    with conn.transaction():
        # A bounded sweep turns abandoned final attempts into dead letters.
        conn.execute(
            """
            WITH exhausted AS (
                SELECT id FROM outbox
                WHERE state = 'leased' AND lease_until <= statement_timestamp()
                    AND attempts = max_attempts
                ORDER BY lease_until, id LIMIT %s FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox AS e SET state = 'dead', lease_token = NULL, lease_until = NULL,
                last_error = 'final lease expired'
            FROM exhausted WHERE e.id = exhausted.id
            """,
            (batch_size,),
        )
        return conn.execute(
            """
            WITH expired AS (
                SELECT id, lease_until AS due_at FROM outbox
                WHERE state = 'leased' AND lease_until <= statement_timestamp()
                    AND attempts < max_attempts
                ORDER BY lease_until, id LIMIT %s FOR UPDATE SKIP LOCKED
            ), ready AS (
                SELECT id, available_at AS due_at FROM outbox
                WHERE state = 'ready' AND available_at <= statement_timestamp()
                ORDER BY available_at, id LIMIT %s FOR UPDATE SKIP LOCKED
            ), picked AS (
                SELECT id FROM (
                    SELECT * FROM expired UNION ALL SELECT * FROM ready
                ) AS candidates ORDER BY due_at, id LIMIT %s
            )
            UPDATE outbox AS e SET state = 'leased', attempts = attempts + 1,
                lease_token = gen_random_uuid(), lease_until = clock_timestamp() + %s * interval '1 second'
            FROM picked WHERE e.id = picked.id
            RETURNING e.id, e.order_id, e.event_type, e.payload, e.lease_token
            """,
            (batch_size, batch_size, batch_size, lease_seconds),
        ).fetchall()


def complete(conn, event):
    with conn.transaction():
        owned = conn.execute(
            """
            UPDATE outbox SET state = 'done', lease_token = NULL, lease_until = NULL,
                completed_at = clock_timestamp(), last_error = NULL
            WHERE id = %s AND state = 'leased' AND lease_token = %s AND lease_until > clock_timestamp()
            RETURNING order_id
            """,
            (event["id"], event["lease_token"]),
        ).fetchone()
        if owned is None:
            return False

        conn.execute(
            """
            INSERT INTO order_projection (order_id, tenant, amount_cents)
            VALUES (%s, %s, %s) ON CONFLICT (order_id) DO NOTHING
            """,
            (owned["order_id"], event["payload"]["tenant"], event["payload"]["amount_cents"]),
        )
        return True


def fail(conn, event, message):
    with conn.transaction():
        return conn.execute(
            """
            UPDATE outbox SET state = CASE WHEN attempts = max_attempts THEN 'dead' ELSE 'ready' END,
                lease_token = NULL, lease_until = NULL, last_error = %s,
                available_at = clock_timestamp() + LEAST(60, power(2, attempts - 1)) * interval '1 second'
            WHERE id = %s AND state = 'leased' AND lease_token = %s AND lease_until > clock_timestamp()
            RETURNING state
            """,
            (message[:300], event["id"], event["lease_token"]),
        ).fetchone()


def redrive(conn, event_id):
    with conn.transaction():
        return conn.execute(
            """
            UPDATE outbox SET state = 'ready', attempts = 0, last_error = NULL,
                available_at = clock_timestamp()
            WHERE id = %s AND state = 'dead'
            RETURNING id
            """,
            (event_id,),
        ).fetchone() is not None
