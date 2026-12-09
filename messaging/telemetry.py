def delivery_slo(conn, window_minutes, deadline_ms, tenant=None):
    return conn.execute(
        """
        WITH bounds AS (
            SELECT statement_timestamp() - %s * interval '1 millisecond' AS cutoff,
                   %s * interval '1 minute' AS width,
                   %s * interval '1 millisecond' AS deadline
        )
        SELECT count(*) AS eligible,
               count(*) FILTER (
                   WHERE e.state = 'done' AND p.order_id IS NOT NULL
                     AND e.completed_at <= e.created_at + b.deadline
               ) AS on_time,
               count(*) FILTER (WHERE e.state IN ('ready', 'leased')) AS still_pending,
               count(*) FILTER (WHERE e.state = 'dead') AS dead
        FROM bounds b JOIN outbox e ON e.created_at >= b.cutoff - b.width
                                    AND e.created_at < b.cutoff
        JOIN orders o ON o.id = e.order_id
        LEFT JOIN order_projection p ON p.order_id = e.order_id
        WHERE (%s::text IS NULL OR o.tenant = %s)
        """,
        (deadline_ms, window_minutes, deadline_ms, tenant, tenant),
    ).fetchone()


def queue_metrics(conn):
    live = conn.execute(
        """
        SELECT
            count(*) FILTER (WHERE state = 'ready' AND available_at <= statement_timestamp()) AS ready,
            count(*) FILTER (WHERE state = 'leased' AND lease_until <= statement_timestamp()) AS expired,
            coalesce(extract(epoch FROM statement_timestamp() - min(created_at)), 0) AS age
        FROM outbox WHERE state IN ('ready', 'leased')
        """
    ).fetchone()
    slo = delivery_slo(conn, window_minutes=10, deadline_ms=1000)
    samples = (
        ("messaging_due_events", "Ready events due for a claim.", live["ready"]),
        ("messaging_expired_leases", "Leases eligible for recovery.", live["expired"]),
        ("messaging_oldest_pending_seconds", "Age of the oldest pending event.", live["age"]),
        ("messaging_delivery_eligible_events", "Mature events in the ten-minute cohort.", slo["eligible"]),
        ("messaging_delivery_on_time_events", "Cohort events projected within one second.", slo["on_time"]),
        ("messaging_delivery_dead_events", "Cohort events currently dead-lettered.", slo["dead"]),
    )
    return "".join(f"# HELP {name} {help_text}\n# TYPE {name} gauge\n{name} {value}\n"
                   for name, help_text, value in samples)
