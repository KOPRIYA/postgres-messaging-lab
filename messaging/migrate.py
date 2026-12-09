from pathlib import Path

from messaging.db import connection

MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"


def migrate(conn):
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(28310571)")
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY)")
        applied = {row["name"] for row in conn.execute("SELECT name FROM schema_migrations")}
        for migration in sorted(MIGRATIONS.glob("*.sql")):
            if migration.name in applied:
                continue
            conn.execute(migration.read_text(), prepare=False)
            conn.execute("INSERT INTO schema_migrations VALUES (%s)", (migration.name,))


if __name__ == "__main__":
    with connection() as conn:
        migrate(conn)
