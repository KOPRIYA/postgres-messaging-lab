import os

from psycopg import connect
from psycopg.rows import dict_row


def database_url():
    return os.environ.get("DATABASE_URL", "postgresql://lab:lab@localhost:55432/lab")


def connection():
    return connect(database_url(), row_factory=dict_row, connect_timeout=5)
