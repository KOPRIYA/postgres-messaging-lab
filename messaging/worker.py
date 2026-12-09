import logging
import math
import os
import signal
from threading import Event

from psycopg import OperationalError

from messaging.db import connection
from messaging.events import rejection_reason
from messaging.store import claim, complete, fail

LOG = logging.getLogger(__name__)


def run():
    batch_size = int(os.environ.get("BATCH_SIZE", "16"))
    lease = float(os.environ.get("LEASE_SECONDS", "15"))
    poll = float(os.environ.get("POLL_SECONDS", "0.1"))
    delay = float(os.environ.get("PROCESSING_DELAY", "0"))
    if (
        not 1 <= batch_size <= 1000
        or not all(map(math.isfinite, (lease, poll, delay)))
        or poll <= 0 or delay < 0 or lease <= batch_size * delay
    ):
        raise ValueError("Set a positive poll and lease, a batch of 1–1000, and a delay budget below the lease")

    stopping = Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    LOG.info("worker started batch=%s lease=%s poll=%s delay=%s", batch_size, lease, poll, delay)
    while not stopping.is_set():
        try:
            with connection() as conn:
                while not stopping.is_set():
                    events = claim(conn, batch_size, lease)
                    if not events:
                        stopping.wait(poll)
                    for event in events:
                        if stopping.wait(delay):
                            break
                        reason = rejection_reason(event)
                        if reason is not None:
                            result = fail(conn, event, reason)
                            LOG.warning("event_id=%s result=%s", event["id"], result or "lease lost")
                        elif not complete(conn, event):
                            LOG.warning("event_id=%s lease lost", event["id"])
        except OperationalError:
            LOG.exception("database connection interrupted; reconnecting")
            stopping.wait(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run()
