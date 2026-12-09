# PostgreSQL Messaging Lab

Build and operate an asynchronous order pipeline using Python, FastAPI, and PostgreSQL 17. Multiple worker processes compete for durable events in PostgreSQL. The lab starts with an architecture you can run on a laptop, then gives you experiments for finding where the design stops scaling.

```mermaid
flowchart LR
    Client["Order client"] --> API["FastAPI"]
    API -->|"One commit"| DB["PostgreSQL orders and outbox"]
    DB -->|"Claim a batch"| Workers["Worker replicas"]
    Workers -->|"One commit"| Projection["PostgreSQL projection and acknowledgement"]
```

The projection and outbox live in the same database. The workers consume the outbox directly as a work queue. See [ADR 001](docs/adr-001-postgres-queue.md) for the transaction boundaries, failure semantics, and conditions for adding a broker.

## Architecture review

| Review area | Evidence in this repository |
| --- | --- |
| API and tenant boundary | Typed OpenAPI contracts, tenant-scoped idempotency, bearer-authenticated tenant isolation, and an optional per-tenant pending limit enforced across API replicas |
| Failure recovery | Worker-process kill drill, fenced leases, dead-letter handling, atomic projection and acknowledgement, and a reconciliation command to check durable outcomes |
| Capacity and reliability | Fixed-rate and closed-loop benchmarks, Prometheus queue and SLO gauges, fan-out and hot-key experiments, and an [operations runbook](docs/operations.md) |
| Cloud deployment and governance | [Kubernetes workloads](deploy/kubernetes/workloads.yaml), separate database grants, CI verification, and [capacity and recovery decisions](docs/adr-002-capacity-and-recovery.md) |

## Run it

Prerequisites are Docker with the Compose plugin and a shell. The API listens on loopback port 8002 and PostgreSQL on 55432. Override them with `API_PORT` and `PG_PORT` if needed.

```bash
docker compose up -d --build --scale worker=2
curl --retry 10 --retry-all-errors --retry-delay 1 --fail http://127.0.0.1:8002/readyz

curl -fsS http://127.0.0.1:8002/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: first-order' \
  -d '{"tenant":"acme","amount_cents":1200}'
```

Copy the returned ID into `curl -fsS http://127.0.0.1:8002/orders/<order_id>`. The expected terminal state is `done`, with `projected: true`. Repeat the same POST and compare IDs. Change the amount while keeping the same key and expect HTTP 409. Open [Swagger UI](http://127.0.0.1:8002/docs) to explore the API.

```bash
docker compose run --rm tools python -m scripts.queue stats
docker compose run --rm tools python -m pytest -q
docker compose run --rm tools python -m scripts.benchmark --orders 1000 --clients 16
docker compose run --rm tools python -m scripts.benchmark --orders 500 --clients 16 --rate 50
docker compose run --rm tools python -m scripts.queue reconcile
docker compose run --rm tools python -m scripts.hot_key --clients 8 --stripes 16
docker compose run --rm tools python -m scripts.queue slo --window-minutes 10 --deadline-ms 1000
docker compose run --rm tools python -m scripts.fanout --events 1000 --batch-size 32
```

The benchmark reports HTTP outcomes, accepted-request latency, end-to-end projection throughput, p95 event age, and arrivals the load generator itself dropped. It exits with a nonzero status when any requested order fails to reach projection. Use the [overload drill](docs/labs.md#test-tenant-overload) to verify how the system handles HTTP 429 and recovers after workers resume.

Use `docker compose down` to stop the stack while keeping data. For direct Python development, install `requirements-dev.txt` in a virtual environment, start PostgreSQL, and run `python -m messaging.migrate`. Set `DATABASE_URL` to override the local default. Database integration tests require `TEST_DATABASE_URL` and permission to create disposable schemas.

## An eight-session learning path

| Session | Build or run | Evidence to capture |
| --- | --- | --- |
| 1 · 40 min | Trace the order and outbox commit, then replay the same API request | One order, one event, one projection |
| 2 · 45 min | Run competing consumers and kill a worker after it claims a row | Lease expiry, higher attempt count, eventual projection |
| 3 · 35 min | Create a poison event and redrive it after diagnosis | Retry timings and dead-letter behavior |
| 4 · 55 min | Vary worker count, batch size, and HTTP concurrency | Throughput, latency, backlog, and the saturation point |
| 5 · 50 min | Inspect the claim plan, WAL, dead tuples, and hot counter contention | Query plans, WAL deltas, and a stripe comparison |
| 6 · 45 min | Run independent subscriber groups and recover a rolled-back billing batch | Per-group receipts, acknowledgement counts, and write amplification |
| 7 · 45 min | Rehearse expand, backfill, validate, and contract during conflicting traffic | A lock timeout, mixed-version compatibility, and a validation query |
| 8 · 45 min | Use an SLO and failure evidence to choose the next architecture | An ADR covering ordering, broker adoption, and recovery from primary failure |

Start with [the lab guide](docs/labs.md). The capstone deliverable is your own benchmark and failure report, with observations you can defend in an architecture interview.

GitHub Actions runs the PostgreSQL integration suite, the fan-out drill, both benchmark modes through separate API and worker processes, and the reconciliation check. The workflow retains the JSON reports as run artifacts. Treat these shared-runner measurements as smoke evidence. Use three controlled repeats to establish a capacity baseline.
