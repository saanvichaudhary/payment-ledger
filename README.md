# Exactly-Once Payment Ledger

A double-entry ledger service that keeps balances correct under concurrent requests, client retries and application crashes.

**Stack:** Java, Spring Boot, PostgreSQL, Apache Kafka, Docker

## Highlights

- **Idempotent transfers:** a retried request is applied only once.
- **Double-entry accounting:** every transfer records one debit and one matching credit.
- **Deadlock-safe locking:** account rows are always locked in ascending ID order.
- **Transactional outbox:** each event is saved in the same transaction as its transfer, then published to Kafka at least once.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|REST + Idempotency-Key| A[Spring Boot API]
    A -->|one transaction| P[(PostgreSQL<br/>accounts, entries, outbox)]
    P --> O[Outbox publisher]
    O -->|at least once| K[[Kafka: transfers]]
```

## Run it

Requires Java 21+, Maven and Docker.

```bash
docker compose up -d
mvn spring-boot:run
```

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/accounts` | Create an account |
| GET | `/accounts/{id}` | Get a balance |
| POST | `/transfers` | Transfer money (needs an `Idempotency-Key` header) |
| GET | `/accounts/{id}/statement` | List entries, paginated with `before` and `limit` |

Amounts are integers in minor units (paise).

```bash
curl -X POST localhost:8080/accounts -H 'Content-Type: application/json' \
  -d '{"owner":"asha","openingBalance":1000}'
curl -X POST localhost:8080/accounts -H 'Content-Type: application/json' \
  -d '{"owner":"ravi","openingBalance":0}'

# use the account ids returned above
curl -X POST localhost:8080/transfers -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-1' -d '{"from":1,"to":2,"amount":250}'
```

Errors: `400` invalid request, `404` unknown account, `409` key reused with a different request, `422` insufficient funds.

## Testing

```bash
mvn test     # concurrency tests
mvn verify   # also runs the crash-recovery and load tests
```

- **Concurrency:** opposing transfers, overdraft races and duplicate keys.
- **Crash recovery:** 3,000 transfers are sent, the app is killed mid-run, then every request is retried. Each transfer was applied exactly once and the outbox drained in all 7 runs (5 before the optimisation below, 2 after).

## Performance

64 HTTP clients, 1,000 accounts, 30-second runs. The app, PostgreSQL, Kafka and load generator shared one 2-core machine.

| Version | Runs | Transfers/s | p95 | p99 |
|---|---|---|---|---|
| Before | 4 | 300–330 | 418–468 ms | 596–642 ms |
| After | 3 | 440–455 | 310–324 ms | 411–475 ms |

Profiling showed requests waiting for database connections. Combining the balance updates, ledger entries and outbox insert into one SQL statement cut round trips per transfer from 7 to 3. These figures compare two versions of the code and are not a production capacity estimate.

## Known limitations

- The outbox publisher sends at most 100 events every 200 ms. Under load, 5,800–6,900 events queued and took 12–15 seconds to drain.
- No authentication.
- Account creation is not idempotent and is serialised on a single system account.
