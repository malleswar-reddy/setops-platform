# SetOps Platform

SetOps is a Java 21, Spring Boot, Kafka Streams and PostgreSQL sample platform for accepting and routing payment transaction events. Its detailed requirements and acceptance cases are in [`docs/COPILOT_PROMPT.md`](docs/COPILOT_PROMPT.md).

## Architecture

```mermaid
flowchart LR
    Client -->|POST /api/ingest| Ingest[Ingestion service :8081]
    Ingest -->|valid tok_ records| Raw[(payments.raw)]
    Raw --> Streams[Kafka Streams :8085]
    Streams -->|valid and matched| Processed[(payments.processed)]
    Streams -->|amount mismatch| Exception[(payments.exception)]
    Streams -->|invalid / malformed| DLQ[(payments.dlq)]
    Processed --> Payment[Payment service :8082]
    Exception --> Case[Case service :8083]
    Payment -->|business row + outbox in one transaction| DB[(PostgreSQL database: setops)]
    Case -->|case row + outbox in one transaction| DB
    Payment -->|scheduled outbox relay| Events[(notification.events)]
    Case -->|scheduled outbox relay| Events
    Events --> Notification[Notification service :8084]
    Notification -->|unique event_id| DB
```

### Modules and endpoints

| Module | Port | Purpose |
|---|---:|---|
| `common` | — | Shared transaction/event records, topic names, JSON mapping and outbox relay |
| `ingestion-service` | 8081 | `POST /api/ingest`; accepts a JSON array and publishes valid records |
| `stream-processor` | 8085 | Kafka Streams deduplication, validation and routing |
| `payment-service` | 8082 | Consumes processed payments; `GET /api/payments` |
| `case-service` | 8083 | Consumes amount mismatches; `GET /api/cases` |
| `notification-service` | 8084 | Consumes outbox events; `GET /api/notifications` |

All services expose `/actuator/health` for health checks. Kafka topics are `payments.raw`, `payments.processed`, `payments.exception`, `payments.dlq` and `notification.events`.

### Processing behavior

- Ingestion accepts records only when `cardToken` begins with `tok_`. Rejected token values must not be logged or published. The example data uses fake tokens.
- The stream processor drops repeated `transactionId` values using a state store with 24-hour retention.
- Records with non-positive amounts, unknown platforms, unsupported currencies or malformed JSON go to `payments.dlq` with a reason (`INVALID_AMOUNT`, `UNKNOWN_PLATFORM`, `INVALID_CURRENCY`, or `BAD_JSON`).
- Valid records with different `amount` and `settledAmount` go to `payments.exception` as `AMOUNT_MISMATCH`; other valid records go to `payments.processed`.
- Payment and case services commit the business row and outbox row together. The scheduled relay retries pending events until Kafka acknowledges them. Notifications are idempotent by `event_id`.
- Monetary values use `BigDecimal`; Kafka Streams is configured for `exactly_once_v2`.

## Run locally with the existing PostgreSQL database

The current Compose file starts Kafka and the five application containers. PostgreSQL is external to Compose: containers connect to the host's PostgreSQL at `host.docker.internal:5432`, database `setops`. This avoids starting another database on the host's occupied port 5432.

Prerequisites: JDK 21, Maven, Docker Desktop, and the existing PostgreSQL server reachable on port 5432. The database role must be able to create the service schemas/tables for Flyway migrations. On macOS, `host.docker.internal` resolves to the Docker host.

1. Copy `.env.example` to `.env` and set `DB_USER` and `DB_PASSWORD` to the credentials for the existing `setops` database. Keep `.env` local; never commit it.
2. Validate and start the stack:

   ```sh
   docker compose config -q
   docker compose up -d --build
   docker compose ps -a
   ```

   Wait for Kafka to be healthy, `kafka-init` to exit with code 0, and all five services to be running. Flyway creates the service schemas and tables on startup.

3. Run the unit, topology and integration tests. Maven does not automatically read `.env`, so export its values in the current shell first. Point the integration test at the existing `setops` database:

   ```sh
   set -a
   . ./.env
   set +a
   IT_DB_URL=jdbc:postgresql://localhost:5432/setops mvn clean verify
   ```

   The integration test cleans its own payment rows after each test. It mocks Kafka for the outbox scenarios; it does not use Testcontainers.

4. Run the end-to-end acceptance script against clean sample-data tables and the running stack:

   ```sh
   bash scripts/e2e-test.sh
   ```

   The script waits for health endpoints and polls the resulting counts. It posts the sample file twice and checks idempotency. Do not run it against tables containing unrelated application data: its expected counts are exact. `docker compose down` stops the app and Kafka containers without deleting the PostgreSQL database; avoid `docker compose down -v` unless you intentionally want to delete Compose volumes.

## Try the API

Submit the supplied fake-token sample data:

```sh
curl -s -X POST http://localhost:8081/api/ingest \
  -H 'Content-Type: application/json' \
  --data-binary @sample-data/transactions.json
```

Expected ingestion response:

```json
{"accepted":7,"rejected":1}
```

The seven accepted records include a duplicate transaction; the stream processor deduplicates it. After processing, inspect the service APIs:

```sh
curl -s http://localhost:8082/api/payments
curl -s http://localhost:8083/api/cases
curl -s http://localhost:8084/api/notifications
```

For a clean run of the supplied sample, expected counts are two payments, one mismatch case, three dead-letter records and three notifications. Reposting the sample must not increase those counts.

## Build and test results

Verified on this workspace with Java 21:

- `mvn clean test` — passed: 1 ingestion unit test and 7 Kafka topology tests.
- `mvn clean verify` — passed: all modules plus 3 payment-service integration tests, using the existing `setops` database.
- `bash scripts/e2e-test.sh` — passed against the rebuilt JPA Docker stack: all five health checks, initial sample processing, three DLQ records, and replay/idempotency checks.
- `docker compose config -q` — passed.

The persistence services use Spring Data JPA with Hibernate schema validation; Flyway remains the schema authority. The build specification also asks for Testcontainers, but the payment integration test uses the configured PostgreSQL database with Kafka mocked. Integration coverage currently focuses on payment-service; the end-to-end script covers the full event flow.

## Troubleshooting

- Check service state: `docker compose ps -a`.
- Inspect recent logs: `docker compose logs --tail=100 <service>`. Never share logs containing secrets or payment data.
- If a service cannot reach PostgreSQL, confirm the host server is listening on port 5432, that the supplied credentials work for database `setops`, and that the user can create schemas.
- If a service cannot reach Kafka, confirm `kafka` is healthy and `kafka-init` completed successfully. Containers use `kafka:19092`; host tools use `localhost:9092`.
- Ports 9092 and 8081–8085 must be available. The PostgreSQL server is expected to already own host port 5432.

## Scope

This phase is local development and testing. AWS deployment (MSK, Lambda, S3), IBM MQ, NMM, API Gateway, UI and authentication are out of scope. See the [build specification](docs/COPILOT_PROMPT.md) and [architecture plan](docs/SetOps%20Architecture%20Plan%20-%20Build%20plan.csv).
