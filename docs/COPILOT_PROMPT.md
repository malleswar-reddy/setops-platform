# Prompt: build the SetOps platform end to end

You are a senior Java engineer. Create a new workspace named `setops-platform` and build everything below. Work phase by
phase. After each phase, run its check, show me the real output, and fix failures before moving on. Never report a test
as passed unless you ran it. Do not disable or delete tests to get a green build.

## 1. Stack

- Java 21, Maven multi-module, Spring Boot 4.1.3 (let it manage dependency versions)
- Spring Boot 4 starters: `spring-boot-starter-webmvc`, `-kafka`, `-data-jpa`, `-flyway`, `-actuator`; plus
  `flyway-database-postgresql`, `kafka-streams`
- Tests: JUnit 5, `TopologyTestDriver`, Testcontainers (Kafka, PostgreSQL)
- Docker Compose: `apache/kafka:4.3.1` (KRaft), `postgres:17-alpine`

## 2. Workspace

```
setops-platform/
  pom.xml  Dockerfile  docker-compose.yml  .env.example  .gitignore  .dockerignore  README.md
  common/                event records and validation
  ingestion-service/     8081  POST /api/ingest; FileIngestHandler (plain Java, Lambda-ready)
  stream-processor/      8085  Kafka Streams topology
  payment-service/       8082  GET /api/payments ; outbox
  case-service/          8083  GET /api/cases ; outbox
  notification-service/  8084  GET /api/notifications
  sample-data/transactions.json
  scripts/e2e-test.sh
```

## 3. Flow and rules

1. Ingestion reads a JSON array. Any record whose `cardToken` does not start with `tok_` is rejected and never published
   or logged. Valid ones go to `payments.raw`, key = `transactionId`.
2. Stream processor:
    - Drops a repeated `transactionId` (state store, 24 h retention).
    - Sends to `payments.dlq` with a reason: `INVALID_AMOUNT` (amount <= 0), `UNKNOWN_PLATFORM` (not NORTH, SOUTH,
      MEMPHIS), `INVALID_CURRENCY` (not INR, USD), `BAD_JSON`.
    - If `amount` differs from `settledAmount`: `payments.exception` with `AMOUNT_MISMATCH`.
    - Otherwise: `payments.processed`.
    - Use `processing.guarantee=exactly_once_v2`, with replication settings that work on one broker.
3. Payment and case services save the record and an outbox row in one DB transaction. A scheduled relay publishes the
   outbox to `notification.events`.
4. Notification service saves each event once (unique `event_id`) and logs it.
5. Use `BigDecimal` for money. Each service has its own DB schema and Flyway migrations.

## 4. docker-compose.yml (use as written)

```yaml
x-app: &app
  restart: on-failure
  depends_on:
    kafka-init: { condition: service_completed_successfully }
    postgres: { condition: service_healthy }
  environment:
    SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:19092
    SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/setops
    SPRING_DATASOURCE_USERNAME: ${DB_USER}
    SPRING_DATASOURCE_PASSWORD: ${DB_PASSWORD}

services:
  kafka:
    image: apache/kafka:4.3.1
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:19092,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list"]
      interval: 10s
      timeout: 10s
      retries: 10

  kafka-init:
    image: apache/kafka:4.3.1
    depends_on:
      kafka: { condition: service_healthy }
    entrypoint: ["/bin/bash", "-c"]
    command:
      - |
        set -e
        for t in payments.raw payments.processed payments.exception payments.dlq notification.events; do
          /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic $$t --partitions 3 --replication-factor 1
        done

  postgres:
    image: postgres:17-alpine
    ports: ["5432:5432"]
    environment:
      POSTGRES_DB: setops
      POSTGRES_USER: ${DB_USER}
      POSTGRES_PASSWORD: ${DB_PASSWORD}
    volumes: ["pgdata:/var/lib/postgresql/data"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $$POSTGRES_USER -d setops"]
      interval: 5s
      retries: 10

  ingestion-service:
    <<: *app
    build: { context: ., args: { MODULE: ingestion-service } }
    ports: ["8081:8081"]
  stream-processor:
    <<: *app
    build: { context: ., args: { MODULE: stream-processor } }
    ports: ["8085:8085"]
  payment-service:
    <<: *app
    build: { context: ., args: { MODULE: payment-service } }
    ports: ["8082:8082"]
  case-service:
    <<: *app
    build: { context: ., args: { MODULE: case-service } }
    ports: ["8083:8083"]
  notification-service:
    <<: *app
    build: { context: ., args: { MODULE: notification-service } }
    ports: ["8084:8084"]

volumes:
  pgdata:
```

`.env.example` (copy to `.env`; never commit `.env`):

```
DB_USER=setops
DB_PASSWORD=change-me-local
```

`Dockerfile`:

```dockerfile
FROM maven:3.9-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /src
COPY . .
RUN mvn -B -pl ${MODULE} -am package -DskipTests

FROM eclipse-temurin:21-jre-alpine
ARG MODULE
RUN adduser -D app
USER app
COPY --from=build /src/${MODULE}/target/${MODULE}-*.jar /app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
```

## 5. sample-data/transactions.json

Card values are fake test data.

```json
[
 {"transactionId":"TXN1001","platform":"NORTH","amount":100.00,"settledAmount":100.00,"currency":"INR","cardToken":"tok_a1"},
 {"transactionId":"TXN1002","platform":"SOUTH","amount":250.50,"settledAmount":250.50,"currency":"USD","cardToken":"tok_b2"},
 {"transactionId":"TXN1003","platform":"MEMPHIS","amount":75.00,"settledAmount":70.00,"currency":"USD","cardToken":"tok_c3"},
 {"transactionId":"TXN1001","platform":"NORTH","amount":100.00,"settledAmount":100.00,"currency":"INR","cardToken":"tok_a1"},
 {"transactionId":"TXN1004","platform":"NORTH","amount":-10.00,"settledAmount":-10.00,"currency":"INR","cardToken":"tok_d4"},
 {"transactionId":"TXN1005","platform":"EAST","amount":20.00,"settledAmount":20.00,"currency":"INR","cardToken":"tok_e5"},
 {"transactionId":"TXN1006","platform":"SOUTH","amount":30.00,"settledAmount":30.00,"currency":"XXX","cardToken":"tok_f6"},
 {"transactionId":"TXN1007","platform":"SOUTH","amount":40.00,"settledAmount":40.00,"currency":"INR","cardToken":"4111111111111111"}
]
```

## 6. Test cases

| ID  | Type        | Scenario                              | Expected                                                            |
|-----|-------------|---------------------------------------|---------------------------------------------------------------------|
| T01 | Unit        | TXN1001, TXN1002                      | processed                                                           |
| T02 | Unit        | TXN1003                               | exception, AMOUNT_MISMATCH                                          |
| T03 | Unit        | TXN1001 sent twice                    | one output                                                          |
| T04 | Unit        | TXN1004                               | dlq, INVALID_AMOUNT                                                 |
| T05 | Unit        | TXN1005                               | dlq, UNKNOWN_PLATFORM                                               |
| T06 | Unit        | TXN1006                               | dlq, INVALID_CURRENCY                                               |
| T07 | Unit        | broken JSON                           | dlq, BAD_JSON; app keeps running                                    |
| T08 | Unit        | TXN1007                               | rejected; number absent from topics and logs                        |
| T09 | Integration | same processed event consumed twice   | one payment row, one outbox row                                     |
| T10 | Integration | outbox insert fails                   | payment insert rolls back                                           |
| T11 | Integration | Kafka publish fails                   | outbox row stays pending, then retries                              |
| T12 | E2E         | post the sample file to a clean stack | accepted 7, rejected 1; payments 2; cases 1; dlq 3; notifications 3 |
| T13 | E2E         | post the same file again              | no new payments, cases, dlq records or notifications                |

`scripts/e2e-test.sh` must wait for all health endpoints, post the file, poll (60 s timeout) instead of fixed sleeps,
assert T12 and T13, and exit non-zero on any failure.

## 7. Phases

1. Skeleton, compose, Dockerfile. Check: `docker compose config`, then `docker compose up -d kafka kafka-init postgres`
2. common, ingestion, stream processor, T01-T08. Check: `mvn clean test`
3. Payment, case, notification services, T09-T11 (run them in `mvn verify`). Check: `mvn clean verify`
4. Full stack and E2E:

```bash
cp .env.example .env
docker compose down -v
docker compose up -d --build
docker compose ps
bash scripts/e2e-test.sh
curl -X POST localhost:8081/api/ingest -H "Content-Type: application/json" -d @sample-data/transactions.json
curl localhost:8082/api/payments
curl localhost:8083/api/cases
curl localhost:8084/api/notifications
docker compose logs -f stream-processor
```

5. README with architecture diagram, run steps, test steps and troubleshooting.

## 8. Push

Only after `mvn clean verify` and the E2E script both pass:

- Check that `.env`, `target/` and secrets are not staged.
- Ask me for the Git repository URL; do not invent one.
- `git init`, commit, `git branch -M main`, `git remote add origin <URL>`, `git push -u origin main`. No force push.
- Push Docker images only if I give you a registry name.

## Out of scope for now

AWS deployment (MSK, Lambda, S3), IBM MQ, NMM, API Gateway, UI and authentication. Do not create cloud resources.
