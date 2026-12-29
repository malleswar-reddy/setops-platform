# SetOps interview preparation

Dec 29, 2026 · @kota

Explain the flow first, then the design choices and their trade-offs. That is what a senior interview tests.

## Data flow in depth

The sample file contains `TXN1001` twice. Follow the first copy through the system, then explain why the second copy is dropped. This is the end-to-end flow in the built and tested project.

```mermaid
flowchart LR
    Client[POST /api/ingest] --> Ingest[Ingestion: check transaction ID and token]
    Ingest -->|accepted; key = transactionId| Raw[(payments.raw<br/>3 partitions)]
    Ingest -->|missing ID or token is not tok_| Reject[Reject before Kafka]
    Raw --> Streams[Kafka Streams<br/>payment-stream-processor]
    Streams -->|first valid TXN1001| Processed[(payments.processed)]
    Streams -->|same ID seen within 24 hours| Duplicate[Drop duplicate]
    Streams -->|amount differs from settled amount| Exceptions[(payments.exception)]
    Streams -->|invalid data or malformed JSON| DLQ[(payments.dlq)]
    Processed -->|consumer group: payment-service| Payment[Payment Service]
    Payment -->|one PostgreSQL transaction| PaymentRows[(payment row + PAY-TXN1001 outbox row)]
    PaymentRows --> PaymentRelay[Outbox relay]
    PaymentRelay -->|key = PAY-TXN1001| Events[(notification.events)]
    Exceptions -->|consumer group: case-service| CaseSvc[Case Service]
    CaseSvc -->|one PostgreSQL transaction| CaseRows[(case row + CASE-TXN1003 outbox row)]
    CaseRows --> CaseRelay[Outbox relay]
    CaseRelay -->|key = CASE-TXN1003| Events
    Events -->|consumer group: notification-service| Notify[Notification Service]
    Notify -->|insert once by event_id| Notifications[(notifications row in PostgreSQL)]
```

1. **Ingestion:** `POST /api/ingest` accepts a JSON array. Records without a transaction ID or a `tok_` token are rejected before publishing; the raw card number is never sent to Kafka. For accepted records, the key is the `transactionId`, and ingestion waits for Kafka's acknowledgement.
2. **Topic, key and partition:** `TXN1001` is published to `payments.raw`. Kafka hashes its key to one of that topic's three partitions. Both copies of `TXN1001` have the same key, so they go to the same partition and retain their relative order.
3. **Streams and offsets:** the `payment-stream-processor` application reads the raw topic and checks its persistent seen-ID state store (24-hour retention, restored from a changelog topic). It validates the first copy and writes it to `payments.processed`; the second copy is dropped. An amount mismatch such as `TXN1003` goes to `payments.exception`; invalid amounts, platforms or currencies and malformed JSON go to `payments.dlq`.
4. **Kafka exactly-once boundary:** with `exactly_once_v2`, Kafka Streams commits its output records, state-store changelog updates and consumed input offsets in a Kafka transaction. This guarantee does not include PostgreSQL.
5. **Payment persistence:** the `payment-service` consumer group reads `payments.processed`. The service inserts the payment and a `PAY-TXN1001` outbox event in one PostgreSQL transaction. A unique transaction ID makes a redelivered payment harmless. The separate `case-service` group handles exceptions in the same pattern, writing a case row and a `CASE-TXN1003` outbox event atomically.
6. **Outbox relay:** each relay polls pending rows, publishes to `notification.events` using the event ID as the Kafka key, waits for the broker acknowledgement, then marks the row sent. If it crashes after publishing but before marking the row, it can publish that event again.
7. **Notification:** the `notification-service` consumer group stores each notification once by unique `event_id`; duplicates are ignored. It logs the notification but does not send real email or MQ.

**Offsets, groups and replication:** Kafka tracks offsets per consumer group and partition; consumers within a group share the partitions, while different groups each get their own progress. Here the service group IDs are `payment-service`, `case-service` and `notification-service`; the Streams application ID is `payment-stream-processor`. The local Compose topics have three partitions and replication factor 1, so this setup demonstrates partitioning but has no broker-replica fault tolerance. `acks=all` cannot provide redundancy when there is only one replica.

> **Interview takeaway:** exactly-once applies inside Kafka Streams. The database and notification boundaries can see redelivery, so the application uses unique transaction/event IDs and idempotent inserts to make repeats safe.

### When something fails

| Failure | What happens |
| --- | --- |
| Kafka down during ingestion | The request fails; the client sends the file again and duplicates are dropped |
| Stream app crashes | The uncommitted work is rolled back and processed again |
| Database down | The consumer retries every 2 seconds without limit |
| Kafka down during relay | The outbox row stays pending |
| One message always fails in a consumer | Its partition is blocked; this needs a retry topic and dead-letter handling |

## Flow-level questions

**1. Why Kafka and not REST between services?**\
Producers and consumers can fail and scale separately, and events can be replayed. The cost is eventual consistency and harder tracing.

**2. How do you choose the partition key?**\
By what must stay in order. Here it is `transactionId`. Merchant or account ID would give wider ordering but risks hot partitions.

**3. At-least-once or exactly-once?**\
Exactly-once inside Kafka Streams. At-least-once from there to the database and notifications, made safe with unique keys.

**4. Why an outbox? Why not save and then publish?**\
That is a dual write: one can succeed and the other fail. The outbox commits both facts together.

**5. What if two relay instances run?**\
Both can send the same row. Consumers cope, but I would add `FOR UPDATE SKIP LOCKED` or use Debezium change capture.

**6. What happens during a consumer rebalance?**\
Partitions move and uncommitted records are read again. Cooperative rebalancing and standby replicas reduce the pause.

**7. Consumer lag is growing. What do you do?**\
Find the slow step first: database, processing or a hot partition. Then tune batches or add consumers, up to the partition count.

**8. Can you add partitions later?**\
Yes, but keys map to different partitions, which affects ordering and local state. Plan the count early.

**9. How do you replay the dead-letter topic?**\
Fix the cause, then republish through a controlled tool with audit. In this code a corrected record with the same ID is dropped for 24 hours. Mark only valid IDs as seen.

**10. How do you change the message format safely?**\
Use a schema registry with compatibility rules. Add optional fields; do not rename or remove them. This project uses plain JSON today.

## Project and architect-level questions

**1. Explain your project.** Use four parts: business problem, flow, your own role, and one hard decision with its trade-off.

**2. How would you handle 10 times the volume?**\
Ask for peak messages per second and latency first. Then size partitions, stream threads, consumers and database writes. Load test before claiming numbers.

**3. How do you secure card data?**\
Tokenize early, encrypt in transit and at rest, limit topic access, keep card numbers out of logs, and audit access. The demo has no authentication or encryption yet.

**4. How do you monitor it?**\
Consumer lag, dead-letter count, oldest unsent outbox row, error rate, latency and reconciliation totals. Trace with a correlation ID.

**5. How do you know no payment was lost?**\
Reconcile counts and amounts: received = processed + exception + dead-letter + duplicates + rejected.

**6. How would you deploy on AWS?**\
MSK for Kafka, ECS or EKS for services, S3 and Lambda for file intake, a managed PostgreSQL database, and a secrets manager. This is a plan, not built.

**7. How do you release without downtime?**\
Rolling deployment, backward-compatible database and message changes, and a tested rollback. A Streams topology change may need a state plan.

**8. How would you migrate from the mainframe and IBM MQ?**\
Move one flow at a time. Run old and new in parallel, compare results, then switch.

**9. What would you do differently?**\
Add retry topics, a schema registry, authentication and tracing, and fix the duplicate rule for corrected records.

### Leadership questions

Prepare one true story for each. Say the situation, what you did and the result.

- A production incident you led
- A design disagreement in your team
- A decision you got wrong and how you fixed it
- How you mentored a developer
- How you handled a deadline against quality

## Preparation plan

Practise aloud; reading is not enough.

- [ ] Draw the flow from memory in 3 minutes
- [ ] Give a 30-second and a 2-minute explanation
- [ ] Explain duplicates, outbox and ordering with one example each
- [ ] Run the project and break Kafka and the database to see what happens
- [ ] Write your five leadership stories
- [ ] Do one mock interview

Be clear about what you built at work and what is a practice project.
