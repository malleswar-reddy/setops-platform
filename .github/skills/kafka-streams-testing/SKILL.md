---
name: kafka-streams-testing
description: Write and run tests for the SetOps Kafka Streams topology and services. Use when adding or fixing tests.
---

# Testing

- Topology rules: TopologyTestDriver, no running broker.
- Database and Kafka behaviour: Testcontainers, run by `mvn verify`.
- Name tests with the IDs T01-T13 from COPILOT_PROMPT.md.
- Use sample-data/transactions.json and fake card values only.
- Run `mvn clean verify`, then `bash scripts/e2e-test.sh` on a running stack.
- Fix the cause of a failure; do not delete or disable the test.
- Report tests run, passed and failed, from the real output.
