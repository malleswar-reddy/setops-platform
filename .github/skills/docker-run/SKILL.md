---
name: docker-run
description: Build, start and troubleshoot the SetOps Docker Compose stack. Use for Docker or Compose work.
---

# Run the stack

1. If .env is missing, copy .env.example to .env.
2. `docker compose config -q`
3. `docker compose up -d --build`
4. `docker compose ps -a` (kafka-init must show exit code 0)

# If something fails

- Read `docker compose logs --tail=100 <service>` before changing code.
- Inside containers Kafka is `kafka:19092`; from the laptop it is `localhost:9092`.
- Check that ports 5432, 9092 and 8081-8085 are free.
- `docker compose down -v` deletes local data. Ask first.
