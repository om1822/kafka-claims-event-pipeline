# Kafka Claims Event Pipeline

A Spring Boot 3 / Java 17 event pipeline for insurance claim events: a REST endpoint publishes events to **Kafka**, a consumer persists them to **Oracle** through **Hibernate (Spring Data JPA)**, and a **PL/SQL package** reconciles processed claims — with retries and a dead-letter topic for poison messages.

## What it does
- `POST /api/claims/events` publishes a claim event to Kafka (key = `claimId`, so events for one claim stay ordered per partition)
- `@KafkaListener` consumer writes events to Oracle **idempotently** (unique constraint + existence check — safe under Kafka's at-least-once delivery)
- Failed records retry twice, then land on `claims.events.DLQ` via `DeadLetterPublishingRecoverer`
- `POST /api/claims/reconcile` runs the PL/SQL procedure `SP_RECONCILE_CLAIMS`, which marks terminal claims (`APPROVED` / `DENIED` / `PAID`) as `RECONCILED`
- `GET /api/claims/stats` reports total / processed / reconciled counts

## Stack mapping
| Requirement | Where it lives |
|---|---|
| Kafka | `ClaimEventProducer.java`, `ClaimEventConsumer.java`, `KafkaConfig.java` (DLQ + retry), KRaft-mode broker in `docker-compose.yml` |
| Spring Boot | `pom.xml`, layered REST → producer/consumer → repository design |
| Hibernate | `ClaimEvent.java` JPA entity (`@Lob` payload, identity key), `ClaimEventRepository.java` |
| Oracle + PL/SQL | `sql/01_schema.sql`, `sql/02_plsql_reconcile.sql` (package, procedure, function) |
| RESTful APIs | `ClaimController.java` — publish, lookup, stats, reconcile endpoints |
| TOAD | SQL/PLSQL scripts are TOAD-ready: run as scripts (F5), verify with the commented checks (`FN_UNRECONCILED_COUNT`, status counts) |

## Run it
```bash
docker compose up -d          # Oracle XE (port 1522) + Kafka in KRaft mode (port 9092)
mvn spring-boot:run           # API on http://localhost:8081
```

```bash
curl -X POST localhost:8081/api/claims/events -H 'Content-Type: application/json' \
  -d '{"claimId":"CLM-1001","eventType":"APPROVED","payload":{"amount":4200}}'
curl localhost:8081/api/claims/CLM-1001
curl -X POST localhost:8081/api/claims/reconcile
curl localhost:8081/api/claims/stats
```

## Design notes
- **Idempotency first:** claim events can be redelivered; the consumer is written so a duplicate is a no-op, not a duplicate row.
- **Ordering where it matters:** partitioning by `claimId` keeps a claim's lifecycle in order without giving up throughput across claims.
- **Failure is a feature:** retry + DLQ means one bad message never stalls the pipeline, and the DLQ is inspectable instead of silent.
- **Database as the system of record:** Kafka moves events; Oracle + PL/SQL own reconciliation state, the pattern used in real claims operations.

Full Maven project source is in `kafka-claims-event-pipeline.zip`.

*Portfolio project by Om Lakhia — built to demonstrate production-style patterns for the Spring Boot / Kafka / Oracle stack.*
