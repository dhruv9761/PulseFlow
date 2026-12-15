# PulseFlow: Distributed Workflow & Event Processing Platform

An event-driven backend for submitting, executing and tracking asynchronous jobs.
Built with **Java 17, Spring Boot 3, Apache Kafka, MySQL and Redis**.

## Why it exists
Long-running or failure-prone work should not block an HTTP request. PulseFlow accepts a job,
returns immediately (`202 Accepted`), processes it in the background through Kafka, and lets clients track status.

## Architecture

```
Client --POST /api/jobs--> REST API --save PENDING--> MySQL
                              |                          ^
                              +--publish job id--> Kafka topic: pulseflow.jobs
                                                         |
                                           Worker (consumer group, 3 threads)
                                                         |
                          success -> COMPLETED      failure -> RETRYING (exponential backoff)
                                                         |
                          Scheduler re-publishes due retries      attempts exhausted -> DEAD
                                                                  + Kafka topic pulseflow.jobs.dlq
Redis: idempotency-key cache + job status cache (best effort; MySQL is the source of truth)
```

### Reliability features
| Concern | How it is handled |
|---|---|
| Duplicate submissions | `Idempotency-Key` header. Redis fast path, MySQL unique constraint as the final guard |
| At-least-once delivery | Worker skips jobs already in a terminal state, so re-delivery is harmless |
| Concurrent workers | Optimistic locking (`@Version`) on the job row |
| Transient failures | Retries with exponential backoff (2s, 4s, 8s ... capped at 60s), non-blocking via a scheduler |
| Permanent failures | After `maxAttempts` the job becomes `DEAD` and is sent to a dead-letter topic |
| Kafka down at submit time | Scheduler re-publishes `PENDING` jobs that were never picked up |
| Redis down | Redis is only a cache; the app keeps working off MySQL |

## Run it
Requirements: JDK 17+, Maven 3.9+, Docker.

```bash
docker compose up -d        # MySQL, Redis, Kafka (KRaft mode)
mvn test                    # unit tests, no infrastructure needed
mvn spring-boot:run         # API on http://localhost:8080
```

## Try it
```bash
# 1. Submit a job
curl -i -X POST localhost:8080/api/jobs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' -d '{"type":"SUM","payload":"1,2,3.5"}'

# 2. Same key again -> 200 and the SAME job id (no duplicate)
curl -i -X POST localhost:8080/api/jobs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' -d '{"type":"SUM","payload":"1,2,3.5"}'

# 3. Check it
curl localhost:8080/api/jobs/<id>
curl localhost:8080/api/jobs/<id>/status

# 4. Watch retries: fails twice, succeeds on attempt 3
curl -X POST localhost:8080/api/jobs -H 'Content-Type: application/json' -d '{"type":"FLAKY","maxAttempts":5}'

# 5. Watch a job die: goes RETRYING -> DEAD and lands in the DLQ topic
curl -X POST localhost:8080/api/jobs -H 'Content-Type: application/json' -d '{"type":"ALWAYS_FAIL","maxAttempts":3}'

# 6. Overview
curl localhost:8080/api/jobs/stats
curl 'localhost:8080/api/jobs?status=DEAD'
```

## API
| Method | Path | Description |
|---|---|---|
| POST | `/api/jobs` | Submit a job (`type`, `payload`, optional `maxAttempts` 1-10). Header `Idempotency-Key` optional |
| GET | `/api/jobs/{id}` | Full job details |
| GET | `/api/jobs/{id}/status` | Status only (Redis-cached) |
| GET | `/api/jobs?status=&size=` | List jobs |
| GET | `/api/jobs/stats` | Count of jobs per status |

Built-in job types: `ECHO`, `SUM`, `FLAKY`, `ALWAYS_FAIL`. Add your own by implementing `JobHandler` and annotating it with `@Component`.

## Project layout
```
domain/     Job entity, JobStatus
repo/       Spring Data repository
service/    JobService (submit/idempotency), JobProcessor (execute/retry/DLQ), JobScheduler, RetryPolicy, Redis helpers
messaging/  Kafka listener
handler/    JobHandler plugins + registry
web/        REST controller + error handling
```

## Roadmap
- [ ] Recover jobs stuck in `RUNNING` after a worker crash (heartbeat / lease timeout)
- [ ] Transactional outbox instead of the "re-publish stuck PENDING" scheduler
- [ ] Integration tests with Testcontainers (MySQL + Kafka + Redis)
- [ ] Micrometer metrics + Grafana dashboard
- [ ] Job priorities and scheduled (delayed) jobs
- [ ] Dockerfile for the app itself
