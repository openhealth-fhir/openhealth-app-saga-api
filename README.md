# OpenHealth Saga API

Spring Boot MVC orchestrator for durable, multi-service resource reservations. The coordinator uses Spring JDBC, Spring Kafka and the shared Protobuf schema. No external saga engine or XA transaction manager is required.

## Scope

A plan contains 2 to 128 ordered, distinct context and resource pairs. A context can participate more than once. Supported participants are records, imaging, care and personal. A successful plan retains its reservations until the owner cancels. The participant tables enforce exclusivity among these reservations. They do not change a clinical record, bill a payer, or book an actual visit. To add a business operation, define its command, local transaction, duplicate handling and compensating action explicitly.

## Start

Use JDK 25 with a sibling openhealth-grpc checkout. The openhealth-app-api sibling supplies the shared RedisStreams adapter at compile time and the participants for integration tests. Run `./gradlew check bootJar` and inspect skipped tests. The server listens on loopback port 8088. Provide SAGA_DATABASE_URL, SPRING_DATASOURCE_USERNAME, SPRING_DATASOURCE_PASSWORD, SAGA_ISSUER, SAGA_AUDIENCE and KAFKA_BOOTSTRAP_SERVERS. Apply [the coordinator schema](src/main/resources/db/saga.sql) after review. SQL initialization is disabled.

For each API participant use the corresponding openhealth.service role, openhealth.saga.participant=true and an openhealth.saga.instance-id unique among live producers. Apply the participant schema provided by openhealth-app-api. Provision openhealth.saga.{participant}.v1 for each participant and openhealth.saga.replies.v1. Use restricted topic ACLs and the standard Spring Kafka TLS and authentication properties. Only the orchestrator should publish commands. Only the trusted participant services should publish replies.

## HTTP

Send a bearer token with subject and expiry. POST requires saga.write and GET requires saga.read. Creation additionally requires the exact entries in the signed saga_resources array. Only the initiating subject can inspect or cancel the transaction.

```http
POST /api/sagas
Content-Type: application/json
Idempotency-Key: example-001

["records:slot_A","imaging:slot_B"]
```

The response contains id, phase, zero-based step and revision. Retrying the same plan returns its current state. Reusing the key with another plan returns 409. Poll GET /api/sagas/{id}. Read the owner-only transition log at GET /api/sagas/{id}/events?after=0&limit=100. The cursor is an exclusive revision number and the limit is 1 through 256. POST /api/sagas/{id}/cancel begins reverse compensation or retries a REVIEW state.

## Delivery and recovery

1. PostgreSQL locks the saga row. Every transition appends an event and updates the state and command outbox in one local transaction. Concurrent dispatchers claim due commands with SKIP LOCKED. A command stays pending until its correlated reply arrives.
2. The participant commits its reservation and step status locally. Spring Kafka atomically commits the reply and input offset in a Kafka transaction. A crash between the database commit and broker commit can redeliver a command. The participant reuses its persisted decision. A transaction ID prefix unique to each live orchestrator may also be supplied via SPRING_KAFKA_PRODUCER_TRANSACTION_ID_PREFIX for transactional command sends.
3. A failure or 60-second timeout starts compensation at the uncertain step and proceeds in reverse. A release tombstone fences delayed forward commands. A failed or expired compensation enters REVIEW. Inspect the event log and retry cancellation after correcting the cause. Stale acknowledgements cannot advance the current revision.
4. Enable openhealth.saga.pgmq on both sides for fallback. Provision pgmq queues saga_records, saga_imaging, saga_care, saga_personal and saga_replies. Each participant and the coordinator must access these queues in the **same PostgreSQL database** as their local writes for the supplied transactional fallback. With separate databases disable pgmq and use Redis Streams or Kafka retries. Kafka and database commits are independent. Broker acknowledgement alone never completes a step.

No deployment or automatic schema changes are performed. For the PostgreSQL integration test set PGMQ_TEST_SQL to the unmodified pgmq v1.5.1 pgmq-extension/sql/pgmq.sql file. Its digest is checked before it runs inside disposable PostgreSQL.

## CQRS and event sourcing

The stream header stores the immutable owner, idempotency key and ordered plan. Every command locks that header, replays consecutive events and checks the resulting phase and position. A gap or inconsistent transition fails the command. The command journal, current status and next outbox row commit together. The read-only query service returns status and transition DTOs without fetching resource IDs. SagaStore.rebuild reconstructs the status from the log under the same lock without enqueuing work. No public replay or repair endpoint is exposed.

- domain owns ULID identities, phases, causes and transition rules.
- application.command and application.query depend on distinct ports. application.readmodel contains the query response types.
- infrastructure.jdbc implements locking, replay, projection, outbox and pgmq access. infrastructure.kafka coordinates scheduled delivery and replies.
- presentation handles request authorization and public HTTP responses.

The verification task checks dependencies and package paths. Tests exercise 40-step Kafka execution and compensation, a conflict at step 40, 48-step pgmq fallback, competing starters, 48 independent transactions with 24 forced rollbacks, and a failure at step 64 with a projection rebuild. A failed database transaction is rolled back atomically. A committed cross-service action is compensated by a later local transaction, so temporary intermediate states are observable.

## Redis Streams and outage handling

Enable `openhealth.saga.redis=true` on the coordinator and each participant. Inject `openhealth.streams.url` independently of application caches. Match `openhealth.streams.prefix` across these services. Use a deployment-specific prefix with a dedicated, persistent Redis 7+ instance. Commands use one stream per participant, replies use `<prefix>:saga:replies`. Use one consumer group per stream. See the API README for retention, permissions and monitoring.

A Kafka send failure opens a five-second pause when fallback is configured. Redis receives the command first. If the write fails and pgmq is enabled, the retry update and pgmq enqueue commit together. Redis consumers commit participant state before publishing a reply and acknowledge only after reply publication. The coordinator commits the transition before acknowledging the reply. Pending messages are reclaimed after 60 seconds. A late result may arrive after compensation starts. The step ledger and command correlation guard against duplicate effects.

The dispatcher releases SQL locks before Kafka I/O. A 30-second claim expires after a crash. The attempt counter fences stale updates and retry delays grow from 5 to 20 seconds. A broker acknowledgement without a participant reply keeps the command pending. These transports do not provide XA atomicity.

Set `REDIS_TEST_SERVER` to a redis-server executable for a 48-step execution and compensation with separate coordinator and participant databases. With `PGMQ_TEST_SQL` also set, the suite tests an expired claim and simultaneous Kafka and Redis failure with pgmq recovery.
