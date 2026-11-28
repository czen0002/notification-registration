# Stateless Kafka Ingestion Without Local Persistence

This service operates as a stateless ingestion layer: it validates incoming Device Registration requests and publishes `DeviceRegistered` events directly to Kafka without maintaining a local database. Keeping state ownership exclusively in downstream consumers avoids database operations and dual-write consistency machinery (such as a transactional outbox) for a simple registration microservice.

## Consequences

- Request handling waits synchronously for Kafka broker acknowledgement (with configurable producer retries) and returns `503 Service Unavailable` on failure rather than buffering locally.
- Deduplication, current-state queries, and persistent storage are owned by downstream consumers.
