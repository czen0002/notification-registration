# 02: Implement DeviceRegistered Kafka publishing service with time-bounded retries

**What to build:** Implement the core **Device Registration** domain model and synchronous Apache Kafka publishing service so accepted registrations emit ordered, cross-language `DeviceRegistered` JSON events without local database persistence (per ADR 0001). When invoked with a **User** identifier (`userId`), **Device** identifier (`deviceId`), **Push Token** (`pushToken`), and **Platform** (`IOS` or `ANDROID`), the service generates a UUID `eventId` and UTC `occurredAt` timestamp, publishes a flat UTF-8 JSON `DeviceRegistered` event (`schemaVersion` 1) keyed by `deviceId` (per ADR 0002) to the configurable registration topic, and waits synchronously for Kafka broker acknowledgement before returning the generated event metadata. Transient broker failures are absorbed automatically through configurable, time-bounded native Kafka producer retries; if Kafka remains unreachable or exceeds the configured time budget, the service throws a dedicated publishing-unavailability exception for the web layer to translate (HTTP error mapping is handled in the controller ticket).

**Blocked by:** 01: Upgrade project baseline to Spring Boot 4.1.3 with YAML configuration and Actuator health (#2)

**Status:** ready-for-agent

- [ ] Domain types align strictly with the project glossary (`Platform` enum limited to `IOS` and `ANDROID`, `DeviceRegistration`, and `DeviceRegistered`).
- [ ] Events are published as flat UTF-8 JSON using Spring Kafka 4's Jackson 3 serializer (`JacksonJsonSerializer`) with `eventId`, `eventType` (`DeviceRegistered`), `schemaVersion` (`1`), `occurredAt` (ISO-8601 UTC), `userId`, `deviceId`, `pushToken`, and `platform`.
- [ ] Spring Kafka JSON type headers (`spring.json.add.type.headers`) are disabled so no Java-specific `__TypeId__` header is sent on published records.
- [ ] Every record uses `deviceId` as its Kafka message key so updates for the same **Device** land on the same partition in order.
- [ ] The target topic defaults to `notification.device.registered` and is overridable via configuration; an optional `NewTopic` bean (defaulting to 3 partitions and 1 replica) is enabled by default for local and test use and can be disabled via configuration for production.
- [ ] Producer retries are bounded exclusively by elapsed time rather than retry count (`retries` is left unset at Kafka's `Integer.MAX_VALUE` default), with all settings externalized and overridable in YAML/environment variables using plain millisecond integers: `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, `max.block.ms=2000`, `delivery.timeout.ms=3000`, `request.timeout.ms=1500`, `linger.ms=0`, `retry.backoff.ms=100`, and `retry.backoff.max.ms=500`.
- [ ] Synchronous `KafkaTemplate` send waits with a configurable guard timeout slightly above `delivery.timeout.ms` (default `3500` ms) and throws a dedicated unavailability exception on broker failure, timeout, or interruption (without performing HTTP status mapping).
- [ ] Structured logs on publish success and failure record `eventId`, `userId`, `deviceId`, and `platform`, and never log the raw `pushToken` at any log level.
- [ ] Service-level integration tests against KRaft `@EmbeddedKafka` verify both successful `DeviceRegistered` publication (key, raw JSON payload, absence of `__TypeId__` header, log redaction of `pushToken`) and throwing the dedicated unavailability exception when Kafka is unreachable within a short test timeout.

**Source:** https://github.com/czen0002/notification-registration/issues/3
