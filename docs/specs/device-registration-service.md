# Notification Registration Service Specification

## Problem Statement

Mobile applications need a reliable way to register and refresh a **Device**'s **Push Token** and **Platform** whenever a **User** launches the app, logs in, switches accounts on a handset, or experiences a push token rotation. Without a dedicated, lightweight ingestion entry point that binds each **Push Token** to a **User** and **Device** and emits ordered events downstream, notification delivery systems cannot maintain an accurate, up-to-date mapping of where to deliver push notifications.

At the same time, introducing local database storage and dual-write consistency machinery into the ingestion layer would add unnecessary operational complexity for a service whose sole purpose is accepting registrations and forwarding them to downstream consumers.

## Solution

Provide a stateless REST microservice that accepts **Device Registration** requests from internal callers behind an API Gateway, validates the request and trusted **User** identity, and synchronously publishes a `DeviceRegistered` JSON event to Apache Kafka before acknowledging the caller with `202 Accepted`.

Each `DeviceRegistered` event is keyed by `deviceId` so that downstream consumers process token rotations and user changes on the same **Device** in strict order. Transient Kafka broker failures are handled automatically through configurable, time-bounded native Kafka producer retries; if Kafka remains unreachable or the time budget expires, the service fails cleanly with an RFC 7807 `503 Service Unavailable` response so the caller can decide whether to retry.

## User Stories

1. As a mobile app **User** routed through the API Gateway, I want to register my **Device**'s **Push Token** and **Platform**, so that downstream notification services can deliver push notifications to my handset.
2. As a mobile app **User** on an iOS handset, I want to register my **Device** with `Platform` set to `IOS`, so that downstream consumers know to route notifications through the iOS delivery channel.
3. As a mobile app **User** on an Android handset, I want to register my **Device** with `Platform` set to `ANDROID`, so that downstream consumers know to route notifications through the Android delivery channel.
4. As a mobile app **User** with multiple **Device**s, I want each **Device** to register using its own client-supplied `deviceId`, so that notifications can be delivered independently to all of my installations.
5. As a mobile app **User** whose **Push Token** rotates on an existing **Device**, I want to re-submit a **Device Registration** via the same `POST` endpoint, so that downstream consumers update the **Device**'s **Push Token** without requiring a separate update endpoint.
6. As a mobile app **User** logging into a handset previously used by another **User**, I want my **Device Registration** to carry my authenticated `userId` alongside the handset's `deviceId`, so that downstream consumers can reassign the **Device** to me in order.
7. As a mobile app **User** who uninstalls and reinstalls the app (receiving a new resettable `deviceId`), I want the service to accept the new `deviceId` as an opaque string, so that platform-specific identifier resets work seamlessly.
8. As an API Gateway operator, I want to pass the authenticated **User**'s identifier via the trusted `X-User-Id` HTTP header rather than trusting the JSON request body, so that mobile clients cannot spoof another **User**'s identity.
9. As an API Gateway or internal caller, I want a `202 Accepted` response containing the generated `eventId` and `occurredAt` UTC timestamp upon successful Kafka acknowledgement, so that I know the registration was durably accepted for asynchronous downstream processing and can correlate it in logs.
10. As an API Gateway or internal caller, I want invalid requests with a missing or blank `X-User-Id` header to be rejected with `400 Bad Request` in RFC 7807 `ProblemDetail` format, so that malformed gateway traffic fails fast with structured diagnostics.
11. As an API Gateway or internal caller, I want requests with a missing, blank, or oversized `deviceId` (greater than 128 characters) to be rejected with `400 Bad Request` in `ProblemDetail` format, so that invalid identifiers never enter Kafka.
12. As an API Gateway or internal caller, I want requests with a missing, blank, or oversized `userId` (greater than 128 characters) to be rejected with `400 Bad Request` in `ProblemDetail` format, so that downstream consumers receive bounded identifiers.
13. As an API Gateway or internal caller, I want requests with a missing, blank, or oversized `pushToken` (greater than 512 characters) to be rejected with `400 Bad Request` in `ProblemDetail` format, so that malformed or abusive payloads are rejected before publishing.
14. As an API Gateway or internal caller, I want requests with an unsupported or non-uppercase `platform` value (anything other than exact `IOS` or `ANDROID`) to be rejected with `400 Bad Request` in `ProblemDetail` format, so that the platform contract stays strictly enforced.
15. As an API Gateway or internal caller, I want malformed JSON payloads to be rejected with `400 Bad Request` in `ProblemDetail` format, so that all client errors share one consistent error schema.
16. As an API Gateway or internal caller, I want transient Kafka hiccups to be absorbed automatically by time-bounded producer retries without failing my request, so that brief broker leadership elections do not cause unnecessary client errors.
17. As an API Gateway or internal caller, I want the service to return `503 Service Unavailable` in `ProblemDetail` format when Kafka is unreachable or fails to acknowledge within the configured time budget, so that registrations are never silently dropped and I know to retry later.
18. As an API Gateway or internal caller, I want synchronous HTTP requests to fail fast within a bounded total duration when Kafka metadata cannot be fetched, so that upstream gateway threads are not tied up waiting on Kafka's default 60-second block timeout.
19. As a downstream Kafka consumer, I want every accepted **Device Registration** to be published to a configurable topic (defaulting to `notification.device.registered`), so that I can subscribe to a single well-known event stream.
20. As a downstream Kafka consumer, I want every `DeviceRegistered` event to use `deviceId` as the Kafka message key, so that all token rotations and **User** ownership changes for the same **Device** land on the same partition and arrive in strict order.
21. As a polyglot (potentially non-Java) downstream Kafka consumer, I want `DeviceRegistered` events serialized as plain UTF-8 JSON without Java-specific type headers (`__TypeId__`), so that I can deserialize events in any language without coupling to Spring or Java classes.
22. As a downstream Kafka consumer, I want every `DeviceRegistered` event to include `eventId`, `eventType` (`DeviceRegistered`), `schemaVersion` (`1`), `occurredAt` (ISO-8601 UTC), `userId`, `deviceId`, `pushToken`, and `platform`, so that I can deduplicate, audit, evolve schemas, and update notification routing state.
23. As a downstream Kafka consumer, I want the producer to use idempotent delivery (`acks=all` and idempotence enabled), so that broker retries do not create duplicate or reordered events on the topic.
24. As a service operator, I want all Kafka connection, topic, auto-creation, and producer timeout/backoff parameters to be externalized and overridable via environment configuration, so that I can tune retry windows per environment without rebuilding the application.
25. As a service operator, I want to disable automatic Kafka topic creation in production while keeping it enabled for local development and automated tests, so that production topics remain governed by infrastructure-as-code.
26. As a service operator, I want a `/actuator/health` endpoint, so that container orchestrators and load balancers can monitor service liveness and readiness.
27. As a security-conscious engineer, I want structured logs to record `eventId`, `userId`, `deviceId`, and `platform` while strictly omitting raw `pushToken` values, so that we can trace registrations without leaking sensitive routing credentials into log storage.
28. As a developer working locally, I want a minimal single-node KRaft Kafka container setup alongside the project, so that I can run and manually verify the service end-to-end without managing ZooKeeper.
29. As a developer running CI or local builds, I want fast automated tests using an embedded KRaft Kafka broker, so that the test suite executes reliably without requiring a local Docker daemon.

## Implementation Decisions

### Runtime, Framework, and Packaging
- **Framework Upgrade**: Upgrade the application from its initial Spring Boot 3.4.5 skeleton to **Spring Boot 4.1.3** while retaining **Java 21** as the target compilation version.
- **Modular Boot 4 Starters**: Replace the legacy web starter with Spring Boot 4's modular starters: WebMVC starter for HTTP handling, Validation starter for Bean Validation, Kafka starter for Spring Kafka 4 / Apache Kafka 4 integration, Actuator starter for health endpoints, and the corresponding Boot 4 WebMVC test and Kafka test starters.
- **JSON Serialization (Jackson 3)**: Adopt Spring Boot 4's Jackson 3 stack (`tools.jackson.*`) and configure Spring Kafka's `JacksonJsonSerializer` for JSON event serialization.
- **Configuration Format**: Switch application configuration from properties format to YAML format to cleanly structure nested Kafka producer properties and custom application properties.
- **Language Convention**: All source code, comments, configuration keys, API contracts, tests, and repository documentation must be written in English.

### Architecture and Module Boundaries
- **Stateless Ingestion (ADR 0001)**: The service maintains no database, no local registration cache, and no transactional outbox. It acts purely as a synchronous validation and event-publishing gateway into Kafka, delegating state persistence, deduplication, and querying to downstream consumers.
- **Internal Trust Boundary**: The service sits behind an API Gateway within an internal network. It performs no authentication, JWT verification, or rate limiting; it trusts the `X-User-Id` header injected by the gateway while strictly validating its presence and format.
- **Module Structure**: Organize the codebase cleanly around three cohesive responsibilities while staying simple and idiomatic:
  - **Web / API Layer**: Exposes the `POST /api/v1/registrations` endpoint, extracts and validates the `X-User-Id` header and JSON request payload, maps accepted registrations to `202 Accepted` responses, and translates validation and publishing failures into RFC 7807 `ProblemDetail` responses via a centralized exception handler.
  - **Domain / Application Layer**: Defines the canonical domain concepts matching the project glossary (`Platform` enum, `DeviceRegistration` command/model, `DeviceRegistered` event), generates the `eventId` (UUID) and `occurredAt` (UTC `Instant`), and coordinates publishing through an event publisher boundary.
  - **Kafka Messaging Layer**: Wraps `KafkaTemplate` to publish `DeviceRegistered` events synchronously with `deviceId` as the partition key, enforces a bounded wait slightly exceeding `delivery.timeout.ms`, translates Kafka/timeout/interruption errors into a dedicated domain/service unavailability exception (mapped to `503`), and can provision the topic at startup.

### REST API Contract
- **Endpoint**: `POST /api/v1/registrations` consuming and producing `application/json`.
- **Headers**:
  - `X-User-Id`: Required, non-blank opaque string, maximum length 128 characters.
- **Request Body Fields**:
  - `deviceId`: Required, non-blank opaque string representing a resettable app/vendor-scoped client installation identifier, maximum length 128 characters.
  - `pushToken`: Required, non-blank opaque string, maximum length 512 characters.
  - `platform`: Required enum strictly accepting uppercase `IOS` or `ANDROID`.
- **Success Response**:
  - Status: `202 Accepted`
  - Body fields: `eventId` (UUID string) and `occurredAt` (ISO-8601 UTC timestamp string).
- **Error Responses**:
  - Format: RFC 7807 `ProblemDetail` (`application/problem+json`).
  - `400 Bad Request`: Returned for missing or blank `X-User-Id`, Bean Validation violations on request body fields, invalid `platform` enum values, or unreadable/malformed JSON. Field/constraint violations are surfaced cleanly in the `ProblemDetail` response.
  - `503 Service Unavailable`: Returned when Kafka publishing fails, times out, or the broker is unreachable after exhausting the configured time budget.

### Kafka Event Contract and Producer Reliability
- **Topic Configuration**: The topic defaults to `notification.device.registered` and can be set through application properties. Startup provisioning creates a missing topic with 3 partitions and replication factor 1 by default. Keep partition count changes in an explicit migration that preserves per-device ordering under ADR 0002.
- **Production Topic Management**: Set `NOTIFICATION_REGISTRATION_AUTO_CREATE_TOPIC=false` and provision the topic through infrastructure-as-code. The service initializes its topic-check client on the first registration. The client uses the producer's broker address and compatible security settings and needs permission to describe the topic. `NOTIFICATION_REGISTRATION_TOPIC_LOOKUP_TIMEOUT_MS` configures the topic description timeout (default `3500` ms). The full publish acknowledgement timeout applies after the service sends the event. Disable `auto.create.topics.enable` on the broker or deny the producer principal Create permission for topics. This protects against implicit broker creation during producer metadata requests, including when a topic is deleted after the existence check.
- **Partition Key (ADR 0002)**: Use `deviceId` as the Kafka record key (serialized with `StringSerializer`) so all updates for a given **Device** are strictly ordered within a single partition.
- **Event Schema**: Plain UTF-8 JSON object with flat fields: `eventId` (UUID string), `eventType` (constant `"DeviceRegistered"`), `schemaVersion` (integer `1`), `occurredAt` (ISO-8601 UTC string), `userId`, `deviceId`, `pushToken`, and `platform` (`"IOS"` or `"ANDROID"`).
- **Cross-Language Compatibility**: Disable Spring Kafka JSON type headers (`spring.json.add.type.headers` set to `false`) so no Java-specific `__TypeId__` header is attached to published records.
- **Time-Bounded Retry Strategy**:
  - Do **not** configure a retry count (`retries` is intentionally omitted so Apache Kafka keeps its `Integer.MAX_VALUE` default).
  - Bound retries exclusively by elapsed time via native Apache Kafka Producer properties (configured under `spring.kafka.producer.properties` as plain integer milliseconds using bracketed dotted keys, all overridable via environment variables):
    - `acks`: `all`
    - `enable.idempotence`: `true`
    - `max.in.flight.requests.per.connection`: `5`
    - `max.block.ms`: `2000` (bounds synchronous metadata fetch and buffer allocation before `send()` returns, preventing Kafka's default 60-second hang)
    - `delivery.timeout.ms`: `3000` (bounds total post-`send()` time including retries and backoff)
    - `request.timeout.ms`: `1500` (bounds each individual broker request so multiple attempts fit inside `delivery.timeout.ms`)
    - `linger.ms`: `0` (overrides Kafka 4.0's new 5 ms default so synchronous single-record HTTP calls incur no artificial batching delay)
    - `retry.backoff.ms`: `100` (initial backoff for KIP-580 exponential backoff with jitter)
    - `retry.backoff.max.ms`: `500` (upper cap on retry backoff)
  - Maintain Apache Kafka's startup invariant: `delivery.timeout.ms >= linger.ms + request.timeout.ms`.
  - Pair producer timeouts with a synchronous `KafkaTemplate.send(...).get(...)` guard timeout set slightly above `delivery.timeout.ms` (default `3500` ms, configurable) so Kafka's own timeout exception propagates cleanly. The default producer timeouts allow up to 5.5 seconds for sending and acknowledgement. Managed topics add up to 3.5 seconds for the topic description, plus client initialization on the first check.

### Observability, Security, and Local Development
- **Health Endpoint**: Expose `/actuator/health` via Spring Boot Actuator.
- **Log Hygiene**: Emit structured log entries on registration acceptance and publishing failure including `eventId`, `userId`, `deviceId`, and `platform`. Never log the raw `pushToken` value at any log level (including debug or error messages).
- **Local Infrastructure**: Provide a minimal single-node KRaft-mode Apache Kafka Compose definition (no ZooKeeper) for local manual testing.

## Testing Decisions

### Principles of Good Tests
- Tests must verify **external observable behavior** (HTTP status codes, response payloads, RFC 7807 `ProblemDetail` contracts, Kafka record keys, raw UTF-8 JSON payloads, absence of `__TypeId__` headers, and log redaction) rather than internal helper methods or private implementation details.
- Minimize test seams and keep them at high, stable boundaries so internal refactoring does not break tests.

### Test Seams and Module Coverage
1. **Controller Web-Layer Slice Tests (Unit / Slice Seam)**:
   - **Seam**: HTTP controller boundary using `@WebMvcTest` and `MockMvc`, replacing only the downstream registration/publishing service boundary with a test double.
   - **Module Tested**: Web / API controller, request/header validation annotations, strict enum deserialization, and centralized RFC 7807 `ProblemDetail` exception handling.
   - **Behaviors Covered**:
     - Missing, empty, whitespace-only, or oversized (`> 128` chars) `X-User-Id` header returns `400 Bad Request` (`ProblemDetail`).
     - Missing, empty, whitespace-only, or oversized (`> 128` chars) `deviceId` returns `400 Bad Request` (`ProblemDetail`).
     - Missing, empty, whitespace-only, or oversized (`> 512` chars) `pushToken` returns `400 Bad Request` (`ProblemDetail`).
     - Missing, unknown, or non-uppercase `platform` (e.g., `"ios"`, `"WEB"`) returns `400 Bad Request` (`ProblemDetail`).
     - Malformed JSON request body returns `400 Bad Request` (`ProblemDetail`).
     - Unavailability exception from the publishing boundary maps cleanly to `503 Service Unavailable` (`ProblemDetail`).

2. **End-to-End Integration Tests (Full-Stack HTTP-to-Kafka Seam)**:
   - **Seam**: Real `@SpringBootTest` application context exercised through `MockMvc` at the HTTP boundary and verified against an in-process KRaft `@EmbeddedKafka` broker using a real raw Kafka consumer (plus log capture). Zero mocks.
   - **Modules Tested**: Full vertical slice across Web, Domain, Validation, Serialization, Configuration, and Kafka Messaging modules.
   - **Behaviors Covered** (deliberately focused on two end-to-end scenarios):
     1. **Happy Path**: Sending a valid `POST /api/v1/registrations` with `X-User-Id` returns `202 Accepted` with a valid `eventId` and `occurredAt`; consuming the raw record from `notification.device.registered` verifies the record key equals `deviceId`, the UTF-8 JSON payload contains all expected `DeviceRegistered` fields (`eventId`, `eventType`, `schemaVersion`, `occurredAt`, `userId`, `deviceId`, `pushToken`, `platform`), no `__TypeId__` header is present, and captured logs include correlation identifiers while never containing the raw `pushToken`.
     2. **Kafka Timeout / Unavailability Path**: In an isolated integration test configuration pointing to an unreachable Kafka bootstrap address with short test timeout overrides (e.g., sub-second `max.block.ms` and `delivery.timeout.ms`), sending a valid `POST /api/v1/registrations` fails within the bounded timeout and returns `503 Service Unavailable` with RFC 7807 `ProblemDetail`.

### Prior Art
- The repository already contains a baseline `@SpringBootTest` context-loading test verifying that the Spring application context boots cleanly. New integration tests follow this existing Spring Boot test convention while adding `@EmbeddedKafka` (KRaft mode) and `MockMvc`.

## Out of Scope

- Local database persistence, registration state storage, deduplication, or transactional outbox patterns.
- Unregistration (`DELETE`), lookup/query (`GET`), or batch registration endpoints.
- Authentication, authorization, JWT signature verification, API keys, or rate limiting (all owned by the upstream API Gateway).
- Actual push notification delivery or provider-specific integration with APNs, FCM, or HMS (owned by downstream consumers).
- Schema Registry, Avro, or Protobuf serialization formats.
- Mobile platforms beyond `IOS` and `ANDROID` (e.g., Web Push, HarmonyOS).
- Consumer-side Kafka retry topics, dead-letter topics, or downstream consumer implementations.

## Further Notes

- **Authoritative Domain & Architecture References**: This specification aligns strictly with the project glossary (`User`, `Device`, `Platform`, `Push Token`, `Device Registration`, `DeviceRegistered`) and Architecture Decision Records ADR 0001 (Stateless Kafka Ingestion Without Local Persistence) and ADR 0002 (Partition `DeviceRegistered` Events by Device ID).
- **Kafka 4.0 Default Gotcha**: Apache Kafka 4.0 (KIP-1030) changed the default `linger.ms` from `0` to `5`. Explicitly setting `linger.ms` to `0` avoids both unnecessary 5 ms latency on synchronous HTTP requests and accidental violations of `delivery.timeout.ms >= linger.ms + request.timeout.ms` when tuning tight timeout budgets.
- **Spring Boot 4 Property Pitfall**: Because `spring.kafka.producer.properties` binds directly as a string map passed to Kafka's `ProducerConfig`, timeout values must be plain integer milliseconds (not Spring `Duration` strings such as `3s`) and dotted property names must be quoted in brackets in YAML.
- **Client Identifier Semantics**: `deviceId` intentionally abstracts platform-specific resettable identifiers (such as iOS `identifierForVendor` / IDFV or Android App Set ID) so platform concepts do not leak into the backend domain model.
