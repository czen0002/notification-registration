# 03: Expose Device Registration REST controller with validation and RFC 7807 error handling

**What to build:** Expose the `POST /api/v1/registrations` REST endpoint for internal callers behind an API Gateway so mobile **Device Registration** requests are validated, forwarded to the Kafka publishing service, and acknowledged with `202 Accepted` containing the generated `eventId` and UTC `occurredAt` timestamp. Centralize all request validation and RFC 7807 `ProblemDetail` error handling at the web/controller layer: reject missing, blank, or oversized inputs, invalid `Platform` values, and malformed JSON with `400 Bad Request`, and translate Kafka publishing unavailability exceptions from the publishing service into `503 Service Unavailable`.

**Blocked by:** 02: Implement DeviceRegistered Kafka publishing service with time-bounded retries (#3)

**Status:** ready-for-agent

- [ ] `POST /api/v1/registrations` accepts `application/json` with required trusted header `X-User-Id` (non-blank opaque string, max 128 chars) and JSON body fields `deviceId` (required, non-blank opaque string, max 128 chars), `pushToken` (required, non-blank opaque string, max 512 chars), and `platform` (required strict uppercase enum `IOS` or `ANDROID`).
- [ ] Valid requests delegate to the `DeviceRegistered` Kafka publishing service and return `202 Accepted` with JSON fields `eventId` and `occurredAt`.
- [ ] All client validation failures (missing/blank/oversized `X-User-Id`, `deviceId`, or `pushToken`; missing, unknown, or non-uppercase `platform`; malformed JSON) return `400 Bad Request` formatted as RFC 7807 `ProblemDetail` (`application/problem+json`).
- [ ] Kafka publishing unavailability exceptions are translated at the web/controller error-handling layer into `503 Service Unavailable` formatted as RFC 7807 `ProblemDetail` (`application/problem+json`).
- [ ] Controller web-layer slice tests (`@WebMvcTest` + `MockMvc`) verify all header/body validation rules, strict enum rejection, malformed JSON handling, and both `400` and `503` `ProblemDetail` contracts.
- [ ] End-to-end integration tests (`@SpringBootTest` + KRaft `@EmbeddedKafka`, zero mocks) verify the two required vertical paths: (1) happy path (`POST /api/v1/registrations` returns `202 Accepted`, real Kafka consumer receives the `DeviceRegistered` JSON event keyed by `deviceId` without `__TypeId__` header, and captured logs omit raw `pushToken`), and (2) Kafka timeout/unavailability path (unreachable bootstrap address with short test timeout overrides returns `503 Service Unavailable` `ProblemDetail`).

**Source:** https://github.com/czen0002/notification-registration/issues/4
