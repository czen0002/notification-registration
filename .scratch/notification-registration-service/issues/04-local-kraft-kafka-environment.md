# 04: Add local KRaft Kafka Docker Compose environment and usage guide

**What to build:** Provide a minimal local development environment with a single-node Apache Kafka broker running in KRaft mode (no ZooKeeper) alongside clear English usage documentation so developers can start the service locally, send sample **Device Registration** requests, and inspect the resulting `DeviceRegistered` events on Kafka end-to-end.

**Blocked by:** 03: Expose Device Registration REST controller with validation and RFC 7807 error handling (#4)

**Status:** ready-for-agent

- [ ] A minimal Docker Compose setup runs a single-node KRaft-mode Apache Kafka broker reachable by the locally running Spring Boot application without ZooKeeper.
- [ ] Repository documentation (in English) explains prerequisites, how to start local Kafka, how to run the application and test suite, how to override Kafka retry/timeout and topic settings via environment variables, and includes a sample `POST /api/v1/registrations` request with `X-User-Id` and instructions to observe published `DeviceRegistered` events.
- [ ] All documentation strictly uses project glossary terms (`User`, `Device`, `Platform`, `Push Token`, `Device Registration`, `DeviceRegistered`).

**Source:** https://github.com/czen0002/notification-registration/issues/5
