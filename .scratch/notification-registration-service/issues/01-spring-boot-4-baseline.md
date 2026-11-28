# 01: Upgrade project baseline to Spring Boot 4.1.3 with YAML configuration and Actuator health

**What to build:** Upgrade the project baseline from its initial Spring Boot 3.4.5 skeleton to Spring Boot 4.1.3 (Java 21) so feature development starts on the target runtime and modular starter layout. Replace legacy starters with Spring Boot 4 modular starters (WebMVC, Validation, Kafka, Actuator, and their Boot 4 WebMVC and Kafka test starters), switch application configuration from properties format to YAML, and expose the Actuator health endpoint for container liveness and readiness checks.

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] Project builds cleanly on Spring Boot 4.1.3 with Java 21 as the target compilation version using Maven.
- [ ] Spring Boot 4 modular starters are configured for WebMVC, Validation, Kafka, Actuator, and Boot 4 WebMVC and Kafka testing (no legacy monolithic web starter remains).
- [ ] Application configuration is migrated to YAML format with the service name preserved.
- [ ] The `/actuator/health` endpoint is exposed and reports the application as healthy.
- [ ] The existing Spring Boot context-loading test passes with Maven.

**Source:** https://github.com/czen0002/notification-registration/issues/2
