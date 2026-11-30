# Notification Registration

The service accepts a **Device Registration** that binds a **User**, a **Device**, its **Platform**, and its current **Push Token**. It publishes a `DeviceRegistered` event to Kafka and returns HTTP `202 Accepted` after Kafka acknowledges the event. The service keeps no local registration state.

## Prerequisites

- JDK 21 or later and Maven 3.6.3 or later
- A running Docker Engine 28.0.0 or later with Docker Compose v2.20 or later
- `curl` and free local ports `8080` (application) and `9092` (Kafka)

## Run locally

From the repository root, start the single-node Apache Kafka broker and wait until it is ready. The same node acts as the KRaft controller. This setup needs no ZooKeeper.

```sh
docker compose up -d --wait
```

Run the application on your host with HTTP port `8080` bound to the IPv4 loopback address. It connects to `localhost:9092` by default and creates the `notification.device.registered` topic on startup.

```sh
SERVER_ADDRESS=127.0.0.1 mvn spring-boot:run
```

## Submit a Device Registration

In another terminal, send a request with a sample **User** identifier in `X-User-Id`. The API Gateway supplies this trusted header outside local development. Use a sample **Push Token** when inspecting events locally.

```sh
curl -i http://127.0.0.1:8080/api/v1/registrations \
  -X POST \
  -H 'Content-Type: application/json' \
  -H 'X-User-Id: demo-user' \
  -d '{"deviceId":"demo-device","platform":"IOS","pushToken":"sample-push-token"}'
```

A successful response includes `eventId` and the UTC timestamp `occurredAt`. The supported **Platform** values are `IOS` and `ANDROID`.

## Observe DeviceRegistered events

From the repository root, use the Kafka console consumer inside the container.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic notification.device.registered \
  --from-beginning \
  --formatter-property print.key=true
```

The consumer prints the Kafka key (`deviceId`) followed by the JSON event. Match its `eventId` to the HTTP response and check that `eventType` is `DeviceRegistered`. If you override the topic, pass the same name to `--topic`. Press **Ctrl+C** to stop the consumer.

When finished, stop the application and run `docker compose down --volumes`. This removes the local broker container and discards local Kafka data. It also removes the anonymous volumes created by `apache/kafka:4.2.2` so they do not accumulate across runs.

## Run the tests

```sh
mvn test
```

The integration tests start embedded KRaft Kafka. The test suite needs only the JDK and Maven.

## Override Kafka settings

Set these environment variables in the shell that starts the application.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka bootstrap addresses |
| `NOTIFICATION_REGISTRATION_TOPIC` | `notification.device.registered` | Topic for `DeviceRegistered` events |
| `NOTIFICATION_REGISTRATION_AUTO_CREATE_TOPIC` | `true` | Let the application create the topic on startup |
| `NOTIFICATION_REGISTRATION_TOPIC_PARTITIONS` | `3` | Keep the chosen partition count on every launch while `NOTIFICATION_REGISTRATION_AUTO_CREATE_TOPIC=true` |
| `NOTIFICATION_REGISTRATION_TOPIC_REPLICATION_FACTOR` | `1` | Replication factor for the topic. Use `1` with the local broker. |
| `KAFKA_PRODUCER_MAX_BLOCK_MS` | `2000` | Maximum time for the producer to obtain metadata or buffer space |
| `KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS` | `3000` | Total producer delivery budget, including retries |
| `KAFKA_PRODUCER_REQUEST_TIMEOUT_MS` | `1500` | Timeout for each broker request |
| `KAFKA_PRODUCER_LINGER_MS` | `0` | Time the producer may wait to batch records |
| `KAFKA_PRODUCER_RETRY_BACKOFF_MS` | `100` | Initial retry backoff |
| `KAFKA_PRODUCER_RETRY_BACKOFF_MAX_MS` | `500` | Maximum retry backoff |
| `NOTIFICATION_REGISTRATION_PUBLISH_TIMEOUT_MS` | `3500` | Time the application waits for the result after the producer send returns |

With automatic topic creation enabled, omitting `NOTIFICATION_REGISTRATION_TOPIC_PARTITIONS` on restart can expand an existing topic with fewer than 3 partitions to the default of 3. Increasing the partition count can send later `DeviceRegistered` events for the same **Device** to a different partition and break the ordering guaranteed by [ADR 0002](docs/adr/0002-partition-by-device-id.md).

Use integer milliseconds. Keep the delivery timeout at least as large as the request timeout plus linger, and set the publish timeout slightly above the delivery timeout. The delivery budget bounds retries.

For example, start the application with a separate topic and longer delivery budget.

```sh
SERVER_ADDRESS=127.0.0.1 \
  NOTIFICATION_REGISTRATION_TOPIC=notification.device.registered.local \
  KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS=5000 \
  KAFKA_PRODUCER_RETRY_BACKOFF_MAX_MS=1000 \
  NOTIFICATION_REGISTRATION_PUBLISH_TIMEOUT_MS=5500 \
  mvn spring-boot:run
```

To manage the topic outside the application, set `NOTIFICATION_REGISTRATION_AUTO_CREATE_TOPIC=false` and provision the topic before starting the application. The Compose broker also disables implicit topic creation by Kafka.
