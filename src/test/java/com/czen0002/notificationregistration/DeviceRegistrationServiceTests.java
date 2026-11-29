package com.czen0002.notificationregistration;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "logging.level.root=WARN",
        "logging.level.com.czen0002.notificationregistration.DeviceRegistrationService=INFO",
        "logging.level.org.springframework.kafka.core.KafkaTemplate=TRACE",
        "logging.level.org.apache.kafka.clients.producer.KafkaProducer=TRACE"
})
@EmbeddedKafka
@ExtendWith(OutputCaptureExtension.class)
class DeviceRegistrationServiceTests {

    private static final String TOPIC = "notification.device.registered";

    @Autowired
    private DeviceRegistrationService service;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    void publishesFlatDeviceRegisteredEventAndLogsOnlyCorrelationFields(CapturedOutput output) {
        var registration = new DeviceRegistration("user-élise", "device-123", "sensitive-push-token", Platform.IOS);
        var consumerProperties = KafkaTestUtils.consumerProps(broker, "registration-tests", false);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (var consumer = new KafkaConsumer<>(consumerProperties, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(TOPIC));
            Instant before = Instant.now();
            var metadata = service.register(registration);
            assertThat(metadata.eventId()).isNotNull();
            assertThat(metadata.occurredAt()).isBetween(before, Instant.now());

            ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(consumer, TOPIC, Duration.ofSeconds(5));
            assertThat(record.key()).isEqualTo("device-123");
            assertThat(record.headers().lastHeader("__TypeId__")).isNull();
            assertThat(consumer.partitionsFor(TOPIC)).hasSize(3);

            var event = JsonMapper.builder().build().readTree(record.value());
            assertThat(event.size()).isEqualTo(8);
            assertThat(event.path("eventId").asString()).isEqualTo(metadata.eventId().toString());
            assertThat(event.path("eventType").asString()).isEqualTo("DeviceRegistered");
            assertThat(event.path("schemaVersion").isIntegralNumber()).isTrue();
            assertThat(event.path("schemaVersion").asInt()).isEqualTo(1);
            assertThat(event.path("occurredAt").asString()).isEqualTo(metadata.occurredAt().toString());
            assertThat(event.path("userId").asString()).isEqualTo("user-élise");
            assertThat(event.path("deviceId").asString()).isEqualTo("device-123");
            assertThat(event.path("pushToken").asString()).isEqualTo("sensitive-push-token");
            assertThat(event.path("platform").asString()).isEqualTo("IOS");

            assertThat(output.getAll()).doesNotContain("sensitive-push-token");
            assertThat(output.getAll().lines().filter(line -> line.contains("Published DeviceRegistered event")))
                    .singleElement().asString()
                    .contains("eventId=" + metadata.eventId(), "userId=user-élise", "deviceId=device-123", "platform=IOS");
        }
    }
}
