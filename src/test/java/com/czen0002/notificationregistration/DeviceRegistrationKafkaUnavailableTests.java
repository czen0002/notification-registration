package com.czen0002.notificationregistration;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeout;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=127.0.0.1:1",
        "notification.registration.auto-create-topic=false",
        "KAFKA_PRODUCER_MAX_BLOCK_MS=250",
        "KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS=500",
        "KAFKA_PRODUCER_REQUEST_TIMEOUT_MS=200",
        "notification.registration.publish-timeout-ms=700",
        "logging.level.root=WARN",
        "logging.level.org.springframework.kafka.core.KafkaTemplate=TRACE",
        "logging.level.org.apache.kafka.clients.producer.KafkaProducer=TRACE"
})
@ExtendWith(OutputCaptureExtension.class)
class DeviceRegistrationKafkaUnavailableTests {

    @Autowired
    private DeviceRegistrationService service;

    @Test
    void failsWithinTheTimeBudgetWhenKafkaIsUnreachable(CapturedOutput output) {
        var registration = new DeviceRegistration("user-123", "device-123", "sensitive-push-token", Platform.ANDROID);

        assertTimeout(Duration.ofSeconds(2), () -> assertThatThrownBy(() -> service.register(registration))
                .isInstanceOf(DeviceRegistrationPublishingUnavailableException.class));

        assertThat(output.getAll()).doesNotContain("sensitive-push-token");
        assertThat(output.getAll().lines().filter(line -> line.contains("Failed to publish DeviceRegistered event")))
                .singleElement().asString()
                .contains("eventId=", "userId=user-123", "deviceId=device-123", "platform=ANDROID");
    }
}
