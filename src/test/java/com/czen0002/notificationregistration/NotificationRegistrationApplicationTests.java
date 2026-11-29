package com.czen0002.notificationregistration;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureRestTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.test.web.servlet.client.RestTestClient;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT,
        properties = {
                "notification.registration.auto-create-topic=false",
                "spring.kafka.bootstrap-servers=registration-broker.invalid:9092"
        })
@AutoConfigureRestTestClient
class NotificationRegistrationApplicationTests {

    @Test
    void contextLoads() {
    }

    @Test
    void healthEndpointReportsUp(@Autowired RestTestClient client) {
        client.get().uri("/actuator/health")
                .exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.status").isEqualTo("UP");
    }

    @Test
    void firstTopicCheckReportsUnavailabilityWhenKafkaDnsFails(@Autowired DeviceRegistrationService service) {
        var registration = new DeviceRegistration("user-123", "device-123", "sensitive-push-token", Platform.IOS);

        assertThatThrownBy(() -> service.register(registration))
                .isInstanceOf(DeviceRegistrationPublishingUnavailableException.class);
    }
}
