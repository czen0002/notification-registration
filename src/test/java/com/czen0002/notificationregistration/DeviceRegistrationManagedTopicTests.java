package com.czen0002.notificationregistration;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(properties = {
        "notification.registration.topic=" + DeviceRegistrationManagedTopicTests.TOPIC,
        "notification.registration.auto-create-topic=false"
})
@EmbeddedKafka(brokerProperties = "auto.create.topics.enable=true")
class DeviceRegistrationManagedTopicTests {

    static final String TOPIC = "managed-device-registrations";

    @Autowired
    private Admin admin;

    @Autowired
    private DeviceRegistrationService service;

    @Test
    void publishingRequiresAnExplicitlyProvisionedTopicEvenWhenBrokerAutoCreationIsEnabled() throws Exception {
        var registration = new DeviceRegistration("user-123", "device-123", "sensitive-push-token", Platform.IOS);

        assertThatThrownBy(() -> service.register(registration))
                .isInstanceOf(DeviceRegistrationPublishingUnavailableException.class);
        assertThat(admin.listTopics().names().get(5, TimeUnit.SECONDS)).doesNotContain(TOPIC);

        admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(5, TimeUnit.SECONDS);

        assertThat(service.register(registration).eventId()).isNotNull();
    }
}
