package com.czen0002.notificationregistration;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "notification.registration.topic=existing-device-registrations")
@EmbeddedKafka(partitions = 1, topics = "existing-device-registrations")
class DeviceRegistrationExistingTopicTests {

    @Autowired
    private Admin admin;

    @Test
    void startupProvisioningKeepsTheExistingPartitionCount() throws Exception {
        var topic = "existing-device-registrations";
        var topics = admin.describeTopics(List.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS);

        assertThat(topics.get(topic).partitions()).hasSize(1);
    }
}
