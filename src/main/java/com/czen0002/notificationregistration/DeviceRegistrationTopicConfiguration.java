package com.czen0002.notificationregistration;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "notification.registration.auto-create-topic", havingValue = "true")
class DeviceRegistrationTopicConfiguration {

    @Bean
    NewTopic deviceRegisteredTopic(
            @Value("${notification.registration.topic}") String topic,
            @Value("${notification.registration.topic-partitions}") int partitions,
            @Value("${notification.registration.topic-replication-factor}") int replicationFactor) {
        return TopicBuilder.name(topic).partitions(partitions).replicas(replicationFactor).build();
    }
}
