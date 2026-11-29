package com.czen0002.notificationregistration;

import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ProducerFactory;

@Configuration(proxyBeanMethods = false)
class DeviceRegistrationTopicConfiguration {

    private static final Logger LOGGER = LoggerFactory.getLogger(DeviceRegistrationTopicConfiguration.class);

    @Bean
    Admin registrationTopicAdmin(KafkaAdmin kafkaAdmin, ProducerFactory<?, ?> producerFactory) {
        var properties = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        var producerBootstrap = producerFactory.getConfigurationProperties().get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG);
        if (producerBootstrap != null) {
            properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, producerBootstrap);
        }
        return Admin.create(properties);
    }

    @Bean
    @ConditionalOnProperty(name = {"notification.registration.auto-create-topic", "spring.kafka.admin.auto-create"},
            havingValue = "true", matchIfMissing = true)
    SmartInitializingSingleton createDeviceRegisteredTopic(
            Admin registrationTopicAdmin,
            KafkaAdmin kafkaAdmin,
            @Value("${notification.registration.topic}") String topic,
            @Value("${notification.registration.topic-partitions}") int partitions,
            @Value("${notification.registration.topic-replication-factor}") int replicationFactor,
            @Value("${spring.kafka.admin.fail-fast:false}") boolean failFast) {
        var newTopic = TopicBuilder.name(topic).partitions(partitions).replicas(replicationFactor).build();
        return () -> {
            try {
                // Changing the partition count can break per-device ordering (ADR 0002).
                registrationTopicAdmin.createTopics(List.of(newTopic)).all()
                        .get(kafkaAdmin.getOperationTimeout(), TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while provisioning the DeviceRegistered topic", exception);
            } catch (ExecutionException | TimeoutException exception) {
                if (exception.getCause() instanceof TopicExistsException) {
                    return;
                }
                if (failFast) {
                    throw new IllegalStateException("Could not provision the DeviceRegistered topic", exception);
                }
                LOGGER.error("Could not provision the DeviceRegistered topic", exception);
            }
        };
    }
}
