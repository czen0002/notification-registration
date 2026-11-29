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
import org.springframework.boot.ssl.SslBundle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ProducerFactory;

@Configuration(proxyBeanMethods = false)
class DeviceRegistrationTopicConfiguration {

    private static final Logger LOGGER = LoggerFactory.getLogger(DeviceRegistrationTopicConfiguration.class);

    @Bean
    @Lazy
    Admin registrationTopicAdmin(
            KafkaAdmin kafkaAdmin,
            ProducerFactory<?, ?> producerFactory,
            @Value("${notification.registration.auto-create-topic}") boolean autoCreateTopic) {
        var properties = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        var producerProperties = producerFactory.getConfigurationProperties();
        var producerBootstrap = producerProperties.get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG);
        if (producerBootstrap != null) {
            properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, producerBootstrap);
        }

        // The managed-topic check uses the producer's security profile as a unit.
        if (!autoCreateTopic) {
            properties.keySet().removeIf(DeviceRegistrationTopicConfiguration::isSecurityProperty);
            producerProperties.forEach((name, value) -> {
                if (isSecurityProperty(name)) {
                    properties.put(name, value);
                }
            });
        }
        return Admin.create(properties);
    }

    private static boolean isSecurityProperty(String name) {
        return SslBundle.class.getName().equals(name)
                || (AdminClientConfig.configNames().contains(name)
                && (name.startsWith("security.") || name.startsWith("ssl.") || name.startsWith("sasl.")));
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
