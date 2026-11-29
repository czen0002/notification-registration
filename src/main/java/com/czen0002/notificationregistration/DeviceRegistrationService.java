package com.czen0002.notificationregistration;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.LoggingEventBuilder;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class DeviceRegistrationService {

    private static final Logger LOGGER = LoggerFactory.getLogger(DeviceRegistrationService.class);

    private final KafkaTemplate<String, DeviceRegistered> kafkaTemplate;
    private final Admin registrationTopicAdmin;
    private final String topic;
    private final boolean autoCreateTopic;
    private final int topicLookupTimeoutMs;
    private final long publishTimeoutMs;

    public DeviceRegistrationService(
            KafkaTemplate<String, DeviceRegistered> kafkaTemplate,
            @Lazy Admin registrationTopicAdmin,
            @Value("${notification.registration.topic}") String topic,
            @Value("${notification.registration.auto-create-topic}") boolean autoCreateTopic,
            @Value("${notification.registration.topic-lookup-timeout-ms}") int topicLookupTimeoutMs,
            @Value("${notification.registration.publish-timeout-ms}") long publishTimeoutMs) {
        this.kafkaTemplate = kafkaTemplate;
        this.registrationTopicAdmin = registrationTopicAdmin;
        this.topic = topic;
        this.autoCreateTopic = autoCreateTopic;
        this.topicLookupTimeoutMs = topicLookupTimeoutMs;
        this.publishTimeoutMs = publishTimeoutMs;
    }

    public RegistrationMetadata register(DeviceRegistration registration) {
        var event = new DeviceRegistered(UUID.randomUUID(), Instant.now(), registration.userId(),
                registration.deviceId(), registration.pushToken(), registration.platform());

        try {
            if (!autoCreateTopic) {
                var options = new DescribeTopicsOptions().timeoutMs(topicLookupTimeoutMs);
                registrationTopicAdmin.describeTopics(List.of(topic), options).allTopicNames()
                        .get(topicLookupTimeoutMs, TimeUnit.MILLISECONDS);
            }
            kafkaTemplate.send(topic, event.deviceId(), event).get(publishTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw unavailable(event, exception);
        } catch (ExecutionException | TimeoutException | KafkaException
                | org.springframework.kafka.KafkaException | BeanCreationException exception) {
            throw unavailable(event, exception);
        }

        withCorrelationFields(LOGGER.atInfo(), event).log("Published DeviceRegistered event");
        return new RegistrationMetadata(event.eventId(), event.occurredAt());
    }

    private DeviceRegistrationPublishingUnavailableException unavailable(DeviceRegistered event, Exception cause) {
        withCorrelationFields(LOGGER.atWarn(), event).log("Failed to publish DeviceRegistered event");
        return new DeviceRegistrationPublishingUnavailableException(cause);
    }

    private static LoggingEventBuilder withCorrelationFields(LoggingEventBuilder log, DeviceRegistered event) {
        return log.addKeyValue("eventId", event.eventId())
                .addKeyValue("userId", event.userId())
                .addKeyValue("deviceId", event.deviceId())
                .addKeyValue("platform", event.platform());
    }

    public record RegistrationMetadata(UUID eventId, Instant occurredAt) {
    }
}
