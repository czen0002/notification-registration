package com.czen0002.notificationregistration;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DeviceRegistrationAcknowledgementTests {

    private static final String TOPIC = "registration-test-topic";
    private static final DeviceRegistration REGISTRATION =
            new DeviceRegistration("user-123", "device-123", "sensitive-push-token", Platform.IOS);

    @Mock
    private KafkaTemplate<String, DeviceRegistered> kafkaTemplate;

    @Mock
    private Admin registrationTopicAdmin;

    @Test
    void failsWhenKafkaDoesNotAcknowledgeBeforeTheGuardTimeout() {
        when(kafkaTemplate.send(eq(TOPIC), eq(REGISTRATION.deviceId()), any(DeviceRegistered.class)))
                .thenReturn(new CompletableFuture<>());
        var service = new DeviceRegistrationService(kafkaTemplate, registrationTopicAdmin, TOPIC, true, 25);

        assertThatThrownBy(() -> service.register(REGISTRATION))
                .isInstanceOf(DeviceRegistrationPublishingUnavailableException.class)
                .hasCauseInstanceOf(TimeoutException.class);
    }

    @Test
    void preservesInterruptStatusWhenTheAcknowledgementWaitIsInterrupted() {
        when(kafkaTemplate.send(eq(TOPIC), eq(REGISTRATION.deviceId()), any(DeviceRegistered.class)))
                .thenReturn(new CompletableFuture<>());
        var service = new DeviceRegistrationService(kafkaTemplate, registrationTopicAdmin, TOPIC, true, 25);

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> service.register(REGISTRATION))
                    .isInstanceOf(DeviceRegistrationPublishingUnavailableException.class)
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
