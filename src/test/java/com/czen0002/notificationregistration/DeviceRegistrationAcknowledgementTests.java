package com.czen0002.notificationregistration;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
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

    @Mock
    private CompletableFuture<SendResult<String, DeviceRegistered>> acknowledgement;

    @Test
    void grantsTheFullAcknowledgementTimeoutAfterCheckingTheManagedTopic() throws Exception {
        var descriptions = mock(DescribeTopicsResult.class);
        when(registrationTopicAdmin.describeTopics(eq(List.of(TOPIC)), any(DescribeTopicsOptions.class)))
                .thenReturn(descriptions);
        when(descriptions.allTopicNames()).thenReturn(KafkaFuture.completedFuture(
                Map.of(TOPIC, new TopicDescription(TOPIC, false, List.of()))));
        when(acknowledgement.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            long timeout = invocation.getArgument(0);
            TimeUnit unit = invocation.getArgument(1);
            assertThat(unit.toNanos(timeout)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(3500));
            return null;
        });
        when(kafkaTemplate.send(eq(TOPIC), eq(REGISTRATION.deviceId()), any(DeviceRegistered.class)))
                .thenReturn(acknowledgement);
        var service = new DeviceRegistrationService(kafkaTemplate, registrationTopicAdmin, TOPIC, false, 250, 3500);

        assertThat(service.register(REGISTRATION).eventId()).isNotNull();
    }

    @Test
    void failsWhenKafkaDoesNotAcknowledgeBeforeTheGuardTimeout() {
        when(kafkaTemplate.send(eq(TOPIC), eq(REGISTRATION.deviceId()), any(DeviceRegistered.class)))
                .thenReturn(new CompletableFuture<>());
        var service = new DeviceRegistrationService(kafkaTemplate, registrationTopicAdmin, TOPIC, true, 250, 25);

        assertThatThrownBy(() -> service.register(REGISTRATION))
                .isInstanceOf(DeviceRegistrationPublishingUnavailableException.class)
                .hasCauseInstanceOf(TimeoutException.class);
    }

    @Test
    void preservesInterruptStatusWhenTheAcknowledgementWaitIsInterrupted() {
        when(kafkaTemplate.send(eq(TOPIC), eq(REGISTRATION.deviceId()), any(DeviceRegistered.class)))
                .thenReturn(new CompletableFuture<>());
        var service = new DeviceRegistrationService(kafkaTemplate, registrationTopicAdmin, TOPIC, true, 250, 25);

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
