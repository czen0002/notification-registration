package com.czen0002.notificationregistration;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.kafka.autoconfigure.SslBundleSslEngineFactory;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslStoreBundle;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mockStatic;

class DeviceRegistrationTopicConfigurationTests {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void topicAdminUsesAGivenProducerSslProfile(boolean useSslBundle) {
        var kafkaAdmin = new KafkaAdmin(Map.of(
                "bootstrap.servers", List.of("localhost:9092"),
                "security.protocol", "PLAINTEXT",
                "ssl.truststore.location", "/path/to/admin.truststore",
                "default.api.timeout.ms", 1500));
        Map<String, Object> sslProfile = useSslBundle
                ? Map.of(
                        "ssl.engine.factory.class", SslBundleSslEngineFactory.class,
                        SslBundle.class.getName(), SslBundle.of(SslStoreBundle.NONE))
                : Map.of(
                        "ssl.truststore.type", "PEM",
                        "ssl.truststore.certificates", "producer-trust-certificate");
        var producerFactory = new DefaultKafkaProducerFactory<>(Map.of(
                "bootstrap.servers", List.of("localhost:9093"),
                "security.protocol", "SSL",
                "acks", "all"));
        producerFactory.updateConfigs(sslProfile);

        try (var adminFactory = mockStatic(Admin.class)) {
            new DeviceRegistrationTopicConfiguration().registrationTopicAdmin(kafkaAdmin, producerFactory, false);

            var settings = ArgumentCaptor.<Map<String, Object>>captor();
            adminFactory.verify(() -> Admin.create(settings.capture()));
            assertThat(settings.getValue())
                    .containsEntry("bootstrap.servers", List.of("localhost:9093"))
                    .containsEntry("security.protocol", "SSL")
                    .containsEntry("default.api.timeout.ms", 1500)
                    .containsAllEntriesOf(sslProfile)
                    .doesNotContainKeys("ssl.truststore.location", "acks");
        }
    }
}
