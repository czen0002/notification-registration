package com.czen0002.notificationregistration;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=127.0.0.1:1",
        "notification.registration.auto-create-topic=false",
        "KAFKA_PRODUCER_MAX_BLOCK_MS=250",
        "KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS=500",
        "KAFKA_PRODUCER_REQUEST_TIMEOUT_MS=200",
        "notification.registration.publish-timeout-ms=700",
        "logging.level.root=WARN",
        "logging.level.org.springframework.kafka.core.KafkaTemplate=TRACE",
        "logging.level.org.apache.kafka.clients.producer.KafkaProducer=TRACE"
})
@EmbeddedKafka(bootstrapServersProperty = "notification.registration.test.embedded-bootstrap-servers")
@AutoConfigureMockMvc
@ExtendWith(OutputCaptureExtension.class)
class DeviceRegistrationKafkaUnavailableTests {

    @Autowired
    private MockMvc mvc;

    @Test
    void returnsServiceUnavailableWithinTheTimeBudgetWhenKafkaIsUnreachable(CapturedOutput output) {
        assertTimeout(Duration.ofSeconds(2), () -> mvc.perform(post("/api/v1/registrations")
                        .header("X-User-Id", "user-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"deviceId":"device-123","pushToken":"sensitive-push-token","platform":"ANDROID"}
                                """))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("about:blank"))
                .andExpect(jsonPath("$.title").value("Service Unavailable"))
                .andExpect(jsonPath("$.status").value(503))
                .andExpect(jsonPath("$.instance").value("/api/v1/registrations"))
                .andExpect(jsonPath("$.detail").isNotEmpty()));

        assertThat(output.getAll()).doesNotContain("sensitive-push-token");
        assertThat(output.getAll().lines().filter(line -> line.contains("Failed to publish DeviceRegistered event")))
                .singleElement().asString()
                .contains("eventId=", "userId=user-123", "deviceId=device-123", "platform=ANDROID");
    }
}
