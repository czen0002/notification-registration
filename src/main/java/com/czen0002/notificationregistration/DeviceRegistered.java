package com.czen0002.notificationregistration;

import java.time.Instant;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

public record DeviceRegistered(
        UUID eventId,
        @JsonFormat(shape = JsonFormat.Shape.STRING) Instant occurredAt,
        String userId,
        String deviceId,
        String pushToken,
        Platform platform) {

    @JsonProperty("eventType")
    public String eventType() {
        return "DeviceRegistered";
    }

    @JsonProperty("schemaVersion")
    public int schemaVersion() {
        return 1;
    }

    @Override
    public String toString() {
        // Kafka's diagnostic logs can render the event via ProducerRecord.toString().
        return "DeviceRegistered[eventId=" + eventId + "]";
    }
}
