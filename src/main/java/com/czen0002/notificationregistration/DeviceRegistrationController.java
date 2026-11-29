package com.czen0002.notificationregistration;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.annotation.JsonDeserialize;

@RestController
class DeviceRegistrationController {

    static final String USER_ID_HEADER = "X-User-Id";

    private final DeviceRegistrationService service;

    DeviceRegistrationController(DeviceRegistrationService service) {
        this.service = service;
    }

    @PostMapping(path = "/api/v1/registrations", consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.ACCEPTED)
    DeviceRegistrationService.RegistrationMetadata register(
            @RequestHeader(USER_ID_HEADER) @NotBlank @Size(max = 128) String userId,
            @RequestHeader HttpHeaders headers,
            @Valid @RequestBody RegistrationRequest request) {
        if (headers.getOrEmpty(USER_ID_HEADER).size() != 1) {
            throw new RepeatedUserIdHeaderException();
        }
        return service.register(new DeviceRegistration(
                userId, request.deviceId(), request.pushToken(), request.platform()));
    }

    static final class RepeatedUserIdHeaderException extends RuntimeException {
    }

    record RegistrationRequest(
            @JsonDeserialize(using = StrictStringDeserializer.class) @NotBlank @Size(max = 128) String deviceId,
            @JsonDeserialize(using = StrictStringDeserializer.class) @NotBlank @Size(max = 512) String pushToken,
            @JsonDeserialize(using = StrictPlatformDeserializer.class) @NotNull Platform platform) {

        @Override
        public String toString() {
            // Spring MVC can log the decoded body at DEBUG or TRACE.
            return "RegistrationRequest";
        }
    }

    static class StrictStringDeserializer extends ValueDeserializer<String> {

        @Override
        public String deserialize(JsonParser parser, DeserializationContext context) {
            if (parser.hasToken(JsonToken.VALUE_STRING)) {
                return parser.getString();
            }
            return context.reportInputMismatch(String.class, "Expected a JSON string");
        }
    }

    static class StrictPlatformDeserializer extends ValueDeserializer<Platform> {

        @Override
        public Platform deserialize(JsonParser parser, DeserializationContext context) {
            if (parser.hasToken(JsonToken.VALUE_STRING)) {
                String name = parser.getString();
                for (Platform platform : Platform.values()) {
                    if (platform.name().equals(name)) {
                        return platform;
                    }
                }
            }
            return context.reportInputMismatch(Platform.class, "Expected a Platform name");
        }
    }
}
