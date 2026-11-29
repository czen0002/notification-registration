package com.czen0002.notificationregistration;

import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = DeviceRegistrationController.class, properties = {
        "logging.level.org.springframework.web.method.HandlerMethod=DEBUG",
        "logging.level.org.springframework.web.servlet.mvc.method.annotation.ExceptionHandlerExceptionResolver=DEBUG"
})
@ExtendWith(OutputCaptureExtension.class)
class DeviceRegistrationControllerTests {

    private static final String PATH = "/api/v1/registrations";
    private static final String USER_HEADER = "X-User-Id";
    private static final String VALID_BODY = """
            {"deviceId":"device-123","pushToken":"sensitive-push-token","platform":"IOS"}
            """;
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private DeviceRegistrationService service;

    @ParameterizedTest
    @EnumSource(Platform.class)
    void acceptsBothPlatformsAndPreservesOpaqueStringsAtTheirLengthLimits(Platform platform) throws Exception {
        String userId = " ," + "u".repeat(125) + " ";
        String deviceId = " " + "d".repeat(126) + " ";
        String pushToken = " " + "p".repeat(510) + " ";
        var metadata = new DeviceRegistrationService.RegistrationMetadata(
                UUID.fromString("c50da39f-66e6-41a4-91d5-51856ad617ec"), Instant.parse("2026-11-28T00:00:00Z"));
        when(service.register(new DeviceRegistration(userId, deviceId, pushToken, platform))).thenReturn(metadata);
        String body = """
                {"deviceId":"%s","pushToken":"%s","platform":"%s","userId":"untrusted-body-user"}
                """.formatted(deviceId, pushToken, platform);

        mvc.perform(registrationRequest(body).header(USER_HEADER, userId))
                .andExpect(status().isAccepted())
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.eventId").value("c50da39f-66e6-41a4-91d5-51856ad617ec"))
                .andExpect(jsonPath("$.occurredAt").value("2026-11-28T00:00:00Z"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidUserHeaders")
    void rejectsInvalidUserHeader(String scenario, String userId) throws Exception {
        var request = registrationRequest(VALID_BODY);
        if (userId != null) {
            request.header(USER_HEADER, userId);
        }

        expectProblem(mvc.perform(request), HttpStatus.BAD_REQUEST)
                .andExpect(jsonPath("$.detail", containsString(USER_HEADER)));
        verifyNoInteractions(service);
    }

    static Stream<Arguments> invalidUserHeaders() {
        return Stream.of(
                Arguments.of("missing header", null),
                Arguments.of("empty header", ""),
                Arguments.of("whitespace-only header", " \t "),
                Arguments.of("oversized header", "u".repeat(129)));
    }

    @ParameterizedTest
    @MethodSource("repeatedUserHeaders")
    void rejectsRepeatedUserHeaders(String first, String second) throws Exception {
        expectProblem(mvc.perform(registrationRequest(VALID_BODY).header(USER_HEADER, first, second)),
                HttpStatus.BAD_REQUEST)
                .andExpect(jsonPath("$.detail", containsString(USER_HEADER)));
        verifyNoInteractions(service);
    }

    static Stream<Arguments> repeatedUserHeaders() {
        return Stream.of(Arguments.of("", ""), Arguments.of("user-123", "user-456"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidFields")
    void rejectsInvalidBodyField(String scenario, String field, String replacementJson) throws Exception {
        var body = JSON.readTree(VALID_BODY).asObject();
        if (replacementJson == null) {
            body.remove(field);
        } else {
            body.set(field, JSON.readTree(replacementJson));
        }

        expectProblem(mvc.perform(registrationRequest(body.toString()).header(USER_HEADER, "user-123")),
                HttpStatus.BAD_REQUEST)
                .andExpect(jsonPath("$.detail", containsString(field)));
        verifyNoInteractions(service);
    }

    static Stream<Arguments> invalidFields() {
        return Stream.of(
                Arguments.of("missing deviceId", "deviceId", null),
                Arguments.of("null deviceId", "deviceId", "null"),
                Arguments.of("empty deviceId", "deviceId", "\"\""),
                Arguments.of("whitespace-only deviceId", "deviceId", "\"   \""),
                Arguments.of("oversized deviceId", "deviceId", "\"" + "d".repeat(129) + "\""),
                Arguments.of("numeric deviceId", "deviceId", "123"),
                Arguments.of("missing pushToken", "pushToken", null),
                Arguments.of("null pushToken", "pushToken", "null"),
                Arguments.of("empty pushToken", "pushToken", "\"\""),
                Arguments.of("whitespace-only pushToken", "pushToken", "\"   \""),
                Arguments.of("oversized pushToken", "pushToken", "\"" + "p".repeat(513) + "\""),
                Arguments.of("boolean pushToken", "pushToken", "true"),
                Arguments.of("missing platform", "platform", null),
                Arguments.of("null platform", "platform", "null"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"private-platform\"", "\"ios\"", "\" IOS \"", "0"})
    void rejectsInvalidPlatformWithSafeAllowedValues(String platformJson, CapturedOutput output) throws Exception {
        String body = VALID_BODY.replace("\"IOS\"", platformJson);
        expectProblem(mvc.perform(registrationRequest(body).header(USER_HEADER, "user-123")), HttpStatus.BAD_REQUEST)
                .andExpect(jsonPath("$.detail").value("platform must be IOS or ANDROID."));
        verifyNoInteractions(service);
        assertThat(output.getAll()).doesNotContain("private-platform", "sensitive-push-token");
    }

    @Test
    void rejectsMalformedJsonWithoutExposingThePushToken(CapturedOutput output) throws Exception {
        String body = """
                {"deviceId":"device-123","pushToken":sensitivePushToken,"platform":"IOS"}
                """;
        expectProblem(mvc.perform(registrationRequest(body).header(USER_HEADER, "user-123")),
                HttpStatus.BAD_REQUEST)
                .andExpect(content().string(not(containsString("sensitivePushToken"))));

        verifyNoInteractions(service);
        assertThat(output.getAll()).doesNotContain("sensitivePushToken");
    }

    @Test
    void rejectsTrailingJson() throws Exception {
        expectProblem(mvc.perform(registrationRequest(VALID_BODY + "{}").header(USER_HEADER, "user-123")),
                HttpStatus.BAD_REQUEST);
        verifyNoInteractions(service);
    }

    @Test
    void returnsServiceUnavailableWhenPublishingFails() throws Exception {
        when(service.register(any())).thenThrow(
                new DeviceRegistrationPublishingUnavailableException(new IllegalStateException("private Kafka detail")));

        expectProblem(mvc.perform(registrationRequest(VALID_BODY).header(USER_HEADER, "user-123")),
                HttpStatus.SERVICE_UNAVAILABLE)
                .andExpect(content().string(not(containsString("private Kafka detail"))));
    }

    private static MockHttpServletRequestBuilder registrationRequest(String body) {
        return post(PATH).contentType(MediaType.APPLICATION_JSON).accept(MediaType.APPLICATION_JSON).content(body);
    }

    private static ResultActions expectProblem(ResultActions result, HttpStatus expectedStatus) throws Exception {
        return result.andExpect(status().is(expectedStatus.value()))
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("about:blank"))
                .andExpect(jsonPath("$.title").value(expectedStatus.getReasonPhrase()))
                .andExpect(jsonPath("$.status").value(expectedStatus.value()))
                .andExpect(jsonPath("$.instance").value(PATH))
                .andExpect(jsonPath("$.detail").isNotEmpty());
    }
}
