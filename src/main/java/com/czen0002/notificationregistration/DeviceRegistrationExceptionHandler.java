package com.czen0002.notificationregistration;

import java.net.URI;
import java.util.stream.Collectors;

import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;

@RestControllerAdvice(assignableTypes = DeviceRegistrationController.class)
class DeviceRegistrationExceptionHandler {

    @ExceptionHandler(MissingRequestHeaderException.class)
    ResponseEntity<ProblemDetail> missingHeader(MissingRequestHeaderException exception) {
        return problem(HttpStatus.BAD_REQUEST, exception.getHeaderName() + " header is required.");
    }

    @ExceptionHandler(DeviceRegistrationController.RepeatedUserIdHeaderException.class)
    ResponseEntity<ProblemDetail> repeatedUserIdHeader() {
        return problem(HttpStatus.BAD_REQUEST,
                DeviceRegistrationController.USER_ID_HEADER + " header must appear exactly once.");
    }

    @ExceptionHandler(HandlerMethodValidationException.class)
    ResponseEntity<ProblemDetail> invalidInput(HandlerMethodValidationException exception) {
        String detail = exception.getAllErrors().stream()
                .map(error -> {
                    String field = error instanceof FieldError fieldError
                            ? fieldError.getField() : DeviceRegistrationController.USER_ID_HEADER;
                    return field + " " + error.getDefaultMessage();
                })
                .collect(Collectors.joining(". ", "", "."));
        return problem(exception.getStatusCode(), detail);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<ProblemDetail> unreadableBody() {
        return problem(HttpStatus.BAD_REQUEST,
                "Request body must be valid JSON with string deviceId, pushToken, and platform fields.");
    }

    @ExceptionHandler(DeviceRegistrationWebConfiguration.InvalidPlatformException.class)
    ResponseEntity<ProblemDetail> invalidPlatform() {
        return problem(HttpStatus.BAD_REQUEST, "platform must be IOS or ANDROID.");
    }

    @ExceptionHandler(DeviceRegistrationPublishingUnavailableException.class)
    ResponseEntity<ProblemDetail> unavailable() {
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "Device Registration publishing is unavailable.");
    }

    private static ResponseEntity<ProblemDetail> problem(HttpStatusCode status, String detail) {
        var problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setType(URI.create("about:blank"));
        return ResponseEntity.status(status)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(problem);
    }
}
