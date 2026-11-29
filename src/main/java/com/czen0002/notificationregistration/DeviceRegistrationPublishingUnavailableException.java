package com.czen0002.notificationregistration;

public class DeviceRegistrationPublishingUnavailableException extends RuntimeException {

    public DeviceRegistrationPublishingUnavailableException(Throwable cause) {
        super("Device Registration publishing is unavailable", cause);
    }
}
