package com.czen0002.notificationregistration;

public record DeviceRegistration(String userId, String deviceId, String pushToken, Platform platform) {

    @Override
    public String toString() {
        return "DeviceRegistration[deviceId=" + deviceId + "]";
    }
}
