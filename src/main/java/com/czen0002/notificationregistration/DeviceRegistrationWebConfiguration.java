package com.czen0002.notificationregistration;

import java.io.IOException;
import java.util.Map;

import org.jspecify.annotations.Nullable;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.ResolvableType;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverters;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import tools.jackson.databind.exc.MismatchedInputException;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
class DeviceRegistrationWebConfiguration implements WebMvcConfigurer {

    private final JsonMapper jsonMapper;

    DeviceRegistrationWebConfiguration(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    @Override
    public void configureMessageConverters(HttpMessageConverters.ServerBuilder builder) {
        builder.addCustomConverter(new JacksonJsonHttpMessageConverter(jsonMapper) {

            @Override
            public boolean canRead(ResolvableType type, @Nullable MediaType mediaType) {
                return type.toClass() == DeviceRegistrationController.RegistrationRequest.class
                        && super.canRead(type, mediaType);
            }

            @Override
            public boolean canWrite(ResolvableType type, Class<?> valueClass, @Nullable MediaType mediaType) {
                return false;
            }

            @Override
            public Object read(ResolvableType type, HttpInputMessage message, @Nullable Map<String, Object> hints)
                    throws IOException {
                try {
                    return super.read(type, message, hints);
                } catch (HttpMessageNotReadableException exception) {
                    // Spring MVC can log parse failures before invoking controller advice.
                    if (exception.getCause() instanceof MismatchedInputException mismatch
                            && mismatch.getTargetType() == Platform.class) {
                        throw new InvalidPlatformException(message);
                    }
                    throw new HttpMessageNotReadableException("Invalid Device Registration JSON", message);
                }
            }
        });
    }

    static final class InvalidPlatformException extends HttpMessageNotReadableException {

        InvalidPlatformException(HttpInputMessage message) {
            super("Invalid Device Registration platform", message);
        }
    }
}
