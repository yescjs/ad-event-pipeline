package com.example.adevent.domain.port;

import java.util.UUID;

public interface FailedEventLogger {
    void log(UUID eventId, String topic, String errorMessage, int retryCount);
}
