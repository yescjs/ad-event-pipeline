package com.example.adevent.domain.port;

import com.example.adevent.domain.event.AdEvent;

public interface EventPublisher {
    void publish(AdEvent event);
}
