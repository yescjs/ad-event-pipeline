package com.example.adevent.domain.port;

import com.example.adevent.domain.event.AdEvent;
import java.util.List;

public interface EventStorage {
    void bulkInsert(List<AdEvent> events);
}
