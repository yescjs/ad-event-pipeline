package com.example.adevent.app.adapter.out.persistence;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.port.EventStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 임시 인메모리 저장소 — Day 5에서 ClickHouseEventStorage로 교체 예정.
 *
 * 편의점 비유: "임시 창고에 택배를 쌓아놓기"
 * → 아직 진짜 배송 트럭(ClickHouse)이 안 왔으니, 창고에 모아두고 개수만 확인.
 * → Day 5에서 진짜 트럭이 오면 이 임시 창고는 제거.
 */
@Component
public class InMemoryEventStorage implements EventStorage {

    private static final Logger log = LoggerFactory.getLogger(InMemoryEventStorage.class);

    private final List<AdEvent> stored = Collections.synchronizedList(new ArrayList<>());

    @Override
    public void bulkInsert(List<AdEvent> events) {
        stored.addAll(events);
        log.info("[InMemory] Stored {} events (total: {})", events.size(), stored.size());
    }

    /** 저장된 전체 이벤트 수 (테스트/검증용). */
    public int totalCount() {
        return stored.size();
    }

    /** 저장된 이벤트 목록 (테스트용). */
    public List<AdEvent> getAll() {
        return List.copyOf(stored);
    }

    /** 초기화 (테스트용). */
    public void clear() {
        stored.clear();
    }
}
