package com.example.adevent.app.service;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.port.EventStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * 이벤트 배치 누적기 — 100건 모이면 한 번에 저장.
 *
 * 편의점 비유: "배송 카트".
 * - 택배를 1건씩 배송하면 비효율 (DB에 1건씩 INSERT → 느림)
 * - 카트에 100건 모았다가 한 번에 배송 (배치 INSERT → 빠름)
 *
 * 트리거 조건:
 * - 카트에 100건 차면 → 즉시 배송
 * - 아직 100건 안 됐어도 → Consumer가 poll 완료 시 flush 호출 가능
 */
@Component
public class EventBatchAccumulator {

    private static final Logger log = LoggerFactory.getLogger(EventBatchAccumulator.class);

    private final EventStorage storage;
    private final int batchSize;
    private final List<AdEvent> buffer = new ArrayList<>();

    public EventBatchAccumulator(
            EventStorage storage,
            @Value("${app.batch.size:100}") int batchSize) {
        this.storage = storage;
        this.batchSize = batchSize;
    }

    /**
     * 이벤트 1건 추가. batchSize 도달 시 자동 flush.
     */
    public synchronized void add(AdEvent event) {
        buffer.add(event);
        if (buffer.size() >= batchSize) {
            flush();
        }
    }

    /**
     * 현재 버퍼에 쌓인 이벤트를 모두 저장소에 적재.
     * Consumer가 poll 완료 시 잔여분 flush 용도로도 사용.
     */
    public synchronized void flush() {
        if (buffer.isEmpty()) return;

        List<AdEvent> snapshot = new ArrayList<>(buffer);
        buffer.clear();

        log.info("Flushing {} events to storage", snapshot.size());
        storage.bulkInsert(snapshot);
    }

    /**
     * 현재 버퍼 크기 (테스트용).
     */
    public synchronized int bufferSize() {
        return buffer.size();
    }
}
