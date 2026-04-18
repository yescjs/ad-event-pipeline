package com.example.adevent.app.adapter.in.web;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.event.DeviceType;
import com.example.adevent.domain.event.EventType;
import com.example.adevent.app.service.AdEventService;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * 광고 이벤트 수신 REST API.
 *
 * 편의점 비유: "접수 창구 — 고객이 택배를 가져오는 곳"
 *
 * POST /events/click      → 클릭 이벤트 접수
 * POST /events/impression  → 노출 이벤트 접수
 *
 * 응답: 202 Accepted (접수만 하고 처리는 나중에)
 */
@RestController
@RequestMapping("/events")
public class AdEventController {

    private final AdEventService service;

    public AdEventController(AdEventService service) {
        this.service = service;
    }

    @PostMapping("/click")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void postClick(@RequestBody EventRequest req) {
        service.send(req.toDomain(EventType.CLICK));
    }

    @PostMapping("/impression")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void postImpression(@RequestBody EventRequest req) {
        service.send(req.toDomain(EventType.IMPRESSION));
    }

    /**
     * 요청 바디 DTO.
     * 클라이언트가 보내는 JSON:
     * {
     *   "campaign_id": 100,
     *   "user_id": 1,
     *   "ad_unit_id": 50,
     *   "device_type": "MOBILE",
     *   "country_code": "KR",
     *   "revenue": 0.50
     * }
     */
    record EventRequest(
        @JsonProperty("campaign_id") long campaignId,
        @JsonProperty("user_id") long userId,
        @JsonProperty("ad_unit_id") long adUnitId,
        @JsonProperty("device_type") DeviceType deviceType,
        @JsonProperty("country_code") String countryCode,
        @JsonProperty("revenue") BigDecimal revenue
    ) {
        AdEvent toDomain(EventType type) {
            return AdEvent.builder()
                .eventId(UUID.randomUUID())
                .campaignId(campaignId)
                .userId(userId)
                .eventType(type)
                .eventTime(Instant.now())
                .adUnitId(adUnitId)
                .deviceType(deviceType)
                .countryCode(countryCode)
                .revenue(revenue)
                .build();
        }
    }
}
