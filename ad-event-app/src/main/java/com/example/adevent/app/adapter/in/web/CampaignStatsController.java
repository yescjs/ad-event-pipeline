package com.example.adevent.app.adapter.in.web;

import com.example.adevent.app.service.CampaignStatsService;
import com.example.adevent.domain.stats.CampaignCtr;
import com.example.adevent.domain.stats.HourlyStats;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

/**
 * 캠페인 통계 조회 API.
 *
 * 편의점 비유: "점장에게 오늘 캠페인별 클릭률 알려주는 창구"
 *
 * 예시:
 *   GET /campaigns/100/stats?from=2026-04-21T00:00:00Z&to=2026-04-21T23:00:00Z
 *   GET /campaigns/100/ctr?from=2026-04-21T00:00:00Z&to=2026-04-21T23:00:00Z
 *
 * @DateTimeFormat(iso=DATE_TIME): Instant 파라미터를 ISO-8601 문자열로 자동 변환.
 */
@RestController
@RequestMapping("/campaigns/{id}")
public class CampaignStatsController {

    private final CampaignStatsService service;

    public CampaignStatsController(CampaignStatsService service) {
        this.service = service;
    }

    @GetMapping("/stats")
    public List<HourlyStats> stats(
            @PathVariable("id") long campaignId,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        return service.getHourlyStats(campaignId, from, to);
    }

    @GetMapping("/ctr")
    public List<CampaignCtr> ctr(
            @PathVariable("id") long campaignId,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        return service.getCtr(campaignId, from, to);
    }
}
