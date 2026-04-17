package com.example.adevent.domain.campaign;

import java.time.Instant;

public record Campaign(
    long id,
    String name,
    long advertiserId,
    CampaignStatus status,
    Instant createdAt,
    Instant updatedAt
) {
    public Campaign {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("campaign name must not be blank");
        }
    }

    public Campaign activate() {
        return new Campaign(id, name, advertiserId, CampaignStatus.ACTIVE, createdAt, Instant.now());
    }

    public Campaign pause() {
        return new Campaign(id, name, advertiserId, CampaignStatus.PAUSED, createdAt, Instant.now());
    }
}
