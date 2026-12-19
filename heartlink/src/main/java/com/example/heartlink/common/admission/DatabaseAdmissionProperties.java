package com.example.heartlink.common.admission;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.db-admission")
public record DatabaseAdmissionProperties(boolean enabled, int reservedNonSwipeSlots) {

    public DatabaseAdmissionProperties {
        if (reservedNonSwipeSlots < 1) {
            throw new IllegalArgumentException("app.db-admission.reserved-non-swipe-slots must be at least 1");
        }
    }
}
