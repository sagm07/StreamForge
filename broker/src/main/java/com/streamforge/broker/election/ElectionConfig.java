package com.streamforge.broker.election;

public record ElectionConfig(
        int heartbeatIntervalMs,
        int electionTimeoutMinMs,
        int electionTimeoutMaxMs
) {

    public static final ElectionConfig DEFAULT = new ElectionConfig(500, 1500, 3000);

    public ElectionConfig {
        if (heartbeatIntervalMs <= 0) throw new IllegalArgumentException("heartbeatIntervalMs must be positive");
        if (electionTimeoutMinMs <= heartbeatIntervalMs) throw new IllegalArgumentException("electionTimeoutMin must exceed heartbeatInterval");
        if (electionTimeoutMaxMs < electionTimeoutMinMs) throw new IllegalArgumentException("electionTimeoutMax must be >= electionTimeoutMin");
    }
}
