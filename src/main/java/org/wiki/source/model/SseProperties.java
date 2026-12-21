package org.wiki.source.model;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.wiki.source.engine.SseEngine;

import java.time.Duration;

@ConfigurationProperties("sse")
public record SseProperties(
        @DefaultValue("1000") int maxConnection,      // "1_000" fails to convert
        @DefaultValue("256") int queueCapacity,       // per stream
        @DefaultValue("15000") long heartbeatInterval, // millis
        @DefaultValue("30m") Duration maxDuration,
        @DefaultValue("buffered") SseEngine.Delivery defaultMode
) {
    public SseProperties {
        if (maxConnection < 1 || queueCapacity < 1 || heartbeatInterval < 1 || !maxDuration.isPositive()) {
            throw new IllegalArgumentException("sse.* values must be positive");
        }
    }
}