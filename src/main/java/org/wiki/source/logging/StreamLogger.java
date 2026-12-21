
package org.wiki.source.logging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;
import org.wiki.source.engine.SseEngine;

import java.util.UUID;

public final class StreamLogger implements SseEngine.Listener {

    private static final Logger LOG = LoggerFactory.getLogger("sse.stream");

    private final String name;
    private final String id;
    private final SseEngine.Delivery delivery;
    private final boolean items;

    private final long startNanos = System.nanoTime();

    public StreamLogger(String name, SseEngine.Delivery delivery, boolean items) {
        this.name = name;
        this.id = UUID.randomUUID()
                .toString()
                .substring(0, 8);
        this.delivery = delivery;
        this.items = items;
    }

    private String context() {
        return "stream=" + name
                + " id=" + id
                + " delivery=" + delivery;
    }

    private String thread() {
        return Thread.currentThread().getName();
    }

    @Override
    public void opened() {
        LOG.info("[{}] [thread={}] [stage=LIFECYCLE] OPENED", context(), thread());
    }

    @Override
    public void produced(long seq) {
        if (!items) return;
        LOG.info("[{}] [thread={}] [stage=PRODUCER] PRODUCED event={}", context(), thread(), seq);
    }

    @Override
    public void consumed(long seq) {
        if (!items) return;
        LOG.info("[{}] [thread={}] [stage=CONSUMER] CONSUMED event={}", context(), thread(), seq);
    }

    @Override
    public void closed(SseEngine.Outcome outcome, long produced, long consumed) {
        Level level = outcome == SseEngine.Outcome.FAILED ? Level.WARN : Level.INFO;
        long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
        LOG.atLevel(level).log(
                "[{}] [thread={}] [stage=LIFECYCLE] CLOSED outcome={} produced={} consumed={} pending={} duration={}ms",
                context(), thread(), outcome, produced, consumed, produced - consumed, elapsedMillis
        );
    }
}
