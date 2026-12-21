package org.wiki.source.stream;

import io.spring.streamsource.Source;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter.SseEventBuilder;
import org.wiki.source.engine.SseEngine;
import org.wiki.source.logging.StreamLog;
import org.wiki.source.logging.StreamLogger;
import org.wiki.source.model.SseProperties;

import java.io.IOException;
import java.util.concurrent.Callable;
import java.util.function.Function;

/**
 * The reusable wrapper: call it from any GET or POST handler.
 */
@Component
@EnableConfigurationProperties(SseProperties.class)
public class SseStreamer implements SmartLifecycle {

    private final SseEngine engine;
    private final long timeoutMillis;
    private final SseEngine.Delivery defaultMode;
    private volatile boolean running;

    public SseStreamer(SseProperties p) {
        this.engine = new SseEngine(p.maxConnection(), p.queueCapacity(), p.heartbeatInterval());
        this.timeoutMillis = p.maxDuration().toMillis();
        this.defaultMode = p.defaultMode();
    }

    /**
     * Every stream gets lifecycle logs; @StreamLog adds a name and optional per-item lines.
     */
    private static StreamLogger logger(HttpServletRequest request, SseEngine.Delivery delivery) {
        StreamLog config = request.getAttribute(HandlerMapping.BEST_MATCHING_HANDLER_ATTRIBUTE)
                instanceof HandlerMethod handler ? handler.getMethodAnnotation(StreamLog.class) : null;
        String name = config != null ? config.value() : request.getMethod() + " " + request.getRequestURI();
        return new StreamLogger(name, delivery, config != null && config.items());
    }

    public <T> ResponseEntity<SseEmitter> stream(
            Callable<? extends Source<T>> opener,
            Function<? super T, SseEventBuilder> mapper
    ) {
        return stream(opener, mapper, () -> {
        });
    }

    /**
     * onCancel: for sources that ignore interrupts (Process.destroy, Statement.cancel, close a stream).
     */
    public <T> ResponseEntity<SseEmitter> stream(
            Callable<? extends Source<T>> opener,
            Function<? super T, SseEventBuilder> mapper,
            Runnable onCancel
    ) {
        var request = ((ServletRequestAttributes) RequestContextHolder.currentRequestAttributes()).getRequest();
        var delivery = delivery(request);
        var logger = logger(request, delivery);
        var emitter = new SseEmitter(timeoutMillis);
        var session = engine.newSession(opener, mapper, onCancel, new EmitterOutput(emitter), logger, delivery);
        if (session == null) {
            LoggerFactory.getLogger("sse.stream").warn("rejected {} {}: activeStreams={}",
                    request.getMethod(), request.getRequestURI(), engine.activeStreams());
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Too many streams");
        }
        emitter.onCompletion(session::stop);
        emitter.onError(ex -> session.stop());
        emitter.onTimeout(() -> {
            session.stop();
            emitter.complete();
        });
        session.start();
        return ResponseEntity.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .cacheControl(CacheControl.noCache())
                .header("X-Sse-Mode", delivery.name())
                .header("X-Accel-Buffering", "no") // stop nginx buffering
                .body(emitter);
    }

    /**
     * The client chooses per request: ?mode=strict or ?mode=buffered. Without it, sse.default-mode applies.
     */
    private SseEngine.Delivery delivery(HttpServletRequest request) {
        String mode = request.getParameter("mode");
        if (mode == null) return defaultMode;
        if (mode.equalsIgnoreCase("buffered")) return SseEngine.Delivery.BUFFERED;
        if (mode.equalsIgnoreCase("strict")) return SseEngine.Delivery.STRICT;
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "mode must be buffered or strict");
    }

    public int activeStreams() {
        return engine.activeStreams();
    }

    // Default phase stops before the web server, so open streams don't stall graceful shutdown.
    @Override
    public void start() {
        engine.open();
        running = true;
    }

    @Override
    public void stop() {
        engine.shutdown();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private record EmitterOutput(SseEmitter emitter) implements SseEngine.Output<SseEventBuilder> {
        public void data(SseEventBuilder event) throws IOException {
            emitter.send(event);
        }

        public void heartbeat() throws IOException {
            emitter.send(SseEmitter.event().comment("hb"));
        }

        public void done() throws IOException {
            emitter.send(SseEmitter.event().name("done").data(""));
        }

        public void failed() throws IOException {
            // no exception details to the client
            emitter.send(SseEmitter.event().name("stream-error").data("stream failed"));
        }

        public void close() {
            emitter.complete();
        }
    }
}