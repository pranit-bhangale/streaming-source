package org.wiki.source.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.wiki.source.logging.StreamLog;
import org.wiki.source.sse.Sources;
import org.wiki.source.stream.SseStreamer;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.IntStream;

@RestController
@RequestMapping("/stream")
class StreamingController {

    private final SseStreamer sse;

    StreamingController(SseStreamer sse) {
        this.sse = sse;
    }

    @StreamLog("numbers")
    @GetMapping("/numbers")
    ResponseEntity<SseEmitter> numbers(
            @RequestHeader(value = "Last-Event-ID", defaultValue = "0") int last
    ) {
        return sse.stream(
                () -> Sources.of(IntStream.rangeClosed(last + 1, 100)
                        .boxed()
                        .peek(_ -> LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(1)))
                ),
                n -> SseEmitter.event()
                        .id(String.valueOf(n))
                        .name("number")
                        .data(n)
        );
    }

    @StreamLog("words")
    @PostMapping("/words")
    ResponseEntity<SseEmitter> words(@RequestBody Query query) {
        return sse.stream(() -> Sources.of(
                        Arrays.stream(query.text().split("\\s+"))
                                .peek(_ -> LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(1)))
                ),
                word -> SseEmitter.event()
                        .name("token")
                        .data(word)
        );
    }

    record Query(String text) {
    }
}
