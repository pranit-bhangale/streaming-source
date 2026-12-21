package org.wiki.source.controller;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.wiki.source.logging.StreamLog;
import org.wiki.source.model.Order;
import org.wiki.source.repository.OrderRepository;
import org.wiki.source.sse.Sources;
import org.wiki.source.stream.SseStreamer;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

@RestController
@RequestMapping("/stream/orders")
class OrderStreamController {

    private final SseStreamer sse;
    private final OrderRepository orders;

    OrderStreamController(SseStreamer sse, OrderRepository orders) {
        this.sse = sse;
        this.orders = orders;
    }

    @StreamLog("orders")
    @GetMapping
    ResponseEntity<SseEmitter> get(
            @RequestParam(required = false) Order.Status status,
            @RequestParam(required = false) String product,
            @RequestHeader(value = "Last-Event-ID", defaultValue = "0") long lastId) {
        return stream(new OrderQuery(status, product), lastId);
    }

    @StreamLog("orders")
    @PostMapping
    ResponseEntity<SseEmitter> post(
            @RequestBody OrderQuery query,
            @RequestHeader(value = "Last-Event-ID", defaultValue = "0") long lastId) {
        return stream(query, lastId);
    }

    private ResponseEntity<SseEmitter> stream(OrderQuery q, long lastId) {
        return sse.stream(() -> Sources.of(orders.read()
                        .filter(o -> o.id() > lastId)
                        .filter(o -> q.status() == null || o.status() == q.status())
                        .filter(o -> q.product() == null || o.product().equalsIgnoreCase(q.product()))
                        .peek(o -> LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(1)))),
                o -> SseEmitter.event()
                        .id(String.valueOf(o.id()))
                        .name("order")
                        .data(o, MediaType.APPLICATION_JSON));
    }

    record OrderQuery(Order.Status status, String product) {
    }
}

