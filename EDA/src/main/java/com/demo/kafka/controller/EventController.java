package com.demo.kafka.controller;

import com.demo.kafka.model.Event;
import com.demo.kafka.producer.InventoryProducer;
import com.demo.kafka.producer.OrderProducer;
import com.demo.kafka.producer.PaymentProducer;
import com.demo.kafka.service.EventStreamService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Slf4j
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class EventController {

    private final OrderProducer     orderProducer;
    private final PaymentProducer   paymentProducer;
    private final InventoryProducer inventoryProducer;
    private final EventStreamService streamService;

    // ── SSE subscription ────────────────────────────────────────────────────

    @GetMapping(value = "/events/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        return streamService.subscribe();
    }

    // ── Orders ──────────────────────────────────────────────────────────────

    @PostMapping("/orders/place")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> placeOrder(
            @RequestParam(defaultValue = "customer-" + "001") String customerId,
            @RequestParam(defaultValue = "prod-A") String productId,
            @RequestParam(defaultValue = "2") int quantity) {

        return orderProducer.placeOrder(customerId, productId, quantity)
                .thenApply(r -> ResponseEntity.ok(buildMeta("order.placed", r)));
    }

    @PostMapping("/orders/cancel")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> cancelOrder(
            @RequestParam(defaultValue = "out_of_stock") String reason) {

        String orderId = "ord-" + UUID.randomUUID().toString().substring(0, 6);
        return orderProducer.cancelOrder(orderId, reason)
                .thenApply(r -> ResponseEntity.ok(buildMeta("order.cancelled", r)));
    }

    // ── Payments ─────────────────────────────────────────────────────────────

    @PostMapping("/payments/process")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> paymentProcessed(
            @RequestParam(defaultValue = "99.99") double amount,
            @RequestParam(defaultValue = "USD") String currency) {

        String orderId = "ord-" + UUID.randomUUID().toString().substring(0, 6);
        return paymentProducer.paymentProcessed(orderId, amount, currency)
                .thenApply(r -> ResponseEntity.ok(buildMeta("payment.processed", r)));
    }

    @PostMapping("/payments/fail")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> paymentFailed(
            @RequestParam(defaultValue = "insufficient_funds") String reason) {

        String orderId = "ord-" + UUID.randomUUID().toString().substring(0, 6);
        return paymentProducer.paymentFailed(orderId, reason)
                .thenApply(r -> ResponseEntity.ok(buildMeta("payment.failed", r)));
    }

    // ── Inventory ─────────────────────────────────────────────────────────────

    @PostMapping("/inventory/update")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> stockUpdated(
            @RequestParam(defaultValue = "prod-A") String productId,
            @RequestParam(defaultValue = "150") int quantity,
            @RequestParam(defaultValue = "WH-EAST") String warehouse) {

        return inventoryProducer.stockUpdated(productId, quantity, warehouse)
                .thenApply(r -> ResponseEntity.ok(buildMeta("stock.updated", r)));
    }

    @PostMapping("/inventory/low")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> stockLow(
            @RequestParam(defaultValue = "prod-B") String productId,
            @RequestParam(defaultValue = "5") int currentQty,
            @RequestParam(defaultValue = "20") int threshold) {

        return inventoryProducer.stockLow(productId, currentQty, threshold)
                .thenApply(r -> ResponseEntity.ok(buildMeta("stock.low", r)));
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private Map<String, Object> buildMeta(String eventType, SendResult<String, Event> r) {
        var meta = r.getRecordMetadata();
        return Map.of(
                "status",    "published",
                "eventType", eventType,
                "topic",     meta.topic(),
                "partition", meta.partition(),
                "offset",    meta.offset()
        );
    }
}
