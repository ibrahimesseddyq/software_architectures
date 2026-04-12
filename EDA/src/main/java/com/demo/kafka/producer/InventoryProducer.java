package com.demo.kafka.producer;

import com.demo.kafka.model.Event;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryProducer {

    private static final String TOPIC = "inventory";
    private final KafkaTemplate<String, Event> kafkaTemplate;

    public CompletableFuture<SendResult<String, Event>> stockUpdated(String productId, int newQuantity, String warehouse) {
        var event = Event.of(
                "stock.updated",
                "inventory-service",
                Map.of(
                        "productId", productId,
                        "newQuantity", newQuantity,
                        "warehouse", warehouse
                )
        );
        return send(productId, event);
    }

    public CompletableFuture<SendResult<String, Event>> stockLow(String productId, int currentQuantity, int threshold) {
        var event = Event.of(
                "stock.low",
                "inventory-service",
                Map.of(
                        "productId", productId,
                        "currentQuantity", currentQuantity,
                        "threshold", threshold,
                        "alert", true
                )
        );
        return send(productId, event);
    }

    private CompletableFuture<SendResult<String, Event>> send(String key, Event event) {
        event.setTopic(TOPIC);
        return kafkaTemplate.send(TOPIC, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to send event [{}]: {}", event.getEventType(), ex.getMessage());
                    } else {
                        log.info("Sent [{}] → topic={} partition={} offset={}",
                                event.getEventType(), TOPIC,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
