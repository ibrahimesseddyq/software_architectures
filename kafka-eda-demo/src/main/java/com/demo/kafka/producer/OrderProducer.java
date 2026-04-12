package com.demo.kafka.producer;

import com.demo.kafka.model.Event;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private static final String TOPIC = "orders";
    private final KafkaTemplate<String, Event> kafkaTemplate;

    public CompletableFuture<SendResult<String, Event>> placeOrder(String customerId, String productId, int quantity) {
        var event = Event.of(
                "order.placed",
                "order-service",
                Map.of(
                        "orderId", UUID.randomUUID().toString().substring(0, 8),
                        "customerId", customerId,
                        "productId", productId,
                        "quantity", quantity,
                        "status", "PENDING"
                )
        );
        // Use customerId as key → same customer's orders always go to the same partition (ordering guarantee)
        return send(customerId, event);
    }

    public CompletableFuture<SendResult<String, Event>> cancelOrder(String orderId, String reason) {
        var event = Event.of(
                "order.cancelled",
                "order-service",
                Map.of("orderId", orderId, "reason", reason)
        );
        return send(orderId, event);
    }

    private CompletableFuture<SendResult<String, Event>> send(String key, Event event) {
        event.setTopic(TOPIC);
        return kafkaTemplate.send(TOPIC, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to send event [{}] to topic [{}]: {}", event.getEventType(), TOPIC, ex.getMessage());
                    } else {
                        log.info("Sent [{}] → topic={} partition={} offset={}",
                                event.getEventType(), TOPIC,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
