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
public class PaymentProducer {

    private static final String TOPIC = "payments";
    private final KafkaTemplate<String, Event> kafkaTemplate;

    public CompletableFuture<SendResult<String, Event>> paymentProcessed(String orderId, double amount, String currency) {
        var event = Event.of(
                "payment.processed",
                "payment-service",
                Map.of(
                        "orderId", orderId,
                        "amount", amount,
                        "currency", currency,
                        "status", "SUCCESS"
                )
        );
        return send(orderId, event);
    }

    public CompletableFuture<SendResult<String, Event>> paymentFailed(String orderId, String reason) {
        var event = Event.of(
                "payment.failed",
                "payment-service",
                Map.of("orderId", orderId, "reason", reason, "status", "FAILED")
        );
        return send(orderId, event);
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
