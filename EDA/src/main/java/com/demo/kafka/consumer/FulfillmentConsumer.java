package com.demo.kafka.consumer;

import com.demo.kafka.model.Event;
import com.demo.kafka.service.EventStreamService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Fulfillment group — processes orders and payments to drive
 * picking, packing, and shipping workflows.
 *
 * concurrency = 3 → one thread per partition (topic has 3 partitions).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class FulfillmentConsumer {

    private final EventStreamService streamService;

    @KafkaListener(
            topics = {"orders", "payments"},
            groupId = "fulfillment-group",
            containerFactory = "kafkaListenerContainerFactory",
            concurrency = "3"
    )
    public void consume(ConsumerRecord<String, Event> record, Acknowledgment ack) {
        Event event = record.value();
        event.setPartition(record.partition());
        event.setOffset(record.offset());
        event.setConsumerGroup("fulfillment-group");

        log.info("[fulfillment-group] {} | key={} | partition={} | offset={}",
                event.getEventType(), record.key(), record.partition(), record.offset());

        try {
            processEvent(event);
            ack.acknowledge(); // commit offset only after successful processing
        } catch (Exception e) {
            log.error("[fulfillment-group] Failed to process event {}: {}", event.getEventId(), e.getMessage());
            // Do NOT acknowledge → message will be redelivered on restart
            throw e;
        }
    }

    private void processEvent(Event event) {
        switch (event.getEventType()) {
            case "order.placed"     -> log.info("  → Reserving stock for order {}", event.getPayload().get("orderId"));
            case "order.cancelled"  -> log.info("  → Releasing stock for order {}", event.getPayload().get("orderId"));
            case "payment.processed"-> log.info("  → Triggering dispatch for order {}", event.getPayload().get("orderId"));
            case "payment.failed"   -> log.info("  → Cancelling fulfillment for order {}", event.getPayload().get("orderId"));
            default                 -> log.warn("  → Unknown event type: {}", event.getEventType());
        }
        streamService.broadcast(event);
    }
}
