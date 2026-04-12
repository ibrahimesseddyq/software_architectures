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
 * Warehouse group — reacts to inventory events to trigger
 * restocking purchase orders and warehouse alerts.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WarehouseConsumer {

    private final EventStreamService streamService;

    @KafkaListener(
            topics = "inventory",
            groupId = "warehouse-group",
            containerFactory = "kafkaListenerContainerFactory",
            concurrency = "2"
    )
    public void consume(ConsumerRecord<String, Event> record, Acknowledgment ack) {
        Event event = record.value();
        event.setPartition(record.partition());
        event.setOffset(record.offset());
        event.setConsumerGroup("warehouse-group");

        log.info("[warehouse-group] {} | partition={} | offset={}",
                event.getEventType(), record.partition(), record.offset());

        try {
            handleInventoryEvent(event);
            ack.acknowledge();
        } catch (Exception e) {
            log.error("[warehouse-group] Failed processing {}: {}", event.getEventId(), e.getMessage());
            throw e;
        }
    }

    private void handleInventoryEvent(Event event) {
        switch (event.getEventType()) {
            case "stock.updated" -> log.info("  → Syncing warehouse ledger for product {}", event.getPayload().get("productId"));
            case "stock.low"     -> log.warn("  → ALERT: Raising purchase order for product {}", event.getPayload().get("productId"));
            default              -> log.warn("  → Unhandled inventory event: {}", event.getEventType());
        }
        streamService.broadcast(event);
    }
}
