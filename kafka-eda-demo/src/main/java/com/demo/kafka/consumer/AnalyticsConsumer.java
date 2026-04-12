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
 * Analytics group — reads every event from every topic for
 * aggregation, dashboarding, and audit trails.
 *
 * A single consumer here is intentional: analytics can process
 * events slightly behind real-time with no ordering concern across topics.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AnalyticsConsumer {

    private final EventStreamService streamService;

    @KafkaListener(
            topics = {"orders", "payments", "inventory"},
            groupId = "analytics-group",
            containerFactory = "kafkaListenerContainerFactory",
            concurrency = "1"
    )
    public void consume(ConsumerRecord<String, Event> record, Acknowledgment ack) {
        Event event = record.value();
        event.setPartition(record.partition());
        event.setOffset(record.offset());
        event.setConsumerGroup("analytics-group");

        log.info("[analytics-group] {} | topic={} | partition={} | offset={}",
                event.getEventType(), record.topic(), record.partition(), record.offset());

        try {
            aggregateMetric(event);
            ack.acknowledge();
        } catch (Exception e) {
            log.error("[analytics-group] Failed processing {}: {}", event.getEventId(), e.getMessage());
            throw e;
        }
    }

    private void aggregateMetric(Event event) {
        // In a real system this would write to ClickHouse / BigQuery / etc.
        log.debug("  → Aggregating metric for event type: {}", event.getEventType());
        streamService.broadcast(event);
    }
}
