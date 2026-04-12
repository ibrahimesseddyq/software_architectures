package com.demo.kafka.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Event {

    private String eventId;
    private String eventType;
    private String source;
    private String topic;
    private Map<String, Object> payload;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    // Metadata added by consumers
    private Integer partition;
    private Long offset;
    private String consumerGroup;

    public static Event of(String eventType, String source, Map<String, Object> payload) {
        return Event.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType(eventType)
                .source(source)
                .payload(payload)
                .timestamp(Instant.now())
                .build();
    }
}
