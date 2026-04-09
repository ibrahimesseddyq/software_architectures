package com.example.command.events;

public record OrderCreatedEvent(
        String id,
        String productName,
        int quantity
) {}