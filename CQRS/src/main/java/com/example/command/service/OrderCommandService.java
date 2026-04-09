package com.example.command.service;

import com.example.command.dtos.CreateOrderCommand;
import com.example.command.events.OrderCreatedEvent;
import com.example.command.model.OrderCommandEntity;
import com.example.command.repository.OrderCommandRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OrderCommandService {

    private final OrderCommandRepository repository;
    private final ApplicationEventPublisher publisher;

    @Transactional
    public String create(CreateOrderCommand command) {
        String id = UUID.randomUUID().toString();

        OrderCommandEntity order = new OrderCommandEntity(
                id,
                command.productName(),
                command.quantity(),
                "CREATED"
        );

        repository.save(order);

        // Event is published here but the projection listener is annotated with
        // @TransactionalEventListener(phase = AFTER_COMMIT), so it only fires
        // once this transaction has successfully committed. This prevents the
        // query side from projecting an order that never actually persisted.
        publisher.publishEvent(
                new OrderCreatedEvent(id, command.productName(), command.quantity())
        );

        return id;
    }
}