package com.example.query.projection;

import com.example.command.events.OrderCreatedEvent;
import com.example.query.model.OrderView;
import com.example.query.repository.OrderViewRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
@RequiredArgsConstructor
public class OrderProjection {

    private final OrderViewRepository repository;

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    // @Transactional(transactionManager = "queryTransactionManager")
    public void on(OrderCreatedEvent event) {
        OrderView view = new OrderView(
                event.id(),
                event.productName(),
                event.quantity(),
                "CREATED"
        );
        repository.save(view);
    }
}