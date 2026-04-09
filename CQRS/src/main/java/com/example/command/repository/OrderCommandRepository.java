package com.example.command.repository;

import com.example.command.model.OrderCommandEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderCommandRepository
        extends JpaRepository<OrderCommandEntity, String> {
}