package com.example.command.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "order_commands")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class OrderCommandEntity {

    @Id
    private String id;

    private String productName;
    private int quantity;

    // Tracks the current lifecycle state of the order on the write side.
    // Extended via dedicated command handlers as the order progresses
    // (e.g. CONFIRMED, SHIPPED, CANCELLED).
    private String status;
}