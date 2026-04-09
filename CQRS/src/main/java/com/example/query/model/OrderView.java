package com.example.query.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "order_views")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class OrderView {

    @Id
    private String id;

    // Keeping individual fields instead of a collapsed summary string so the
    // read model stays queryable (filter by product, sort by quantity, etc.)
    private String productName;
    private int quantity;
    private String status;
}