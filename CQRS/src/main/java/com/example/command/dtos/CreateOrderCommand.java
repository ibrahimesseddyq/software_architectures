package com.example.command.dtos;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

public record CreateOrderCommand(

        @NotBlank(message = "Product name must not be blank")
        String productName,

        @Positive(message = "Quantity must be greater than zero")
        int quantity

) {}