package com.example.command.controller;

import com.example.command.dtos.CreateOrderCommand;
import com.example.command.service.OrderCommandService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/commands/orders")
@RequiredArgsConstructor
public class OrderCommandController {

    private final OrderCommandService service;

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public String create(@Valid @RequestBody CreateOrderCommand command) {
        return service.create(command);
    }
}