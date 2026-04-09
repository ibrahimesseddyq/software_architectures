package com.example.query.controller;

import com.example.query.model.OrderView;
import com.example.query.repository.OrderViewRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/queries/orders")
@RequiredArgsConstructor
public class OrderQueryController {

    private final OrderViewRepository repository;

    @GetMapping("/{id}")
    public OrderView get(@PathVariable String id) {
        return repository.findById(id).orElseThrow();
    }

    @GetMapping
    public List<OrderView> getAll() {
        return repository.findAll();
    }
}