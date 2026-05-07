package com.rabbitmq.model;

public record OrderMessage(
        Long orderId,
        String userId,
        String product,
        Double amount
) {}