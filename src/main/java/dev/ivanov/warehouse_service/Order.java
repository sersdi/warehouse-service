package dev.ivanov.warehouse_service;

public record Order(
        String orderId,
        String product,
        String quantity
) {
}
