package dev.ivanov.warehouse_service;

public record Order(
        String userId,
        String product,
        String quantity
) {
}
