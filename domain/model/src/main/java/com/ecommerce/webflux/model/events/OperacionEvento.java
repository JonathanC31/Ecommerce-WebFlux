package com.ecommerce.webflux.model.events;

public record OperacionEvento(
        String tipo,
        String id,
        Object data
) {
}
