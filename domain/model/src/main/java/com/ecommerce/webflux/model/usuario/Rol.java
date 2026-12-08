package com.ecommerce.webflux.model.usuario;

import lombok.Builder;

@Builder(toBuilder = true)
public record Rol(
        Long id,
        String name
) {
}
