package com.ecommerce.webflux.model.producto;

import lombok.Builder;

import java.math.BigDecimal;

@Builder(toBuilder = true)
public record Producto(
        Long id,
        String nombre,
        String categoria,
        BigDecimal precioUnitario,
        String imagenUrl,
        Boolean disponible
) {
    public boolean estaDisponible() {
        return disponible == null || disponible;
    }
}
