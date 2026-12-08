package com.ecommerce.webflux.model.pedido;

import lombok.Builder;

import java.math.BigDecimal;

@Builder(toBuilder = true)
public record DetallePedido(
        Long id,
        Long productoId,
        String nombreProducto,
        BigDecimal precioUnitario,
        int cantidad,
        BigDecimal subtotal,
        String especificaciones
) {
}
