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
        String especificaciones,
        Integer ronda,
        Long agregadoPorId,
        String agregadoPorNombre
) {
    public int rondaEfectiva() {
        return ronda != null && ronda > 0 ? ronda : 1;
    }
}
