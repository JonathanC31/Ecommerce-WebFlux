package com.ecommerce.webflux.model.agente;

public record ItemIntencionPedido(
        Long productoId,
        int cantidad,
        String especificaciones
) {
}
