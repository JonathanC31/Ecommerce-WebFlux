package com.ecommerce.webflux.model.events;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record PedidoEstadoEvento(
        Long pedidoId,
        String numeroFactura,
        String clienteNombre,
        String clienteTelefono,
        String estado,
        String origenCanal,
        BigDecimal total,
        LocalDateTime fechaEvento
) {
}
