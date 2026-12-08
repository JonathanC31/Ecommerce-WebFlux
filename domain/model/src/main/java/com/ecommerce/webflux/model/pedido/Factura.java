package com.ecommerce.webflux.model.pedido;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Builder(toBuilder = true)
public record Factura(
        Long id,
        Long pedidoId,
        String numeroFactura,
        LocalDateTime fechaEmision,
        BigDecimal subtotal,
        BigDecimal iva,
        BigDecimal total,
        String estado
) {
}
