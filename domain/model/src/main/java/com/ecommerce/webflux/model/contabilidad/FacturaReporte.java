package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record FacturaReporte(
        Long ventaId,
        String numeroFactura,
        LocalDateTime fechaEmision,
        String clienteNombre,
        String metodoPago,
        BigDecimal subtotal,
        BigDecimal iva,
        BigDecimal total,
        String estado
) {
}
