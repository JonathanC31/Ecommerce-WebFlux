package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record VentaReporte(
        Long ventaId,
        String numeroFactura,
        LocalDateTime fecha,
        String clienteNombre,
        String metodoPago,
        BigDecimal total,
        String estado
) {
}
