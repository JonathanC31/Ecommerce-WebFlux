package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record MovimientoContable(
        String tipo,
        String descripcion,
        BigDecimal valor,
        LocalDateTime fecha
) {
}
