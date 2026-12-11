package com.ecommerce.webflux.model.caja;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Builder(toBuilder = true)
public record MovimientoCaja(
        Long id,
        Long turnoCajaId,
        Long pedidoId,
        String tipo,
        BigDecimal monto,
        String descripcion,
        LocalDateTime fecha
) {
}
