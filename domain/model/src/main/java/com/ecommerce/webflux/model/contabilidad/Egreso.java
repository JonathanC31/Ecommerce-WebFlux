package com.ecommerce.webflux.model.contabilidad;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Builder(toBuilder = true)
public record Egreso(
        Long id,
        String descripcion,
        BigDecimal monto,
        LocalDateTime fecha,
        String categoria,
        Long referenciaId,
        Long turnoCajaId,
        boolean pagadoConCaja,
        String tipo
) {
    public String tipoEfectivo() {
        return tipo != null && !tipo.isBlank() ? tipo : "GASTO";
    }
}
