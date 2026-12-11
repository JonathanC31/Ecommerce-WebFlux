package com.ecommerce.webflux.model.caja;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Builder(toBuilder = true)
public record TurnoCaja(
        Long id,
        Long usuarioAperturaId,
        String usuarioAperturaNombre,
        Long usuarioCierreId,
        String usuarioCierreNombre,
        LocalDateTime fechaApertura,
        LocalDateTime fechaCierre,
        String estado,
        BigDecimal baseInicial,
        BigDecimal totalVentasEfectivo,
        BigDecimal totalVentasDomicilioEfectivo,
        BigDecimal totalVentasDigital,
        BigDecimal totalEgresosEfectivo,
        BigDecimal totalReversosEfectivo,
        BigDecimal efectivoEsperado,
        BigDecimal efectivoContado,
        BigDecimal diferencia,
        int cantidadPedidos,
        String observaciones
) {
    public boolean estaAbierta() {
        return "ABIERTA".equalsIgnoreCase(estado);
    }
}
