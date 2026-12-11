package com.ecommerce.webflux.model.contabilidad;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

@Builder(toBuilder = true)
public record ResumenSemanalContabilidad(
        LocalDate fechaInicio,
        LocalDate fechaFin,
        String etiqueta,
        BigDecimal ventasBrutas,
        long cantidadPedidos,
        BigDecimal ticketPromedio,
        BigDecimal egresosTotales,
        BigDecimal egresosCaja,
        BigDecimal egresosAdministrativos,
        BigDecimal mermas,
        BigDecimal gananciaNeta,
        BigDecimal margenPorcentaje,
        BigDecimal variacionVentasPorcentaje,
        List<DiaSemanaContable> porDia,
        Map<String, BigDecimal> porMetodoPago,
        Map<String, BigDecimal> porTipoServicio
) {
    public record DiaSemanaContable(
            String dia,
            LocalDate fecha,
            BigDecimal ventas,
            BigDecimal egresos,
            BigDecimal ganancia,
            long pedidos
    ) {
    }
}
