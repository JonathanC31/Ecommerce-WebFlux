package com.ecommerce.webflux.model.caja;

import lombok.Builder;

import java.math.BigDecimal;
import java.util.List;

@Builder(toBuilder = true)
public record EstadoCajaVivo(
        boolean cajaAbierta,
        TurnoCaja turno,
        BigDecimal baseInicial,
        BigDecimal ventasEfectivoLocal,
        BigDecimal ventasEfectivoDomicilios,
        BigDecimal vueltasEnCalle,
        BigDecimal gastosEfectivoCaja,
        BigDecimal reversosEfectivo,
        BigDecimal efectivoEsperadoCajon,
        BigDecimal ventasDigitales,
        BigDecimal totalVendidoTurno,
        int cantidadPedidosPagados,
        long pagosSinTurnoPendientesCantidad,
        BigDecimal pagosSinTurnoPendientesMonto,
        List<VueltaEnCalleItem> detalleVueltasEnCalle,
        int pedidosSinCobrarActivos,
        int transferenciasPorConfirmar
) {
    public record VueltaEnCalleItem(
            Long pedidoId,
            String numeroFactura,
            String clienteNombre,
            BigDecimal cambioEntregar
    ) {
    }
}
