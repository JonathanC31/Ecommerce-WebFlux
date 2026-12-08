package com.ecommerce.webflux.model.agente;

import lombok.Builder;

import java.math.BigDecimal;
import java.util.List;

@Builder(toBuilder = true)
public record DecisionAgente(
        boolean confirmarPedido,
        String respuestaCliente,
        String clienteNombre,
        String direccionEntrega,
        String barrioEntrega,
        String descripcionUbicacion,
        String indicacionesEntrega,
        String metodoPago,
        BigDecimal montoRecibido,
        List<ItemIntencionPedido> items
) {
}
