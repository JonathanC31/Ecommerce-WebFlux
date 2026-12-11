package com.ecommerce.webflux.model.salon;

import lombok.Builder;

import java.math.BigDecimal;
import java.util.List;

/**
 * Contrato compartido con la grilla de Meseros/Caja y el módulo Salón 3D (Fase 6).
 */
@Builder(toBuilder = true)
public record MesaEstado(
        Long mesaId,
        int numero,
        String nombre,
        int capacidad,
        double posX,
        double posZ,
        double rotacion,
        boolean activa,
        String estado,
        Long pedidoId,
        String numeroFactura,
        BigDecimal total,
        Boolean pagado,
        Long minutosTranscurridos,
        Long meseroId,
        String meseroNombre,
        String referenciaCliente,
        List<ItemMesa> items
) {
    public record ItemMesa(
            String nombre,
            int cantidad,
            int ronda
    ) {
    }
}
