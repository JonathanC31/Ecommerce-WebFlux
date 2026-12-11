package com.ecommerce.webflux.model.salon;

import lombok.Builder;

import java.time.LocalDateTime;

@Builder(toBuilder = true)
public record SolicitudAnulacion(
        Long id,
        Long pedidoId,
        Integer numeroMesa,
        Long meseroId,
        String meseroNombre,
        String motivo,
        String estado,
        String resueltoPor,
        LocalDateTime fechaSolicitud,
        LocalDateTime fechaResolucion
) {
}
