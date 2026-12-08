package com.ecommerce.webflux.model.pedido;

import lombok.Builder;

@Builder(toBuilder = true)
public record DatosEntrega(
        String barrioEntrega,
        String descripcionUbicacion,
        String indicacionesEntrega
) {
}
