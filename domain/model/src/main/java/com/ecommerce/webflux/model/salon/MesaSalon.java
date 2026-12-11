package com.ecommerce.webflux.model.salon;

import lombok.Builder;

@Builder(toBuilder = true)
public record MesaSalon(
        Long id,
        int numero,
        String nombre,
        int capacidad,
        double posX,
        double posZ,
        double rotacion,
        boolean activa
) {
}
