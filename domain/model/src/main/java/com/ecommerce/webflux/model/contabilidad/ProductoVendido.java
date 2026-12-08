package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;

public record ProductoVendido(
        String producto,
        long cantidad,
        BigDecimal total
) {
}
