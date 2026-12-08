package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;

public record VentaSemanal(
        String etiqueta,
        long pedidos,
        BigDecimal total
) {
}
