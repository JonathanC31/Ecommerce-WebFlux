package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;

public record ResumenVentas(
        long ventasHoy,
        BigDecimal totalVentasHoy,
        long ventasMes,
        BigDecimal totalVentasMes,
        BigDecimal ticketPromedio,
        String productoMasVendido
) {
}
