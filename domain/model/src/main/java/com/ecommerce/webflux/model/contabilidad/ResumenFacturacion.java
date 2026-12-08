package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;

public record ResumenFacturacion(
        long totalFacturasMes,
        BigDecimal totalFacturadoMes,
        long facturasValidadas,
        long facturasPendientes,
        long facturasRechazadas
) {
}
