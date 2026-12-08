package com.ecommerce.webflux.model.contabilidad;

import java.math.BigDecimal;

public record ResumenContabilidad(
        BigDecimal ingresosMes,
        BigDecimal egresosMes,
        BigDecimal ivaGenerado,
        BigDecimal desperdicioValorizado,
        BigDecimal utilidadEstimada
) {
}
