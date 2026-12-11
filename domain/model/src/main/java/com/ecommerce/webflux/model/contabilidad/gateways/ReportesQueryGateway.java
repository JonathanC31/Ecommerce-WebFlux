package com.ecommerce.webflux.model.contabilidad.gateways;

import com.ecommerce.webflux.model.contabilidad.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.LocalDateTime;

public interface ReportesQueryGateway {
    Flux<VentaReporte> listarVentasRecientes(int limit);
    Mono<ResumenVentas> obtenerResumenVentas(LocalDateTime inicioDia, LocalDateTime finDia,
                                             LocalDateTime inicioMes, LocalDateTime finMes);
    Flux<ProductoVendido> obtenerProductosMasVendidos(int limit);
    Flux<VentaSemanal> obtenerVentasPorSemanaDelMes(LocalDateTime inicioMes, LocalDateTime finMes);
    Flux<FacturaReporte> listarFacturasRecientes(int limit);
    Mono<ResumenFacturacion> obtenerResumenFacturacion(LocalDateTime inicioMes, LocalDateTime finMes);
    Mono<ResumenContabilidad> obtenerResumenContabilidad(LocalDateTime inicioMes, LocalDateTime finMes);
    Flux<MovimientoContable> listarMovimientosContables(int limit);
    Mono<ResumenSemanalContabilidad> obtenerResumenSemanal(LocalDate lunesInicio);
}
