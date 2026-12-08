package com.ecommerce.webflux.usecase.contabilidad;

import com.ecommerce.webflux.model.contabilidad.*;
import com.ecommerce.webflux.model.contabilidad.gateways.ReportesQueryGateway;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.LocalDateTime;

@RequiredArgsConstructor
public class ReportesUseCase {

    private final ReportesQueryGateway reportesQueryGateway;

    public Flux<VentaReporte> listarVentas() {
        return reportesQueryGateway.listarVentasRecientes(200);
    }

    public Mono<ResumenVentas> obtenerResumenVentas() {
        LocalDate hoy = LocalDate.now();
        LocalDateTime inicioDia = hoy.atStartOfDay();
        LocalDateTime finDia = hoy.plusDays(1).atStartOfDay();
        LocalDateTime inicioMes = hoy.withDayOfMonth(1).atStartOfDay();
        LocalDateTime finMes = hoy.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        return reportesQueryGateway.obtenerResumenVentas(inicioDia, finDia, inicioMes, finMes);
    }

    public Flux<ProductoVendido> productosMasVendidos() {
        return reportesQueryGateway.obtenerProductosMasVendidos(15);
    }

    public Flux<VentaSemanal> ventasSemanalesDelMes() {
        LocalDate hoy = LocalDate.now();
        LocalDateTime inicioMes = hoy.withDayOfMonth(1).atStartOfDay();
        LocalDateTime finMes = hoy.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        return reportesQueryGateway.obtenerVentasPorSemanaDelMes(inicioMes, finMes);
    }

    public Flux<FacturaReporte> listarFacturas() {
        return reportesQueryGateway.listarFacturasRecientes(200);
    }

    public Mono<ResumenFacturacion> obtenerResumenFacturacion() {
        LocalDate hoy = LocalDate.now();
        LocalDateTime inicioMes = hoy.withDayOfMonth(1).atStartOfDay();
        LocalDateTime finMes = hoy.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        return reportesQueryGateway.obtenerResumenFacturacion(inicioMes, finMes);
    }

    public Mono<ResumenContabilidad> obtenerResumenContabilidad() {
        LocalDate hoy = LocalDate.now();
        LocalDateTime inicioMes = hoy.withDayOfMonth(1).atStartOfDay();
        LocalDateTime finMes = hoy.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        return reportesQueryGateway.obtenerResumenContabilidad(inicioMes, finMes);
    }

    public Flux<MovimientoContable> listarMovimientosContables() {
        return reportesQueryGateway.listarMovimientosContables(200);
    }
}
