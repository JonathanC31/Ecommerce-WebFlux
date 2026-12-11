package com.ecommerce.webflux.usecase.contabilidad;

import com.ecommerce.webflux.model.common.AppTime;
import com.ecommerce.webflux.model.contabilidad.*;
import com.ecommerce.webflux.model.contabilidad.gateways.ReportesQueryGateway;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.TemporalAdjusters;
import java.util.ArrayList;
import java.util.List;

@RequiredArgsConstructor
public class ReportesUseCase {

    private final ReportesQueryGateway reportesQueryGateway;

    public Flux<VentaReporte> listarVentas() {
        return reportesQueryGateway.listarVentasRecientes(200);
    }

    public Mono<ResumenVentas> obtenerResumenVentas() {
        LocalDate hoy = AppTime.today();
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
        LocalDate hoy = AppTime.today();
        LocalDateTime inicioMes = hoy.withDayOfMonth(1).atStartOfDay();
        LocalDateTime finMes = hoy.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        return reportesQueryGateway.obtenerVentasPorSemanaDelMes(inicioMes, finMes);
    }

    public Flux<FacturaReporte> listarFacturas() {
        return reportesQueryGateway.listarFacturasRecientes(200);
    }

    public Mono<ResumenFacturacion> obtenerResumenFacturacion() {
        LocalDate hoy = AppTime.today();
        LocalDateTime inicioMes = hoy.withDayOfMonth(1).atStartOfDay();
        LocalDateTime finMes = hoy.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        return reportesQueryGateway.obtenerResumenFacturacion(inicioMes, finMes);
    }

    public Mono<ResumenContabilidad> obtenerResumenContabilidad() {
        LocalDate hoy = AppTime.today();
        LocalDateTime inicioMes = hoy.withDayOfMonth(1).atStartOfDay();
        LocalDateTime finMes = hoy.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        return reportesQueryGateway.obtenerResumenContabilidad(inicioMes, finMes);
    }

    public Flux<MovimientoContable> listarMovimientosContables() {
        return reportesQueryGateway.listarMovimientosContables(200);
    }

    public Mono<ResumenSemanalContabilidad> obtenerResumenSemanal(LocalDate fechaReferencia) {
        LocalDate base = fechaReferencia != null ? fechaReferencia : AppTime.today();
        LocalDate lunesActual = base.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
        LocalDate lunesAnterior = lunesActual.minusWeeks(1);

        return Mono.zip(
                        reportesQueryGateway.obtenerResumenSemanal(lunesActual),
                        reportesQueryGateway.obtenerResumenSemanal(lunesAnterior)
                )
                .map(tuple -> {
                    ResumenSemanalContabilidad actual = tuple.getT1();
                    ResumenSemanalContabilidad anterior = tuple.getT2();

                    BigDecimal variacion = BigDecimal.ZERO;
                    if (anterior.ventasBrutas() != null && anterior.ventasBrutas().compareTo(BigDecimal.ZERO) > 0) {
                        variacion = actual.ventasBrutas()
                                .subtract(anterior.ventasBrutas())
                                .multiply(BigDecimal.valueOf(100))
                                .divide(anterior.ventasBrutas(), 1, RoundingMode.HALF_UP);
                    } else if (actual.ventasBrutas() != null && actual.ventasBrutas().compareTo(BigDecimal.ZERO) > 0) {
                        variacion = BigDecimal.valueOf(100.0);
                    }
                    return actual.toBuilder().variacionVentasPorcentaje(variacion).build();
                });
    }

    public Flux<ResumenSemanalContabilidad> listarUltimasSemanas(int cantidadSemanas) {
        int n = Math.min(Math.max(cantidadSemanas, 1), 16);
        LocalDate lunesActual = AppTime.today().with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
        List<LocalDate> lunesList = new ArrayList<>();
        for (int i = n - 1; i >= 0; i--) {
            lunesList.add(lunesActual.minusWeeks(i));
        }
        return Flux.fromIterable(lunesList)
                .concatMap(reportesQueryGateway::obtenerResumenSemanal);
    }
}
