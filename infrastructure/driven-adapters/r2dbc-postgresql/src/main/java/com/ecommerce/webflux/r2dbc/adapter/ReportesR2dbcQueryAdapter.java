package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.contabilidad.*;
import com.ecommerce.webflux.model.contabilidad.gateways.ReportesQueryGateway;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;

@Repository
@RequiredArgsConstructor
public class ReportesR2dbcQueryAdapter implements ReportesQueryGateway {

    private final DatabaseClient databaseClient;

    @Override
    public Flux<VentaReporte> listarVentasRecientes(int limit) {
        return databaseClient.sql("""
                        SELECT p.id AS venta_id, f.numero_factura, p.fecha, p.cliente_nombre,
                               p.metodo_pago, p.total, p.estado
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
                        ORDER BY p.fecha DESC
                        LIMIT :limit
                        """)
                .bind("limit", limit)
                .map((row, meta) -> new VentaReporte(
                        row.get("venta_id", Long.class),
                        row.get("numero_factura", String.class),
                        row.get("fecha", LocalDateTime.class),
                        row.get("cliente_nombre", String.class),
                        row.get("metodo_pago", String.class),
                        defaultZero(row.get("total", BigDecimal.class)),
                        row.get("estado", String.class)
                ))
                .all();
    }

    @Override
    public Mono<ResumenVentas> obtenerResumenVentas(LocalDateTime inicioDia, LocalDateTime finDia,
                                                    LocalDateTime inicioMes, LocalDateTime finMes) {
        Mono<AggRow> hoyMono = queryVentasAgg(inicioDia, finDia);
        Mono<AggRow> mesMono = queryVentasAgg(inicioMes, finMes);
        Mono<String> topMono = obtenerProductosMasVendidos(1)
                .next()
                .map(ProductoVendido::producto)
                .defaultIfEmpty("Sin ventas");

        return Mono.zip(hoyMono, mesMono, topMono)
                .map(tuple -> {
                    AggRow hoy = tuple.getT1();
                    AggRow mes = tuple.getT2();
                    BigDecimal ticketPromedio = mes.count() == 0
                            ? BigDecimal.ZERO
                            : mes.total().divide(BigDecimal.valueOf(mes.count()), 2, RoundingMode.HALF_UP);
                    return new ResumenVentas(
                            hoy.count(),
                            hoy.total(),
                            mes.count(),
                            mes.total(),
                            ticketPromedio,
                            tuple.getT3()
                    );
                });
    }

    @Override
    public Flux<ProductoVendido> obtenerProductosMasVendidos(int limit) {
        return databaseClient.sql("""
                        SELECT d.nombre_producto AS producto,
                               COALESCE(SUM(d.cantidad), 0) AS total_cantidad,
                               COALESCE(SUM(d.subtotal), 0) AS total_monto
                        FROM detalles_pedido d
                        INNER JOIN pedidos p ON p.id = d.pedido_id
                        WHERE p.estado <> 'CANCELADO'
                        GROUP BY d.nombre_producto
                        ORDER BY total_cantidad DESC
                        LIMIT :limit
                        """)
                .bind("limit", limit)
                .map((row, meta) -> new ProductoVendido(
                        row.get("producto", String.class),
                        defaultZeroLong(row.get("total_cantidad", Long.class)),
                        defaultZero(row.get("total_monto", BigDecimal.class))
                ))
                .all();
    }

    @Override
    public Flux<VentaSemanal> obtenerVentasPorSemanaDelMes(LocalDateTime inicioMes, LocalDateTime finMes) {
        return databaseClient.sql("""
                        SELECT LEAST(4, ((EXTRACT(DAY FROM fecha)::int - 1) / 7) + 1) AS semana_num,
                               COUNT(1) AS pedidos,
                               COALESCE(SUM(total), 0) AS total
                        FROM pedidos
                        WHERE fecha >= :inicioMes AND fecha < :finMes AND estado <> 'CANCELADO'
                        GROUP BY semana_num
                        ORDER BY semana_num ASC
                        """)
                .bind("inicioMes", inicioMes)
                .bind("finMes", finMes)
                .map((row, meta) -> {
                    Integer num = row.get("semana_num", Integer.class);
                    return new VentaSemanal(
                            "Semana " + (num != null ? num : 1),
                            defaultZeroLong(row.get("pedidos", Long.class)),
                            defaultZero(row.get("total", BigDecimal.class))
                    );
                })
                .all();
    }

    @Override
    public Flux<FacturaReporte> listarFacturasRecientes(int limit) {
        return databaseClient.sql("""
                        SELECT p.id AS venta_id, f.numero_factura, f.fecha_emision,
                               p.cliente_nombre, p.metodo_pago, f.subtotal, f.iva, f.total, f.estado
                        FROM facturas f
                        INNER JOIN pedidos p ON p.id = f.pedido_id
                        ORDER BY f.fecha_emision DESC
                        LIMIT :limit
                        """)
                .bind("limit", limit)
                .map((row, meta) -> new FacturaReporte(
                        row.get("venta_id", Long.class),
                        row.get("numero_factura", String.class),
                        row.get("fecha_emision", LocalDateTime.class),
                        row.get("cliente_nombre", String.class),
                        row.get("metodo_pago", String.class),
                        defaultZero(row.get("subtotal", BigDecimal.class)),
                        defaultZero(row.get("iva", BigDecimal.class)),
                        defaultZero(row.get("total", BigDecimal.class)),
                        mapEstadoDian(row.get("estado", String.class))
                ))
                .all();
    }

    @Override
    public Mono<ResumenFacturacion> obtenerResumenFacturacion(LocalDateTime inicioMes, LocalDateTime finMes) {
        return databaseClient.sql("""
                        SELECT COUNT(1) AS total_facturas,
                               COALESCE(SUM(f.total), 0) AS total_facturado,
                               COALESCE(SUM(CASE WHEN UPPER(f.estado) IN ('PAGADA', 'EMITIDA', 'VALIDADA') THEN 1 ELSE 0 END), 0) AS validadas,
                               COALESCE(SUM(CASE WHEN UPPER(f.estado) LIKE '%PENDIENTE%' THEN 1 ELSE 0 END), 0) AS pendientes,
                               COALESCE(SUM(CASE WHEN UPPER(f.estado) IN ('RECHAZADA', 'ANULADA') THEN 1 ELSE 0 END), 0) AS rechazadas
                        FROM facturas f
                        WHERE f.fecha_emision >= :inicioMes AND f.fecha_emision < :finMes
                        """)
                .bind("inicioMes", inicioMes)
                .bind("finMes", finMes)
                .map((row, meta) -> new ResumenFacturacion(
                        defaultZeroLong(row.get("total_facturas", Long.class)),
                        defaultZero(row.get("total_facturado", BigDecimal.class)),
                        defaultZeroLong(row.get("validadas", Long.class)),
                        defaultZeroLong(row.get("pendientes", Long.class)),
                        defaultZeroLong(row.get("rechazadas", Long.class))
                ))
                .one();
    }

    @Override
    public Mono<ResumenContabilidad> obtenerResumenContabilidad(LocalDateTime inicioMes, LocalDateTime finMes) {
        Mono<IngresosRow> ingresosMono = databaseClient.sql("""
                        SELECT COALESCE(SUM(total), 0) AS ingresos,
                               COALESCE(SUM(iva), 0) AS iva_total
                        FROM pedidos
                        WHERE fecha >= :inicioMes AND fecha < :finMes AND estado <> 'CANCELADO'
                        """)
                .bind("inicioMes", inicioMes)
                .bind("finMes", finMes)
                .map((row, meta) -> new IngresosRow(
                        defaultZero(row.get("ingresos", BigDecimal.class)),
                        defaultZero(row.get("iva_total", BigDecimal.class))
                ))
                .one();

        Mono<EgresosRow> egresosMono = databaseClient.sql("""
                        SELECT COALESCE(SUM(CASE WHEN categoria <> 'MERMA_DESPERDICIO' THEN monto ELSE 0 END), 0) AS egresos,
                               COALESCE(SUM(CASE WHEN categoria = 'MERMA_DESPERDICIO' THEN monto ELSE 0 END), 0) AS mermas
                        FROM egresos
                        WHERE fecha >= :inicioMes AND fecha < :finMes
                        """)
                .bind("inicioMes", inicioMes)
                .bind("finMes", finMes)
                .map((row, meta) -> new EgresosRow(
                        defaultZero(row.get("egresos", BigDecimal.class)),
                        defaultZero(row.get("mermas", BigDecimal.class))
                ))
                .one();

        return Mono.zip(ingresosMono, egresosMono)
                .map(tuple -> {
                    BigDecimal ingresos = tuple.getT1().ingresos();
                    BigDecimal iva = tuple.getT1().iva();
                    BigDecimal egresos = tuple.getT2().egresos();
                    BigDecimal mermas = tuple.getT2().mermas();
                    BigDecimal utilidad = ingresos.subtract(egresos).subtract(mermas);
                    return new ResumenContabilidad(ingresos, egresos, iva, mermas, utilidad);
                });
    }

    @Override
    public Flux<MovimientoContable> listarMovimientosContables(int limit) {
        return databaseClient.sql("""
                        SELECT tipo, descripcion, valor, fecha FROM (
                            SELECT 'INGRESO' AS tipo,
                                   ('Venta / Factura: ' || COALESCE(f.numero_factura, 'ORD-' || p.id)) AS descripcion,
                                   p.total AS valor,
                                   p.fecha AS fecha
                            FROM pedidos p
                            LEFT JOIN facturas f ON f.pedido_id = p.id
                            WHERE p.estado <> 'CANCELADO'
                            UNION ALL
                            SELECT CASE WHEN e.categoria = 'MERMA_DESPERDICIO' THEN 'PERDIDA' ELSE 'EGRESO' END AS tipo,
                                   ('[' || COALESCE(e.categoria, 'GASTO') || '] ' || e.descripcion) AS descripcion,
                                   e.monto AS valor,
                                   e.fecha AS fecha
                            FROM egresos e
                        ) movimientos
                        ORDER BY fecha DESC
                        LIMIT :limit
                        """)
                .bind("limit", limit)
                .map((row, meta) -> new MovimientoContable(
                        row.get("tipo", String.class),
                        row.get("descripcion", String.class),
                        defaultZero(row.get("valor", BigDecimal.class)),
                        row.get("fecha", LocalDateTime.class)
                ))
                .all();
    }

    private Mono<AggRow> queryVentasAgg(LocalDateTime desde, LocalDateTime hasta) {
        return databaseClient.sql("""
                        SELECT COUNT(1) AS cantidad,
                               COALESCE(SUM(total), 0) AS suma_total
                        FROM pedidos
                        WHERE fecha >= :desde AND fecha < :hasta AND estado <> 'CANCELADO'
                        """)
                .bind("desde", desde)
                .bind("hasta", hasta)
                .map((row, meta) -> new AggRow(
                        defaultZeroLong(row.get("cantidad", Long.class)),
                        defaultZero(row.get("suma_total", BigDecimal.class))
                ))
                .one();
    }

    private String mapEstadoDian(String raw) {
        if (raw == null || raw.isBlank() || "PAGADA".equalsIgnoreCase(raw) || "EMITIDA".equalsIgnoreCase(raw)) {
            return "VALIDADA";
        }
        if (raw.toUpperCase().contains("PENDIENTE")) {
            return "PENDIENTE";
        }
        if (raw.toUpperCase().contains("RECHAZADA") || raw.toUpperCase().contains("ANULADA")) {
            return "RECHAZADA";
        }
        return "VALIDADA";
    }

    private BigDecimal defaultZero(BigDecimal val) {
        return val != null ? val : BigDecimal.ZERO;
    }

    private long defaultZeroLong(Long val) {
        return val != null ? val : 0L;
    }

    private record AggRow(long count, BigDecimal total) {
    }

    private record IngresosRow(BigDecimal ingresos, BigDecimal iva) {
    }

    private record EgresosRow(BigDecimal egresos, BigDecimal mermas) {
    }
}
