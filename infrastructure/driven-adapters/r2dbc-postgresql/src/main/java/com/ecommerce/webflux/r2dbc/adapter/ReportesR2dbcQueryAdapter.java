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
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

@Repository
@RequiredArgsConstructor
public class ReportesR2dbcQueryAdapter implements ReportesQueryGateway {

    private static final String CONDICION_FACTURA_PAGADA =
            "p.estado <> 'CANCELADO' AND UPPER(COALESCE(f.estado, '')) IN ('PAGADA', 'VALIDADA', 'EMITIDA')";

    private static final String[] NOMBRES_DIA = {
            "Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"
    };

    private static final DateTimeFormatter ETIQUETA_SEMANA_FMT =
            DateTimeFormatter.ofPattern("dd MMM", Locale.forLanguageTag("es-CO"));

    private final DatabaseClient databaseClient;

    @Override
    public Flux<VentaReporte> listarVentasRecientes(int limit) {
        return databaseClient.sql("""
                        SELECT p.id AS venta_id, f.numero_factura, p.fecha, p.cliente_nombre,
                               COALESCE(f.metodo_pago_real, p.metodo_pago) AS metodo_pago, p.total, p.estado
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
        Mono<AggRow> hoyMono = queryVentasPagadasAgg(inicioDia, finDia);
        Mono<AggRow> mesMono = queryVentasPagadasAgg(inicioMes, finMes);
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
                        LEFT JOIN facturas f ON f.pedido_id = p.id
                        WHERE %s
                        GROUP BY d.nombre_producto
                        ORDER BY total_cantidad DESC
                        LIMIT :limit
                        """.formatted(CONDICION_FACTURA_PAGADA))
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
                        SELECT LEAST(4, ((EXTRACT(DAY FROM COALESCE(p.pagado_at, p.fecha))::int - 1) / 7) + 1) AS semana_num,
                               COUNT(1) AS pedidos,
                               COALESCE(SUM(p.total), 0) AS total
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
                        WHERE COALESCE(p.pagado_at, p.fecha) >= :inicioMes
                          AND COALESCE(p.pagado_at, p.fecha) < :finMes
                          AND %s
                        GROUP BY semana_num
                        ORDER BY semana_num ASC
                        """.formatted(CONDICION_FACTURA_PAGADA))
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
                               p.cliente_nombre, COALESCE(f.metodo_pago_real, p.metodo_pago) AS metodo_pago,
                               f.subtotal, f.iva, f.total, f.estado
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
                               COALESCE(SUM(CASE WHEN UPPER(f.estado) IN ('PAGADA', 'EMITIDA', 'VALIDADA') THEN f.total ELSE 0 END), 0) AS total_facturado,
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
                        SELECT COALESCE(SUM(p.total), 0) AS ingresos,
                               COALESCE(SUM(p.iva), 0) AS iva_total
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
                        WHERE COALESCE(p.pagado_at, p.fecha) >= :inicioMes
                          AND COALESCE(p.pagado_at, p.fecha) < :finMes
                          AND %s
                        """.formatted(CONDICION_FACTURA_PAGADA))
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
                                   COALESCE(p.pagado_at, p.fecha) AS fecha
                            FROM pedidos p
                            LEFT JOIN facturas f ON f.pedido_id = p.id
                            WHERE %s
                            UNION ALL
                            SELECT CASE WHEN e.categoria = 'MERMA_DESPERDICIO' THEN 'PERDIDA' ELSE 'EGRESO' END AS tipo,
                                   ('[' || COALESCE(e.categoria, 'GASTO') || '] ' || e.descripcion) AS descripcion,
                                   e.monto AS valor,
                                   e.fecha AS fecha
                            FROM egresos e
                        ) movimientos
                        ORDER BY fecha DESC
                        LIMIT :limit
                        """.formatted(CONDICION_FACTURA_PAGADA))
                .bind("limit", limit)
                .map((row, meta) -> new MovimientoContable(
                        row.get("tipo", String.class),
                        row.get("descripcion", String.class),
                        defaultZero(row.get("valor", BigDecimal.class)),
                        row.get("fecha", LocalDateTime.class)
                ))
                .all();
    }

    @Override
    public Mono<ResumenSemanalContabilidad> obtenerResumenSemanal(LocalDate lunesInicio) {
        LocalDate domingoFin = lunesInicio.plusDays(6);
        LocalDateTime desde = lunesInicio.atStartOfDay();
        LocalDateTime hasta = lunesInicio.plusDays(7).atStartOfDay();

        Mono<List<VentaDiaRow>> ventasSemanaMono = databaseClient.sql("""
                        SELECT COALESCE(p.pagado_at, p.fecha)::date AS fecha_dia,
                               COALESCE(f.metodo_pago_real, p.metodo_pago) AS metodo,
                               COALESCE(p.tipo_servicio, 'DOMICILIO') AS tipo_serv,
                               COUNT(1) AS cantidad,
                               COALESCE(SUM(p.total), 0) AS suma_total
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
                        WHERE COALESCE(p.pagado_at, p.fecha) >= :desde
                          AND COALESCE(p.pagado_at, p.fecha) < :hasta
                          AND %s
                        GROUP BY fecha_dia, metodo, tipo_serv
                        """.formatted(CONDICION_FACTURA_PAGADA))
                .bind("desde", desde)
                .bind("hasta", hasta)
                .map((row, meta) -> new VentaDiaRow(
                        row.get("fecha_dia", LocalDate.class),
                        row.get("metodo", String.class),
                        row.get("tipo_serv", String.class),
                        defaultZeroLong(row.get("cantidad", Long.class)),
                        defaultZero(row.get("suma_total", BigDecimal.class))
                ))
                .all()
                .collectList();

        Mono<List<EgresoDiaRow>> egresosSemanaMono = databaseClient.sql("""
                        SELECT fecha::date AS fecha_dia,
                               COALESCE(pagado_con_caja, FALSE) AS de_caja,
                               COALESCE(categoria, 'OTROS') AS categoria,
                               COALESCE(SUM(monto), 0) AS suma_monto
                        FROM egresos
                        WHERE fecha >= :desde AND fecha < :hasta
                        GROUP BY fecha_dia, de_caja, categoria
                        """)
                .bind("desde", desde)
                .bind("hasta", hasta)
                .map((row, meta) -> new EgresoDiaRow(
                        row.get("fecha_dia", LocalDate.class),
                        Boolean.TRUE.equals(row.get("de_caja", Boolean.class)),
                        row.get("categoria", String.class),
                        defaultZero(row.get("suma_monto", BigDecimal.class))
                ))
                .all()
                .collectList();

        return Mono.zip(ventasSemanaMono, egresosSemanaMono)
                .map(tuple -> construirResumenSemanal(lunesInicio, domingoFin, tuple.getT1(), tuple.getT2()));
    }

    private ResumenSemanalContabilidad construirResumenSemanal(LocalDate lunes, LocalDate domingo,
                                                               List<VentaDiaRow> ventasRows,
                                                               List<EgresoDiaRow> egresosRows) {
        BigDecimal ventasBrutas = BigDecimal.ZERO;
        long cantidadPedidos = 0L;
        Map<String, BigDecimal> porMetodo = new LinkedHashMap<>();
        Map<String, BigDecimal> porTipo = new LinkedHashMap<>();
        Map<LocalDate, BigDecimal> ventasPorFecha = new HashMap<>();
        Map<LocalDate, Long> pedidosPorFecha = new HashMap<>();

        for (VentaDiaRow v : ventasRows) {
            ventasBrutas = ventasBrutas.add(v.total());
            cantidadPedidos += v.cantidad();
            String met = v.metodo() != null ? v.metodo().toUpperCase() : "EFECTIVO";
            String tip = v.tipoServicio() != null ? v.tipoServicio().toUpperCase() : "DOMICILIO";
            porMetodo.merge(met, v.total(), BigDecimal::add);
            porTipo.merge(tip, v.total(), BigDecimal::add);
            if (v.fecha() != null) {
                ventasPorFecha.merge(v.fecha(), v.total(), BigDecimal::add);
                pedidosPorFecha.merge(v.fecha(), v.cantidad(), Long::sum);
            }
        }

        BigDecimal egresosTotales = BigDecimal.ZERO;
        BigDecimal egresosCaja = BigDecimal.ZERO;
        BigDecimal egresosAdmin = BigDecimal.ZERO;
        BigDecimal mermas = BigDecimal.ZERO;
        Map<LocalDate, BigDecimal> egresosPorFecha = new HashMap<>();

        for (EgresoDiaRow e : egresosRows) {
            egresosTotales = egresosTotales.add(e.monto());
            if ("MERMA_DESPERDICIO".equalsIgnoreCase(e.categoria())) {
                mermas = mermas.add(e.monto());
            } else if (e.deCaja()) {
                egresosCaja = egresosCaja.add(e.monto());
            } else {
                egresosAdmin = egresosAdmin.add(e.monto());
            }
            if (e.fecha() != null) {
                egresosPorFecha.merge(e.fecha(), e.monto(), BigDecimal::add);
            }
        }

        BigDecimal ticketPromedio = cantidadPedidos > 0
                ? ventasBrutas.divide(BigDecimal.valueOf(cantidadPedidos), 2, RoundingMode.HALF_UP)
                : BigDecimal.ZERO;

        BigDecimal gananciaNeta = ventasBrutas.subtract(egresosTotales).setScale(2, RoundingMode.HALF_UP);
        BigDecimal margen = ventasBrutas.compareTo(BigDecimal.ZERO) > 0
                ? gananciaNeta.multiply(BigDecimal.valueOf(100)).divide(ventasBrutas, 1, RoundingMode.HALF_UP)
                : BigDecimal.ZERO;

        List<ResumenSemanalContabilidad.DiaSemanaContable> porDia = new ArrayList<>(7);
        for (int i = 0; i < 7; i++) {
            LocalDate diaFecha = lunes.plusDays(i);
            BigDecimal vDia = ventasPorFecha.getOrDefault(diaFecha, BigDecimal.ZERO);
            BigDecimal eDia = egresosPorFecha.getOrDefault(diaFecha, BigDecimal.ZERO);
            long pDia = pedidosPorFecha.getOrDefault(diaFecha, 0L);
            porDia.add(new ResumenSemanalContabilidad.DiaSemanaContable(
                    NOMBRES_DIA[i],
                    diaFecha,
                    vDia,
                    eDia,
                    vDia.subtract(eDia),
                    pDia
            ));
        }

        String etiqueta = lunes.format(ETIQUETA_SEMANA_FMT) + " – " + domingo.format(ETIQUETA_SEMANA_FMT);

        return ResumenSemanalContabilidad.builder()
                .fechaInicio(lunes)
                .fechaFin(domingo)
                .etiqueta(etiqueta)
                .ventasBrutas(ventasBrutas.setScale(2, RoundingMode.HALF_UP))
                .cantidadPedidos(cantidadPedidos)
                .ticketPromedio(ticketPromedio)
                .egresosTotales(egresosTotales.setScale(2, RoundingMode.HALF_UP))
                .egresosCaja(egresosCaja.setScale(2, RoundingMode.HALF_UP))
                .egresosAdministrativos(egresosAdmin.setScale(2, RoundingMode.HALF_UP))
                .mermas(mermas.setScale(2, RoundingMode.HALF_UP))
                .gananciaNeta(gananciaNeta)
                .margenPorcentaje(margen)
                .variacionVentasPorcentaje(BigDecimal.ZERO)
                .porDia(porDia)
                .porMetodoPago(porMetodo)
                .porTipoServicio(porTipo)
                .build();
    }

    private Mono<AggRow> queryVentasPagadasAgg(LocalDateTime desde, LocalDateTime hasta) {
        return databaseClient.sql("""
                        SELECT COUNT(1) AS cantidad,
                               COALESCE(SUM(p.total), 0) AS suma_total
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
                        WHERE COALESCE(p.pagado_at, p.fecha) >= :desde
                          AND COALESCE(p.pagado_at, p.fecha) < :hasta
                          AND %s
                        """.formatted(CONDICION_FACTURA_PAGADA))
                .bind("desde", desde)
                .bind("hasta", hasta)
                .map((row, meta) -> new AggRow(
                        defaultZeroLong(row.get("cantidad", Long.class)),
                        defaultZero(row.get("suma_total", BigDecimal.class))
                ))
                .one();
    }

    private String mapEstadoDian(String raw) {
        if (raw == null || raw.isBlank()) {
            return "PENDIENTE";
        }
        String up = raw.trim().toUpperCase();
        if ("PAGADA".equals(up) || "EMITIDA".equals(up) || "VALIDADA".equals(up)) {
            return "PAGADA";
        }
        if (up.contains("PENDIENTE")) {
            return "PENDIENTE_PAGO";
        }
        if (up.contains("RECHAZADA") || up.contains("ANULADA")) {
            return "ANULADA";
        }
        return up;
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

    private record VentaDiaRow(LocalDate fecha, String metodo, String tipoServicio, long cantidad, BigDecimal total) {
    }

    private record EgresoDiaRow(LocalDate fecha, boolean deCaja, String categoria, BigDecimal monto) {
    }
}
