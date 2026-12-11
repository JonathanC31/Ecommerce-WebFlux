package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.caja.MovimientoCaja;
import com.ecommerce.webflux.model.caja.TurnoCaja;
import com.ecommerce.webflux.model.caja.gateways.TurnoCajaRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Repository
@RequiredArgsConstructor
public class TurnoCajaR2dbcAdapter implements TurnoCajaRepository {

    private final DatabaseClient databaseClient;

    @Override
    public Mono<TurnoCaja> findTurnoAbierto() {
        return databaseClient.sql("""
                        SELECT * FROM turnos_caja
                        WHERE estado = 'ABIERTA'
                        ORDER BY fecha_apertura DESC
                        LIMIT 1
                        """)
                .map(this::mapTurno)
                .one();
    }

    @Override
    public Mono<TurnoCaja> findById(Long id) {
        return databaseClient.sql("SELECT * FROM turnos_caja WHERE id = :id")
                .bind("id", id)
                .map(this::mapTurno)
                .one();
    }

    @Override
    public Flux<TurnoCaja> findUltimosTurnos(int limit) {
        return databaseClient.sql("""
                        SELECT * FROM turnos_caja
                        ORDER BY fecha_apertura DESC
                        LIMIT :limit
                        """)
                .bind("limit", limit)
                .map(this::mapTurno)
                .all();
    }

    @Override
    public Mono<TurnoCaja> save(TurnoCaja t) {
        if (t.id() == null) {
            DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                    INSERT INTO turnos_caja (
                        usuario_apertura_id, usuario_apertura_nombre, fecha_apertura, estado,
                        base_inicial, total_ventas_efectivo, total_ventas_domicilio_efectivo,
                        total_ventas_digital, total_egresos_efectivo, total_reversos_efectivo,
                        efectivo_esperado, cantidad_pedidos, observaciones
                    ) VALUES (
                        :usuarioAperturaId, :usuarioAperturaNombre, :fechaApertura, :estado,
                        :baseInicial, :ventasEfectivo, :ventasDomEfectivo,
                        :ventasDigital, :egresosEfectivo, :reversosEfectivo,
                        :efectivoEsperado, :cantidadPedidos, :observaciones
                    ) RETURNING id
                    """)
                    .bind("fechaApertura", t.fechaApertura())
                    .bind("estado", t.estado())
                    .bind("baseInicial", defaultZero(t.baseInicial()))
                    .bind("ventasEfectivo", defaultZero(t.totalVentasEfectivo()))
                    .bind("ventasDomEfectivo", defaultZero(t.totalVentasDomicilioEfectivo()))
                    .bind("ventasDigital", defaultZero(t.totalVentasDigital()))
                    .bind("egresosEfectivo", defaultZero(t.totalEgresosEfectivo()))
                    .bind("reversosEfectivo", defaultZero(t.totalReversosEfectivo()))
                    .bind("efectivoEsperado", defaultZero(t.efectivoEsperado()))
                    .bind("cantidadPedidos", t.cantidadPedidos());
            spec = bindNullable(spec, "usuarioAperturaId", t.usuarioAperturaId(), Long.class);
            spec = bindNullable(spec, "usuarioAperturaNombre", t.usuarioAperturaNombre(), String.class);
            spec = bindNullable(spec, "observaciones", t.observaciones(), String.class);
            return spec.map((row, meta) -> row.get("id", Long.class))
                    .one()
                    .flatMap(this::findById);
        }

        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                UPDATE turnos_caja
                SET usuario_cierre_id = :usuarioCierreId,
                    usuario_cierre_nombre = :usuarioCierreNombre,
                    fecha_cierre = :fechaCierre,
                    estado = :estado,
                    total_ventas_efectivo = :ventasEfectivo,
                    total_ventas_domicilio_efectivo = :ventasDomEfectivo,
                    total_ventas_digital = :ventasDigital,
                    total_egresos_efectivo = :egresosEfectivo,
                    total_reversos_efectivo = :reversosEfectivo,
                    efectivo_esperado = :efectivoEsperado,
                    efectivo_contado = :efectivoContado,
                    diferencia = :diferencia,
                    cantidad_pedidos = :cantidadPedidos,
                    observaciones = :observaciones
                WHERE id = :id
                """)
                .bind("estado", t.estado())
                .bind("ventasEfectivo", defaultZero(t.totalVentasEfectivo()))
                .bind("ventasDomEfectivo", defaultZero(t.totalVentasDomicilioEfectivo()))
                .bind("ventasDigital", defaultZero(t.totalVentasDigital()))
                .bind("egresosEfectivo", defaultZero(t.totalEgresosEfectivo()))
                .bind("reversosEfectivo", defaultZero(t.totalReversosEfectivo()))
                .bind("efectivoEsperado", defaultZero(t.efectivoEsperado()))
                .bind("cantidadPedidos", t.cantidadPedidos())
                .bind("id", t.id());
        spec = bindNullable(spec, "usuarioCierreId", t.usuarioCierreId(), Long.class);
        spec = bindNullable(spec, "usuarioCierreNombre", t.usuarioCierreNombre(), String.class);
        spec = bindNullable(spec, "fechaCierre", t.fechaCierre(), LocalDateTime.class);
        spec = bindNullable(spec, "efectivoContado", t.efectivoContado(), BigDecimal.class);
        spec = bindNullable(spec, "diferencia", t.diferencia(), BigDecimal.class);
        spec = bindNullable(spec, "observaciones", t.observaciones(), String.class);
        return spec.fetch().rowsUpdated().then(findById(t.id()));
    }

    @Override
    public Mono<MovimientoCaja> registrarMovimiento(MovimientoCaja m) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                INSERT INTO movimientos_caja (turno_caja_id, pedido_id, tipo, monto, descripcion, fecha)
                VALUES (:turnoId, :pedidoId, :tipo, :monto, :descripcion, :fecha)
                RETURNING id
                """)
                .bind("tipo", m.tipo())
                .bind("monto", m.monto())
                .bind("fecha", m.fecha());
        spec = bindNullable(spec, "turnoId", m.turnoCajaId(), Long.class);
        spec = bindNullable(spec, "pedidoId", m.pedidoId(), Long.class);
        spec = bindNullable(spec, "descripcion", m.descripcion(), String.class);
        return spec.map((row, meta) -> row.get("id", Long.class))
                .one()
                .map(id -> m.toBuilder().id(id).build());
    }

    @Override
    public Flux<MovimientoCaja> findMovimientosByTurno(Long turnoId) {
        return databaseClient.sql("""
                        SELECT id, turno_caja_id, pedido_id, tipo, monto, descripcion, fecha
                        FROM movimientos_caja
                        WHERE turno_caja_id = :turnoId
                        ORDER BY fecha DESC
                        """)
                .bind("turnoId", turnoId)
                .map((row, meta) -> MovimientoCaja.builder()
                        .id(row.get("id", Long.class))
                        .turnoCajaId(row.get("turno_caja_id", Long.class))
                        .pedidoId(row.get("pedido_id", Long.class))
                        .tipo(row.get("tipo", String.class))
                        .monto(defaultZero(row.get("monto", BigDecimal.class)))
                        .descripcion(row.get("descripcion", String.class))
                        .fecha(row.get("fecha", LocalDateTime.class))
                        .build())
                .all();
    }

    private TurnoCaja mapTurno(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        Integer cant = row.get("cantidad_pedidos", Integer.class);
        return TurnoCaja.builder()
                .id(row.get("id", Long.class))
                .usuarioAperturaId(row.get("usuario_apertura_id", Long.class))
                .usuarioAperturaNombre(row.get("usuario_apertura_nombre", String.class))
                .usuarioCierreId(row.get("usuario_cierre_id", Long.class))
                .usuarioCierreNombre(row.get("usuario_cierre_nombre", String.class))
                .fechaApertura(row.get("fecha_apertura", LocalDateTime.class))
                .fechaCierre(row.get("fecha_cierre", LocalDateTime.class))
                .estado(row.get("estado", String.class))
                .baseInicial(defaultZero(row.get("base_inicial", BigDecimal.class)))
                .totalVentasEfectivo(defaultZero(row.get("total_ventas_efectivo", BigDecimal.class)))
                .totalVentasDomicilioEfectivo(defaultZero(row.get("total_ventas_domicilio_efectivo", BigDecimal.class)))
                .totalVentasDigital(defaultZero(row.get("total_ventas_digital", BigDecimal.class)))
                .totalEgresosEfectivo(defaultZero(row.get("total_egresos_efectivo", BigDecimal.class)))
                .totalReversosEfectivo(defaultZero(row.get("total_reversos_efectivo", BigDecimal.class)))
                .efectivoEsperado(defaultZero(row.get("efectivo_esperado", BigDecimal.class)))
                .efectivoContado(row.get("efectivo_contado", BigDecimal.class))
                .diferencia(row.get("diferencia", BigDecimal.class))
                .cantidadPedidos(cant != null ? cant : 0)
                .observaciones(row.get("observaciones", String.class))
                .build();
    }

    private BigDecimal defaultZero(BigDecimal val) {
        return val != null ? val : BigDecimal.ZERO;
    }

    private <T> DatabaseClient.GenericExecuteSpec bindNullable(
            DatabaseClient.GenericExecuteSpec spec, String name, T value, Class<T> type) {
        return value != null ? spec.bind(name, value) : spec.bindNull(name, type);
    }
}
