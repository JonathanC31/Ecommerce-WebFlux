package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.pedido.*;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Repository
@RequiredArgsConstructor
public class PedidoR2dbcAdapter implements PedidoRepository {

    private static final String SELECT_PEDIDO_FACTURA = """
            SELECT p.*,
                   f.id AS factura_id, f.numero_factura, f.fecha_emision, f.estado AS factura_estado,
                   f.metodo_pago_real, f.monto_recibido AS factura_recibido, f.cambio AS factura_cambio,
                   f.confirmado_por
            FROM pedidos p
            LEFT JOIN facturas f ON f.pedido_id = p.id
            """;

    private final DatabaseClient databaseClient;
    private final TransactionalOperator transactionalOperator;

    @Override
    public Mono<Pedido> crearPedidoConFactura(Pedido pedido) {
        return insertPedidoRow(pedido)
                .flatMap(pedidoId -> {
                    String numeroFactura = String.format("FAC-%06d", pedidoId);
                    Mono<Long> insertFactura = insertFacturaRow(pedidoId, numeroFactura, pedido.factura());
                    Mono<Void> insertDetalles = Flux.fromIterable(pedido.detalles())
                            .concatMap(detalle -> insertDetalleRow(pedidoId, detalle))
                            .then();
                    return insertFactura.then(insertDetalles).then(findByIdInternal(pedidoId));
                })
                .as(transactionalOperator::transactional);
    }

    @Override
    public Mono<Pedido> guardarCambiosPedidoYFactura(Pedido pedido) {
        return updatePedidoRow(pedido)
                .then(Mono.defer(() -> pedido.factura() != null
                        ? updateFacturaRow(pedido.id(), pedido.factura()).then()
                        : Mono.empty()))
                .then(findByIdInternal(pedido.id()))
                .as(transactionalOperator::transactional);
    }

    @Override
    public Mono<Pedido> agregarDetallesYActualizarPedido(Pedido pedidoActualizado, List<DetallePedido> nuevosDetalles) {
        Mono<Void> insertNuevos = Flux.fromIterable(nuevosDetalles)
                .concatMap(det -> insertDetalleRow(pedidoActualizado.id(), det))
                .then();

        return insertNuevos
                .then(updatePedidoRow(pedidoActualizado))
                .then(Mono.defer(() -> pedidoActualizado.factura() != null
                        ? updateFacturaRow(pedidoActualizado.id(), pedidoActualizado.factura()).then()
                        : Mono.empty()))
                .then(findByIdInternal(pedidoActualizado.id()))
                .as(transactionalOperator::transactional);
    }

    @Override
    public Mono<Pedido> eliminarDetalleYActualizarPedido(Pedido pedidoActualizado, Long detalleId) {
        return databaseClient.sql("DELETE FROM detalles_pedido WHERE id = :detalleId AND pedido_id = :pedidoId")
                .bind("detalleId", detalleId)
                .bind("pedidoId", pedidoActualizado.id())
                .fetch()
                .rowsUpdated()
                .then(updatePedidoRow(pedidoActualizado))
                .then(Mono.defer(() -> pedidoActualizado.factura() != null
                        ? updateFacturaRow(pedidoActualizado.id(), pedidoActualizado.factura()).then()
                        : Mono.empty()))
                .then(findByIdInternal(pedidoActualizado.id()))
                .as(transactionalOperator::transactional);
    }

    @Override
    public Mono<Pedido> findByIdConDetalles(Long id) {
        return findByIdInternal(id);
    }

    @Override
    public Flux<Pedido> findByEstadosOrderByFechaAsc(Collection<EstadoPedido> estados) {
        if (estados == null || estados.isEmpty()) {
            return Flux.empty();
        }
        List<String> estadoNames = estados.stream().map(Enum::name).toList();
        return databaseClient.sql(SELECT_PEDIDO_FACTURA + """
                        WHERE p.estado IN (:estados)
                        ORDER BY p.fecha ASC
                        """)
                .bind("estados", estadoNames)
                .map(this::mapPedidoWithFactura)
                .all()
                .collectList()
                .flatMapMany(this::attachDetallesInBatch);
    }

    @Override
    public Flux<Pedido> findOperativosActivos() {
        return databaseClient.sql(SELECT_PEDIDO_FACTURA + """
                        WHERE p.estado <> 'CANCELADO'
                          AND NOT (
                              p.estado IN ('ENTREGADO', 'MESA_ATENDIDA')
                              AND UPPER(COALESCE(f.estado, '')) IN ('PAGADA', 'VALIDADA', 'EMITIDA')
                          )
                        ORDER BY p.fecha ASC
                        """)
                .map(this::mapPedidoWithFactura)
                .all()
                .collectList()
                .flatMapMany(this::attachDetallesInBatch);
    }

    @Override
    public Flux<Pedido> findOperativosPorTipo(TipoServicio tipoServicio) {
        return databaseClient.sql(SELECT_PEDIDO_FACTURA + """
                        WHERE p.tipo_servicio = :tipo
                          AND p.estado <> 'CANCELADO'
                          AND NOT (
                              p.estado IN ('ENTREGADO', 'MESA_ATENDIDA')
                              AND UPPER(COALESCE(f.estado, '')) IN ('PAGADA', 'VALIDADA', 'EMITIDA')
                          )
                        ORDER BY p.fecha ASC
                        """)
                .bind("tipo", tipoServicio.name())
                .map(this::mapPedidoWithFactura)
                .all()
                .collectList()
                .flatMapMany(this::attachDetallesInBatch);
    }

    @Override
    public Mono<Pedido> findActivoEnMesa(Integer numeroMesa) {
        if (numeroMesa == null) {
            return Mono.empty();
        }
        return databaseClient.sql(SELECT_PEDIDO_FACTURA + """
                        WHERE p.numero_mesa = :numeroMesa
                          AND p.estado <> 'CANCELADO'
                          AND NOT (
                              p.estado IN ('ENTREGADO', 'MESA_ATENDIDA')
                              AND UPPER(COALESCE(f.estado, '')) IN ('PAGADA', 'VALIDADA', 'EMITIDA')
                          )
                        ORDER BY CASE WHEN p.tipo_servicio = 'MESA' THEN 0 ELSE 1 END, p.fecha DESC
                        LIMIT 1
                        """)
                .bind("numeroMesa", numeroMesa)
                .map(this::mapPedidoWithFactura)
                .one()
                .flatMap(base -> cargarDetallesDePedido(base.id())
                        .map(detalles -> base.toBuilder().detalles(detalles).build()));
    }

    @Override
    public Flux<Pedido> findPagadosSinTurno() {
        return databaseClient.sql(SELECT_PEDIDO_FACTURA + """
                        WHERE p.turno_caja_id IS NULL
                          AND p.pagado_at IS NOT NULL
                          AND p.estado <> 'CANCELADO'
                          AND UPPER(COALESCE(f.estado, '')) IN ('PAGADA', 'VALIDADA', 'EMITIDA')
                        ORDER BY p.pagado_at ASC
                        """)
                .map(this::mapPedidoWithFactura)
                .all();
    }

    @Override
    public Mono<Long> asignarPagosSinTurnoATurno(Long turnoId) {
        return databaseClient.sql("""
                        UPDATE pedidos
                        SET turno_caja_id = :turnoId
                        WHERE turno_caja_id IS NULL
                          AND pagado_at IS NOT NULL
                          AND estado <> 'CANCELADO'
                        """)
                .bind("turnoId", turnoId)
                .fetch()
                .rowsUpdated();
    }

    @Override
    public Flux<Pedido> findLatestByTelefono(String telefono, int limit) {
        return databaseClient.sql(SELECT_PEDIDO_FACTURA + """
                        WHERE p.cliente_telefono = :telefono
                        ORDER BY p.fecha DESC
                        LIMIT :limit
                        """)
                .bind("telefono", telefono)
                .bind("limit", limit)
                .map(this::mapPedidoWithFactura)
                .all()
                .collectList()
                .flatMapMany(this::attachDetallesInBatch);
    }

    @Override
    public Mono<Pedido> actualizarEstado(Long id, EstadoPedido nuevoEstado) {
        return databaseClient.sql("UPDATE pedidos SET estado = :estado WHERE id = :id")
                .bind("estado", nuevoEstado.name())
                .bind("id", id)
                .fetch()
                .rowsUpdated()
                .flatMap(rows -> rows > 0 ? findByIdInternal(id) : Mono.empty());
    }

    private Mono<Pedido> findByIdInternal(Long id) {
        Mono<Pedido> baseMono = databaseClient.sql(SELECT_PEDIDO_FACTURA + " WHERE p.id = :id")
                .bind("id", id)
                .map(this::mapPedidoWithFactura)
                .one();

        return baseMono.flatMap(base -> cargarDetallesDePedido(id)
                .map(detalles -> base.toBuilder().detalles(detalles).build()));
    }

    private Mono<List<DetallePedido>> cargarDetallesDePedido(Long pedidoId) {
        return databaseClient.sql("""
                        SELECT id, producto_id, nombre_producto, precio_unitario, cantidad, subtotal,
                               especificaciones, ronda, agregado_por_id, agregado_por_nombre
                        FROM detalles_pedido
                        WHERE pedido_id = :pedidoId
                        ORDER BY ronda ASC, id ASC
                        """)
                .bind("pedidoId", pedidoId)
                .map(this::mapDetalle)
                .all()
                .collectList();
    }

    private Flux<Pedido> attachDetallesInBatch(List<Pedido> pedidos) {
        if (pedidos.isEmpty()) {
            return Flux.empty();
        }
        List<Long> ids = pedidos.stream().map(Pedido::id).toList();
        return databaseClient.sql("""
                        SELECT id, pedido_id, producto_id, nombre_producto, precio_unitario, cantidad, subtotal,
                               especificaciones, ronda, agregado_por_id, agregado_por_nombre
                        FROM detalles_pedido
                        WHERE pedido_id IN (:pedidoIds)
                        ORDER BY ronda ASC, id ASC
                        """)
                .bind("pedidoIds", ids)
                .map((row, meta) -> Map.entry(
                        row.get("pedido_id", Long.class),
                        mapDetalle(row, meta)
                ))
                .all()
                .collectList()
                .flatMapMany(entries -> {
                    Map<Long, List<DetallePedido>> grouped = entries.stream()
                            .collect(Collectors.groupingBy(
                                    Map.Entry::getKey,
                                    Collectors.mapping(Map.Entry::getValue, Collectors.toList())
                            ));
                    return Flux.fromIterable(pedidos)
                            .map(p -> p.toBuilder()
                                    .detalles(grouped.getOrDefault(p.id(), List.of()))
                                    .build());
                });
    }

    private Mono<Long> insertPedidoRow(Pedido p) {
        DatosEntrega entrega = p.datosEntrega() != null ? p.datosEntrega() : DatosEntrega.builder().build();
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                INSERT INTO pedidos (
                    fecha, tipo_servicio, numero_mesa, mesero_id, mesero_nombre, turno_caja_id,
                    vueltas_entregadas, ronda_actual,
                    cliente_nombre, cliente_email, cliente_telefono, cliente_direccion,
                    barrio_entrega, descripcion_ubicacion, indicaciones_entrega,
                    subtotal, iva, total, metodo_pago, monto_recibido, cambio_entregar,
                    estado, origen_canal
                ) VALUES (
                    :fecha, :tipoServicio, :numeroMesa, :meseroId, :meseroNombre, :turnoCajaId,
                    :vueltasEntregadas, :rondaActual,
                    :clienteNombre, :clienteEmail, :clienteTelefono, :clienteDireccion,
                    :barrioEntrega, :descripcionUbicacion, :indicacionesEntrega,
                    :subtotal, :iva, :total, :metodoPago, :montoRecibido, :cambioEntregar,
                    :estado, :origenCanal
                ) RETURNING id
                """);
        spec = spec.bind("fecha", p.fecha())
                .bind("tipoServicio", p.tipoServicioEfectivo().name())
                .bind("vueltasEntregadas", p.vueltasEntregadas())
                .bind("rondaActual", p.rondaActualEfectiva())
                .bind("clienteNombre", p.clienteNombre())
                .bind("subtotal", p.subtotal())
                .bind("iva", p.iva())
                .bind("total", p.total())
                .bind("metodoPago", p.metodoPago().name())
                .bind("estado", p.estado().name())
                .bind("origenCanal", p.origenCanal().name());
        spec = bindNullable(spec, "numeroMesa", p.numeroMesa(), Integer.class);
        spec = bindNullable(spec, "meseroId", p.meseroId(), Long.class);
        spec = bindNullable(spec, "meseroNombre", p.meseroNombre(), String.class);
        spec = bindNullable(spec, "turnoCajaId", p.turnoCajaId(), Long.class);
        spec = bindNullable(spec, "clienteEmail", p.clienteEmail(), String.class);
        spec = bindNullable(spec, "clienteTelefono", p.clienteTelefono(), String.class);
        spec = bindNullable(spec, "clienteDireccion", p.clienteDireccion(), String.class);
        spec = bindNullable(spec, "barrioEntrega", entrega.barrioEntrega(), String.class);
        spec = bindNullable(spec, "descripcionUbicacion", entrega.descripcionUbicacion(), String.class);
        spec = bindNullable(spec, "indicacionesEntrega", entrega.indicacionesEntrega(), String.class);
        spec = bindNullable(spec, "montoRecibido", p.montoRecibido(), BigDecimal.class);
        spec = bindNullable(spec, "cambioEntregar", p.cambioEntregar(), BigDecimal.class);
        return spec.map((row, meta) -> row.get("id", Long.class)).one();
    }

    private Mono<Long> updatePedidoRow(Pedido p) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                UPDATE pedidos
                SET subtotal = :subtotal,
                    iva = :iva,
                    total = :total,
                    metodo_pago = :metodoPago,
                    monto_recibido = :montoRecibido,
                    cambio_entregar = :cambioEntregar,
                    estado = :estado,
                    ronda_actual = :rondaActual,
                    vueltas_entregadas = :vueltasEntregadas,
                    turno_caja_id = :turnoCajaId,
                    en_espera_at = :enEsperaAt,
                    en_camino_at = :enCaminoAt,
                    entregado_at = :entregadoAt,
                    mesa_atendida_at = :mesaAtendidaAt,
                    pagado_at = :pagadoAt,
                    entregado_por_id = :entregadoPorId,
                    entregado_por_nombre = :entregadoPorNombre,
                    motivo_cancelacion = :motivoCancelacion
                WHERE id = :id
                """)
                .bind("subtotal", p.subtotal())
                .bind("iva", p.iva())
                .bind("total", p.total())
                .bind("metodoPago", p.metodoPago().name())
                .bind("estado", p.estado().name())
                .bind("rondaActual", p.rondaActualEfectiva())
                .bind("vueltasEntregadas", p.vueltasEntregadas())
                .bind("id", p.id());
        spec = bindNullable(spec, "montoRecibido", p.montoRecibido(), BigDecimal.class);
        spec = bindNullable(spec, "cambioEntregar", p.cambioEntregar(), BigDecimal.class);
        spec = bindNullable(spec, "turnoCajaId", p.turnoCajaId(), Long.class);
        spec = bindNullable(spec, "enEsperaAt", p.enEsperaAt(), LocalDateTime.class);
        spec = bindNullable(spec, "enCaminoAt", p.enCaminoAt(), LocalDateTime.class);
        spec = bindNullable(spec, "entregadoAt", p.entregadoAt(), LocalDateTime.class);
        spec = bindNullable(spec, "mesaAtendidaAt", p.mesaAtendidaAt(), LocalDateTime.class);
        spec = bindNullable(spec, "pagadoAt", p.pagadoAt(), LocalDateTime.class);
        spec = bindNullable(spec, "entregadoPorId", p.entregadoPorId(), Long.class);
        spec = bindNullable(spec, "entregadoPorNombre", p.entregadoPorNombre(), String.class);
        spec = bindNullable(spec, "motivoCancelacion", p.motivoCancelacion(), String.class);
        return spec.fetch().rowsUpdated();
    }

    private Mono<Long> insertFacturaRow(Long pedidoId, String numeroFactura, Factura f) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                INSERT INTO facturas (
                    pedido_id, numero_factura, fecha_emision, subtotal, iva, total,
                    estado, metodo_pago_real, monto_recibido, cambio, confirmado_por
                ) VALUES (
                    :pedidoId, :numeroFactura, :fechaEmision, :subtotal, :iva, :total,
                    :estado, :metodoPagoReal, :montoRecibido, :cambio, :confirmadoPor
                ) RETURNING id
                """)
                .bind("pedidoId", pedidoId)
                .bind("numeroFactura", numeroFactura)
                .bind("fechaEmision", f.fechaEmision())
                .bind("subtotal", f.subtotal())
                .bind("iva", f.iva())
                .bind("total", f.total())
                .bind("estado", f.estado())
                .bind("cambio", defaultZero(f.cambio()));
        spec = bindNullable(spec, "metodoPagoReal", f.metodoPagoReal(), String.class);
        spec = bindNullable(spec, "montoRecibido", f.montoRecibido(), BigDecimal.class);
        spec = bindNullable(spec, "confirmadoPor", f.confirmadoPor(), String.class);
        return spec.map((row, meta) -> row.get("id", Long.class)).one();
    }

    private Mono<Long> updateFacturaRow(Long pedidoId, Factura f) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                UPDATE facturas
                SET subtotal = :subtotal,
                    iva = :iva,
                    total = :total,
                    estado = :estado,
                    metodo_pago_real = :metodoPagoReal,
                    monto_recibido = :montoRecibido,
                    cambio = :cambio,
                    confirmado_por = :confirmadoPor
                WHERE pedido_id = :pedidoId
                """)
                .bind("subtotal", f.subtotal())
                .bind("iva", f.iva())
                .bind("total", f.total())
                .bind("estado", f.estado())
                .bind("cambio", defaultZero(f.cambio()))
                .bind("pedidoId", pedidoId);
        spec = bindNullable(spec, "metodoPagoReal", f.metodoPagoReal(), String.class);
        spec = bindNullable(spec, "montoRecibido", f.montoRecibido(), BigDecimal.class);
        spec = bindNullable(spec, "confirmadoPor", f.confirmadoPor(), String.class);
        return spec.fetch().rowsUpdated();
    }

    private Mono<Long> insertDetalleRow(Long pedidoId, DetallePedido d) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                INSERT INTO detalles_pedido (
                    pedido_id, producto_id, nombre_producto, precio_unitario, cantidad, subtotal,
                    especificaciones, ronda, agregado_por_id, agregado_por_nombre
                ) VALUES (
                    :pedidoId, :productoId, :nombreProducto, :precioUnitario, :cantidad, :subtotal,
                    :especificaciones, :ronda, :agregadoPorId, :agregadoPorNombre
                )
                """)
                .bind("pedidoId", pedidoId)
                .bind("nombreProducto", d.nombreProducto())
                .bind("precioUnitario", d.precioUnitario())
                .bind("cantidad", d.cantidad())
                .bind("subtotal", d.subtotal())
                .bind("ronda", d.rondaEfectiva());
        spec = bindNullable(spec, "productoId", d.productoId(), Long.class);
        spec = bindNullable(spec, "especificaciones", d.especificaciones(), String.class);
        spec = bindNullable(spec, "agregadoPorId", d.agregadoPorId(), Long.class);
        spec = bindNullable(spec, "agregadoPorNombre", d.agregadoPorNombre(), String.class);
        return spec.fetch().rowsUpdated();
    }

    private Pedido mapPedidoWithFactura(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        Long pedidoId = row.get("id", Long.class);
        String numeroFactura = row.get("numero_factura", String.class);
        BigDecimal subtotal = defaultZero(row.get("subtotal", BigDecimal.class));
        BigDecimal iva = defaultZero(row.get("iva", BigDecimal.class));
        BigDecimal total = defaultZero(row.get("total", BigDecimal.class));
        Boolean vueltas = row.get("vueltas_entregadas", Boolean.class);
        Integer rondaActual = row.get("ronda_actual", Integer.class);

        Factura factura = numeroFactura != null
                ? Factura.builder()
                        .id(row.get("factura_id", Long.class))
                        .pedidoId(pedidoId)
                        .numeroFactura(numeroFactura)
                        .fechaEmision(row.get("fecha_emision", LocalDateTime.class))
                        .subtotal(subtotal)
                        .iva(iva)
                        .total(total)
                        .estado(row.get("factura_estado", String.class))
                        .metodoPagoReal(row.get("metodo_pago_real", String.class))
                        .montoRecibido(row.get("factura_recibido", BigDecimal.class))
                        .cambio(defaultZero(row.get("factura_cambio", BigDecimal.class)))
                        .confirmadoPor(row.get("confirmado_por", String.class))
                        .build()
                : null;

        return Pedido.builder()
                .id(pedidoId)
                .fecha(row.get("fecha", LocalDateTime.class))
                .tipoServicio(parseEnum(TipoServicio.class, row.get("tipo_servicio", String.class), TipoServicio.DOMICILIO))
                .numeroMesa(row.get("numero_mesa", Integer.class))
                .meseroId(row.get("mesero_id", Long.class))
                .meseroNombre(row.get("mesero_nombre", String.class))
                .turnoCajaId(row.get("turno_caja_id", Long.class))
                .vueltasEntregadas(Boolean.TRUE.equals(vueltas))
                .rondaActual(rondaActual != null ? rondaActual : 1)
                .clienteNombre(row.get("cliente_nombre", String.class))
                .clienteEmail(row.get("cliente_email", String.class))
                .clienteTelefono(row.get("cliente_telefono", String.class))
                .clienteDireccion(row.get("cliente_direccion", String.class))
                .datosEntrega(DatosEntrega.builder()
                        .barrioEntrega(row.get("barrio_entrega", String.class))
                        .descripcionUbicacion(row.get("descripcion_ubicacion", String.class))
                        .indicacionesEntrega(row.get("indicaciones_entrega", String.class))
                        .build())
                .subtotal(subtotal)
                .iva(iva)
                .total(total)
                .metodoPago(parseEnum(MetodoPago.class, row.get("metodo_pago", String.class), MetodoPago.EFECTIVO))
                .montoRecibido(row.get("monto_recibido", BigDecimal.class))
                .cambioEntregar(defaultZero(row.get("cambio_entregar", BigDecimal.class)))
                .estado(parseEnum(EstadoPedido.class, row.get("estado", String.class), EstadoPedido.PREPARANDO))
                .origenCanal(parseEnum(OrigenCanal.class, row.get("origen_canal", String.class), OrigenCanal.WEB))
                .enEsperaAt(row.get("en_espera_at", LocalDateTime.class))
                .enCaminoAt(row.get("en_camino_at", LocalDateTime.class))
                .entregadoAt(row.get("entregado_at", LocalDateTime.class))
                .mesaAtendidaAt(row.get("mesa_atendida_at", LocalDateTime.class))
                .pagadoAt(row.get("pagado_at", LocalDateTime.class))
                .entregadoPorId(row.get("entregado_por_id", Long.class))
                .entregadoPorNombre(row.get("entregado_por_nombre", String.class))
                .motivoCancelacion(row.get("motivo_cancelacion", String.class))
                .factura(factura)
                .detalles(List.of())
                .build();
    }

    private DetallePedido mapDetalle(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        Integer cantidad = row.get("cantidad", Integer.class);
        Integer ronda = row.get("ronda", Integer.class);
        return DetallePedido.builder()
                .id(row.get("id", Long.class))
                .productoId(row.get("producto_id", Long.class))
                .nombreProducto(row.get("nombre_producto", String.class))
                .precioUnitario(defaultZero(row.get("precio_unitario", BigDecimal.class)))
                .cantidad(cantidad != null ? cantidad : 0)
                .subtotal(defaultZero(row.get("subtotal", BigDecimal.class)))
                .especificaciones(row.get("especificaciones", String.class))
                .ronda(ronda != null ? ronda : 1)
                .agregadoPorId(row.get("agregado_por_id", Long.class))
                .agregadoPorNombre(row.get("agregado_por_nombre", String.class))
                .build();
    }

    private BigDecimal defaultZero(BigDecimal val) {
        return val != null ? val : BigDecimal.ZERO;
    }

    private <E extends Enum<E>> E parseEnum(Class<E> enumType, String raw, E fallback) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            return Enum.valueOf(enumType, raw.trim().toUpperCase());
        } catch (IllegalArgumentException ex) {
            return fallback;
        }
    }

    private <T> DatabaseClient.GenericExecuteSpec bindNullable(
            DatabaseClient.GenericExecuteSpec spec, String name, T value, Class<T> type) {
        return value != null ? spec.bind(name, value) : spec.bindNull(name, type);
    }
}
