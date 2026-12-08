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
    public Mono<Pedido> findByIdConDetalles(Long id) {
        return findByIdInternal(id);
    }

    @Override
    public Flux<Pedido> findByEstadosOrderByFechaAsc(Collection<EstadoPedido> estados) {
        if (estados == null || estados.isEmpty()) {
            return Flux.empty();
        }
        List<String> estadoNames = estados.stream().map(Enum::name).toList();
        return databaseClient.sql("""
                        SELECT p.*, f.id AS factura_id, f.numero_factura, f.fecha_emision, f.estado AS factura_estado
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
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
    public Flux<Pedido> findLatestByTelefono(String telefono, int limit) {
        return databaseClient.sql("""
                        SELECT p.*, f.id AS factura_id, f.numero_factura, f.fecha_emision, f.estado AS factura_estado
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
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
        Mono<Pedido> baseMono = databaseClient.sql("""
                        SELECT p.*, f.id AS factura_id, f.numero_factura, f.fecha_emision, f.estado AS factura_estado
                        FROM pedidos p
                        LEFT JOIN facturas f ON f.pedido_id = p.id
                        WHERE p.id = :id
                        """)
                .bind("id", id)
                .map(this::mapPedidoWithFactura)
                .one();

        Mono<List<DetallePedido>> detallesMono = databaseClient.sql("""
                        SELECT id, producto_id, nombre_producto, precio_unitario, cantidad, subtotal, especificaciones
                        FROM detalles_pedido
                        WHERE pedido_id = :pedidoId
                        ORDER BY id ASC
                        """)
                .bind("pedidoId", id)
                .map(this::mapDetalle)
                .all()
                .collectList();

        return baseMono.flatMap(base -> detallesMono.map(detalles -> base.toBuilder().detalles(detalles).build()));
    }

    private Flux<Pedido> attachDetallesInBatch(List<Pedido> pedidos) {
        if (pedidos.isEmpty()) {
            return Flux.empty();
        }
        List<Long> ids = pedidos.stream().map(Pedido::id).toList();
        return databaseClient.sql("""
                        SELECT id, pedido_id, producto_id, nombre_producto, precio_unitario, cantidad, subtotal, especificaciones
                        FROM detalles_pedido
                        WHERE pedido_id IN (:pedidoIds)
                        ORDER BY id ASC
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
                    fecha, cliente_nombre, cliente_email, cliente_telefono, cliente_direccion,
                    barrio_entrega, descripcion_ubicacion, indicaciones_entrega,
                    subtotal, iva, total, metodo_pago, monto_recibido, cambio_entregar,
                    estado, origen_canal
                ) VALUES (
                    :fecha, :clienteNombre, :clienteEmail, :clienteTelefono, :clienteDireccion,
                    :barrioEntrega, :descripcionUbicacion, :indicacionesEntrega,
                    :subtotal, :iva, :total, :metodoPago, :montoRecibido, :cambioEntregar,
                    :estado, :origenCanal
                ) RETURNING id
                """);
        spec = spec.bind("fecha", p.fecha())
                .bind("clienteNombre", p.clienteNombre())
                .bind("subtotal", p.subtotal())
                .bind("iva", p.iva())
                .bind("total", p.total())
                .bind("metodoPago", p.metodoPago().name())
                .bind("estado", p.estado().name())
                .bind("origenCanal", p.origenCanal().name());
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

    private Mono<Long> insertFacturaRow(Long pedidoId, String numeroFactura, Factura f) {
        return databaseClient.sql("""
                        INSERT INTO facturas (pedido_id, numero_factura, fecha_emision, subtotal, iva, total, estado)
                        VALUES (:pedidoId, :numeroFactura, :fechaEmision, :subtotal, :iva, :total, :estado)
                        RETURNING id
                        """)
                .bind("pedidoId", pedidoId)
                .bind("numeroFactura", numeroFactura)
                .bind("fechaEmision", f.fechaEmision())
                .bind("subtotal", f.subtotal())
                .bind("iva", f.iva())
                .bind("total", f.total())
                .bind("estado", f.estado())
                .map((row, meta) -> row.get("id", Long.class))
                .one();
    }

    private Mono<Long> insertDetalleRow(Long pedidoId, DetallePedido d) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                INSERT INTO detalles_pedido (
                    pedido_id, producto_id, nombre_producto, precio_unitario, cantidad, subtotal, especificaciones
                ) VALUES (
                    :pedidoId, :productoId, :nombreProducto, :precioUnitario, :cantidad, :subtotal, :especificaciones
                )
                """)
                .bind("pedidoId", pedidoId)
                .bind("nombreProducto", d.nombreProducto())
                .bind("precioUnitario", d.precioUnitario())
                .bind("cantidad", d.cantidad())
                .bind("subtotal", d.subtotal());
        spec = bindNullable(spec, "productoId", d.productoId(), Long.class);
        spec = bindNullable(spec, "especificaciones", d.especificaciones(), String.class);
        return spec.fetch().rowsUpdated();
    }

    private Pedido mapPedidoWithFactura(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        Long pedidoId = row.get("id", Long.class);
        String numeroFactura = row.get("numero_factura", String.class);
        BigDecimal subtotal = defaultZero(row.get("subtotal", BigDecimal.class));
        BigDecimal iva = defaultZero(row.get("iva", BigDecimal.class));
        BigDecimal total = defaultZero(row.get("total", BigDecimal.class));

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
                        .build()
                : null;

        return Pedido.builder()
                .id(pedidoId)
                .fecha(row.get("fecha", LocalDateTime.class))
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
                .factura(factura)
                .detalles(List.of())
                .build();
    }

    private DetallePedido mapDetalle(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        Integer cantidad = row.get("cantidad", Integer.class);
        return DetallePedido.builder()
                .id(row.get("id", Long.class))
                .productoId(row.get("producto_id", Long.class))
                .nombreProducto(row.get("nombre_producto", String.class))
                .precioUnitario(defaultZero(row.get("precio_unitario", BigDecimal.class)))
                .cantidad(cantidad != null ? cantidad : 0)
                .subtotal(defaultZero(row.get("subtotal", BigDecimal.class)))
                .especificaciones(row.get("especificaciones", String.class))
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
