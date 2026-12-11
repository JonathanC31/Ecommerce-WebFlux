package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.salon.SolicitudAnulacion;
import com.ecommerce.webflux.model.salon.gateways.SolicitudAnulacionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

@Repository
@RequiredArgsConstructor
public class SolicitudAnulacionR2dbcAdapter implements SolicitudAnulacionRepository {

    private final DatabaseClient databaseClient;

    @Override
    public Mono<SolicitudAnulacion> save(SolicitudAnulacion s) {
        if (s.id() == null) {
            DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                    INSERT INTO solicitudes_anulacion (
                        pedido_id, numero_mesa, mesero_id, mesero_nombre, motivo, estado, fecha_solicitud
                    ) VALUES (
                        :pedidoId, :numeroMesa, :meseroId, :meseroNombre, :motivo, :estado, :fechaSolicitud
                    ) RETURNING id
                    """)
                    .bind("pedidoId", s.pedidoId())
                    .bind("meseroNombre", s.meseroNombre())
                    .bind("motivo", s.motivo())
                    .bind("estado", s.estado())
                    .bind("fechaSolicitud", s.fechaSolicitud());
            spec = bindNullable(spec, "numeroMesa", s.numeroMesa(), Integer.class);
            spec = bindNullable(spec, "meseroId", s.meseroId(), Long.class);
            return spec.map((row, meta) -> row.get("id", Long.class))
                    .one()
                    .flatMap(this::findById);
        }

        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                UPDATE solicitudes_anulacion
                SET estado = :estado, resuelto_por = :resueltoPor, fecha_resolucion = :fechaResolucion
                WHERE id = :id
                """)
                .bind("estado", s.estado())
                .bind("id", s.id());
        spec = bindNullable(spec, "resueltoPor", s.resueltoPor(), String.class);
        spec = bindNullable(spec, "fechaResolucion", s.fechaResolucion(), LocalDateTime.class);
        return spec.fetch().rowsUpdated().then(findById(s.id()));
    }

    @Override
    public Mono<SolicitudAnulacion> findById(Long id) {
        return databaseClient.sql("""
                        SELECT id, pedido_id, numero_mesa, mesero_id, mesero_nombre,
                               motivo, estado, resuelto_por, fecha_solicitud, fecha_resolucion
                        FROM solicitudes_anulacion
                        WHERE id = :id
                        """)
                .bind("id", id)
                .map(this::mapRow)
                .one();
    }

    @Override
    public Flux<SolicitudAnulacion> findPendientes() {
        return databaseClient.sql("""
                        SELECT id, pedido_id, numero_mesa, mesero_id, mesero_nombre,
                               motivo, estado, resuelto_por, fecha_solicitud, fecha_resolucion
                        FROM solicitudes_anulacion
                        WHERE estado = 'PENDIENTE'
                        ORDER BY fecha_solicitud ASC
                        """)
                .map(this::mapRow)
                .all();
    }

    private SolicitudAnulacion mapRow(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        return SolicitudAnulacion.builder()
                .id(row.get("id", Long.class))
                .pedidoId(row.get("pedido_id", Long.class))
                .numeroMesa(row.get("numero_mesa", Integer.class))
                .meseroId(row.get("mesero_id", Long.class))
                .meseroNombre(row.get("mesero_nombre", String.class))
                .motivo(row.get("motivo", String.class))
                .estado(row.get("estado", String.class))
                .resueltoPor(row.get("resuelto_por", String.class))
                .fechaSolicitud(row.get("fecha_solicitud", LocalDateTime.class))
                .fechaResolucion(row.get("fecha_resolucion", LocalDateTime.class))
                .build();
    }

    private <T> DatabaseClient.GenericExecuteSpec bindNullable(
            DatabaseClient.GenericExecuteSpec spec, String name, T value, Class<T> type) {
        return value != null ? spec.bind(name, value) : spec.bindNull(name, type);
    }
}
