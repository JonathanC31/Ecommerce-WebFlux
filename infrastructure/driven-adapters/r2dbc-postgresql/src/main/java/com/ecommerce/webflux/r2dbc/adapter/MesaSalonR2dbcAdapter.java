package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.salon.MesaSalon;
import com.ecommerce.webflux.model.salon.gateways.MesaSalonRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Repository
@RequiredArgsConstructor
public class MesaSalonR2dbcAdapter implements MesaSalonRepository {

    private final DatabaseClient databaseClient;

    @Override
    public Flux<MesaSalon> findAllOrderByNumeroAsc() {
        return databaseClient.sql("""
                        SELECT id, numero, nombre, capacidad, pos_x, pos_z, rotacion, activa
                        FROM mesas_salon
                        ORDER BY numero ASC
                        """)
                .map(this::mapRow)
                .all();
    }

    @Override
    public Mono<MesaSalon> findById(Long id) {
        return databaseClient.sql("""
                        SELECT id, numero, nombre, capacidad, pos_x, pos_z, rotacion, activa
                        FROM mesas_salon
                        WHERE id = :id
                        """)
                .bind("id", id)
                .map(this::mapRow)
                .one();
    }

    @Override
    public Mono<MesaSalon> findByNumero(int numero) {
        return databaseClient.sql("""
                        SELECT id, numero, nombre, capacidad, pos_x, pos_z, rotacion, activa
                        FROM mesas_salon
                        WHERE numero = :numero
                        """)
                .bind("numero", numero)
                .map(this::mapRow)
                .one();
    }

    @Override
    public Mono<MesaSalon> save(MesaSalon mesa) {
        if (mesa.id() == null) {
            return databaseClient.sql("""
                            INSERT INTO mesas_salon (numero, nombre, capacidad, pos_x, pos_z, rotacion, activa)
                            VALUES (:numero, :nombre, :capacidad, :posX, :posZ, :rotacion, :activa)
                            RETURNING id
                            """)
                    .bind("numero", mesa.numero())
                    .bind("nombre", mesa.nombre())
                    .bind("capacidad", mesa.capacidad())
                    .bind("posX", mesa.posX())
                    .bind("posZ", mesa.posZ())
                    .bind("rotacion", mesa.rotacion())
                    .bind("activa", mesa.activa())
                    .map((row, meta) -> row.get("id", Long.class))
                    .one()
                    .flatMap(this::findById);
        }

        return databaseClient.sql("""
                        UPDATE mesas_salon
                        SET nombre = :nombre, capacidad = :capacidad,
                            pos_x = :posX, pos_z = :posZ, rotacion = :rotacion, activa = :activa
                        WHERE id = :id
                        """)
                .bind("nombre", mesa.nombre())
                .bind("capacidad", mesa.capacidad())
                .bind("posX", mesa.posX())
                .bind("posZ", mesa.posZ())
                .bind("rotacion", mesa.rotacion())
                .bind("activa", mesa.activa())
                .bind("id", mesa.id())
                .fetch()
                .rowsUpdated()
                .then(findById(mesa.id()));
    }

    private MesaSalon mapRow(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        Integer numero = row.get("numero", Integer.class);
        Integer cap = row.get("capacidad", Integer.class);
        Double posX = row.get("pos_x", Double.class);
        Double posZ = row.get("pos_z", Double.class);
        Double rot = row.get("rotacion", Double.class);
        Boolean activa = row.get("activa", Boolean.class);
        return MesaSalon.builder()
                .id(row.get("id", Long.class))
                .numero(numero != null ? numero : 1)
                .nombre(row.get("nombre", String.class))
                .capacidad(cap != null ? cap : 4)
                .posX(posX != null ? posX : 0.0)
                .posZ(posZ != null ? posZ : 0.0)
                .rotacion(rot != null ? rot : 0.0)
                .activa(activa == null || activa)
                .build();
    }
}
