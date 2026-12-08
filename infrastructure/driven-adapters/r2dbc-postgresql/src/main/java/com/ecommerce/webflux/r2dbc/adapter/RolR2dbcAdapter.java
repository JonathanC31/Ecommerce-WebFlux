package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.usuario.Rol;
import com.ecommerce.webflux.model.usuario.gateways.RolRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

@Repository
@RequiredArgsConstructor
public class RolR2dbcAdapter implements RolRepository {

    private final DatabaseClient databaseClient;

    @Override
    public Mono<Rol> findByName(String name) {
        return databaseClient.sql("SELECT id, name FROM roles WHERE name = :name")
                .bind("name", name)
                .map((row, meta) -> Rol.builder()
                        .id(row.get("id", Long.class))
                        .name(row.get("name", String.class))
                        .build())
                .one();
    }

    @Override
    public Mono<Rol> ensureRoleExists(String name) {
        return databaseClient.sql("INSERT INTO roles (name) VALUES (:name) ON CONFLICT (name) DO NOTHING")
                .bind("name", name)
                .fetch()
                .rowsUpdated()
                .then(findByName(name));
    }
}
