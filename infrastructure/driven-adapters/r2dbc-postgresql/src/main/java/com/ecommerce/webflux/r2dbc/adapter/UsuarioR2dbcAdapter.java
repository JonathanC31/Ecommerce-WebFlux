package com.ecommerce.webflux.r2dbc.adapter;

import com.ecommerce.webflux.model.usuario.Usuario;
import com.ecommerce.webflux.model.usuario.gateways.RolRepository;
import com.ecommerce.webflux.model.usuario.gateways.UsuarioRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.HashSet;
import java.util.Set;

@Repository
@RequiredArgsConstructor
public class UsuarioR2dbcAdapter implements UsuarioRepository {

    private final DatabaseClient databaseClient;
    private final RolRepository rolRepository;
    private final TransactionalOperator transactionalOperator;

    @Override
    public Mono<Usuario> findById(Long id) {
        return databaseClient.sql("""
                        SELECT id, nombre, email, password, telefono, direccion_envio, preferencias, enabled
                        FROM users WHERE id = :id
                        """)
                .bind("id", id)
                .map(this::mapBaseUser)
                .one()
                .flatMap(this::attachRoles);
    }

    @Override
    public Mono<Usuario> findByEmail(String email) {
        return databaseClient.sql("""
                        SELECT id, nombre, email, password, telefono, direccion_envio, preferencias, enabled
                        FROM users WHERE LOWER(email) = LOWER(:email)
                        """)
                .bind("email", email)
                .map(this::mapBaseUser)
                .one()
                .flatMap(this::attachRoles);
    }

    @Override
    public Mono<Boolean> existsByEmail(String email) {
        return databaseClient.sql("SELECT COUNT(1) AS total FROM users WHERE LOWER(email) = LOWER(:email)")
                .bind("email", email)
                .map((row, meta) -> {
                    Long count = row.get("total", Long.class);
                    return count != null && count > 0;
                })
                .one()
                .defaultIfEmpty(false);
    }

    @Override
    public Mono<Usuario> save(Usuario usuario) {
        Mono<Long> upsertUser = usuario.id() == null
                ? insertUser(usuario)
                : updateUser(usuario).thenReturn(usuario.id());

        Set<String> roleNames = usuario.roles() != null && !usuario.roles().isEmpty()
                ? usuario.roles()
                : Set.of("USER");

        return upsertUser
                .flatMap(userId -> syncRoles(userId, roleNames).then(findById(userId)))
                .as(transactionalOperator::transactional);
    }

    private Mono<Long> insertUser(Usuario u) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                INSERT INTO users (nombre, email, password, telefono, direccion_envio, preferencias, enabled)
                VALUES (:nombre, :email, :password, :telefono, :direccionEnvio, :preferencias, :enabled)
                RETURNING id
                """);
        spec = bindNullable(spec, "nombre", u.nombre(), String.class);
        spec = spec.bind("email", u.email())
                .bind("password", u.password())
                .bind("enabled", u.enabled());
        spec = bindNullable(spec, "telefono", u.telefono(), String.class);
        spec = bindNullable(spec, "direccionEnvio", u.direccionEnvio(), String.class);
        spec = bindNullable(spec, "preferencias", u.preferencias(), String.class);
        return spec.map((row, meta) -> row.get("id", Long.class)).one();
    }

    private Mono<Long> updateUser(Usuario u) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                UPDATE users
                SET nombre = :nombre, email = :email, password = :password,
                    telefono = :telefono, direccion_envio = :direccionEnvio,
                    preferencias = :preferencias, enabled = :enabled
                WHERE id = :id
                """);
        spec = bindNullable(spec, "nombre", u.nombre(), String.class);
        spec = spec.bind("email", u.email())
                .bind("password", u.password())
                .bind("enabled", u.enabled())
                .bind("id", u.id());
        spec = bindNullable(spec, "telefono", u.telefono(), String.class);
        spec = bindNullable(spec, "direccionEnvio", u.direccionEnvio(), String.class);
        spec = bindNullable(spec, "preferencias", u.preferencias(), String.class);
        return spec.fetch().rowsUpdated();
    }

    private Mono<Void> syncRoles(Long userId, Set<String> roleNames) {
        return databaseClient.sql("DELETE FROM users_roles WHERE user_id = :userId")
                .bind("userId", userId)
                .fetch()
                .rowsUpdated()
                .thenMany(Flux.fromIterable(roleNames))
                .concatMap(roleName -> {
                    String cleanName = roleName.replace("ROLE_", "");
                    return rolRepository.ensureRoleExists(cleanName)
                            .flatMap(rol -> databaseClient.sql("""
                                            INSERT INTO users_roles (user_id, role_id)
                                            VALUES (:userId, :roleId)
                                            ON CONFLICT DO NOTHING
                                            """)
                                    .bind("userId", userId)
                                    .bind("roleId", rol.id())
                                    .fetch()
                                    .rowsUpdated());
                })
                .then();
    }

    private Mono<Usuario> attachRoles(Usuario base) {
        return databaseClient.sql("""
                        SELECT r.name
                        FROM roles r
                        INNER JOIN users_roles ur ON ur.role_id = r.id
                        WHERE ur.user_id = :userId
                        """)
                .bind("userId", base.id())
                .map((row, meta) -> row.get("name", String.class))
                .all()
                .collectList()
                .map(list -> base.toBuilder().roles(new HashSet<>(list)).build());
    }

    private Usuario mapBaseUser(io.r2dbc.spi.Row row, io.r2dbc.spi.RowMetadata meta) {
        Boolean enabled = row.get("enabled", Boolean.class);
        return Usuario.builder()
                .id(row.get("id", Long.class))
                .nombre(row.get("nombre", String.class))
                .email(row.get("email", String.class))
                .password(row.get("password", String.class))
                .telefono(row.get("telefono", String.class))
                .direccionEnvio(row.get("direccion_envio", String.class))
                .preferencias(row.get("preferencias", String.class))
                .enabled(enabled == null || enabled)
                .roles(Set.of())
                .build();
    }

    private <T> DatabaseClient.GenericExecuteSpec bindNullable(
            DatabaseClient.GenericExecuteSpec spec, String name, T value, Class<T> type) {
        return value != null ? spec.bind(name, value) : spec.bindNull(name, type);
    }
}
