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

    private static final String SELECT_USER_COLS = """
            SELECT id, nombre, username, email, password, telefono, direccion_envio, preferencias, enabled, token_version
            FROM users
            """;

    private final DatabaseClient databaseClient;
    private final RolRepository rolRepository;
    private final TransactionalOperator transactionalOperator;

    @Override
    public Mono<Usuario> findById(Long id) {
        return databaseClient.sql(SELECT_USER_COLS + " WHERE id = :id")
                .bind("id", id)
                .map(this::mapBaseUser)
                .one()
                .flatMap(this::attachRoles);
    }

    @Override
    public Mono<Usuario> findByEmail(String email) {
        if (email == null || email.isBlank()) {
            return Mono.empty();
        }
        return databaseClient.sql(SELECT_USER_COLS + " WHERE LOWER(email) = LOWER(:email)")
                .bind("email", email.trim())
                .map(this::mapBaseUser)
                .one()
                .flatMap(this::attachRoles);
    }

    @Override
    public Mono<Usuario> findByUsername(String username) {
        if (username == null || username.isBlank()) {
            return Mono.empty();
        }
        return databaseClient.sql(SELECT_USER_COLS + " WHERE LOWER(username) = LOWER(:username)")
                .bind("username", username.trim())
                .map(this::mapBaseUser)
                .one()
                .flatMap(this::attachRoles);
    }

    @Override
    public Mono<Usuario> findByIdentificador(String identificador) {
        if (identificador == null || identificador.isBlank()) {
            return Mono.empty();
        }
        String norm = identificador.trim();
        if (norm.contains("@")) {
            return findByEmail(norm).switchIfEmpty(Mono.defer(() -> findByUsername(norm)));
        }
        return findByUsername(norm).switchIfEmpty(Mono.defer(() -> findByEmail(norm)));
    }

    @Override
    public Mono<Boolean> existsByEmail(String email) {
        if (email == null || email.isBlank()) {
            return Mono.just(false);
        }
        return databaseClient.sql("SELECT COUNT(1) AS total FROM users WHERE LOWER(email) = LOWER(:email)")
                .bind("email", email.trim())
                .map((row, meta) -> {
                    Long count = row.get("total", Long.class);
                    return count != null && count > 0;
                })
                .one()
                .defaultIfEmpty(false);
    }

    @Override
    public Mono<Boolean> existsByUsername(String username) {
        if (username == null || username.isBlank()) {
            return Mono.just(false);
        }
        return databaseClient.sql("SELECT COUNT(1) AS total FROM users WHERE LOWER(username) = LOWER(:username)")
                .bind("username", username.trim())
                .map((row, meta) -> {
                    Long count = row.get("total", Long.class);
                    return count != null && count > 0;
                })
                .one()
                .defaultIfEmpty(false);
    }

    @Override
    public Flux<Usuario> findAllStaff() {
        return databaseClient.sql("""
                        SELECT DISTINCT u.id, u.nombre, u.username, u.email, u.password,
                               u.telefono, u.direccion_envio, u.preferencias, u.enabled, u.token_version
                        FROM users u
                        INNER JOIN users_roles ur ON ur.user_id = u.id
                        INNER JOIN roles r ON r.id = ur.role_id
                        WHERE r.name IN ('ADMIN', 'CAJA', 'MESERO', 'DOMICILIARIO', 'COCINA')
                        ORDER BY u.id ASC
                        """)
                .map(this::mapBaseUser)
                .all()
                .concatMap(this::attachRoles);
    }

    @Override
    public Flux<Usuario> findByRole(String roleName) {
        String clean = roleName == null ? "" : roleName.trim().toUpperCase().replace("ROLE_", "");
        return databaseClient.sql("""
                        SELECT DISTINCT u.id, u.nombre, u.username, u.email, u.password,
                               u.telefono, u.direccion_envio, u.preferencias, u.enabled, u.token_version
                        FROM users u
                        INNER JOIN users_roles ur ON ur.user_id = u.id
                        INNER JOIN roles r ON r.id = ur.role_id
                        WHERE r.name = :roleName
                        ORDER BY u.nombre ASC
                        """)
                .bind("roleName", clean)
                .map(this::mapBaseUser)
                .all()
                .concatMap(this::attachRoles);
    }

    @Override
    public Mono<Integer> incrementTokenVersion(Long userId) {
        return databaseClient.sql("""
                        UPDATE users
                        SET token_version = COALESCE(token_version, 0) + 1
                        WHERE id = :userId
                        RETURNING token_version
                        """)
                .bind("userId", userId)
                .map((row, meta) -> row.get("token_version", Integer.class))
                .one();
    }

    @Override
    public Flux<Long> incrementTokenVersionByRole(String roleName) {
        String clean = roleName == null ? "" : roleName.trim().toUpperCase().replace("ROLE_", "");
        return databaseClient.sql("""
                        UPDATE users
                        SET token_version = COALESCE(token_version, 0) + 1
                        WHERE id IN (
                            SELECT ur.user_id
                            FROM users_roles ur
                            INNER JOIN roles r ON r.id = ur.role_id
                            WHERE r.name = :roleName
                        )
                        RETURNING id
                        """)
                .bind("roleName", clean)
                .map((row, meta) -> row.get("id", Long.class))
                .all();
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
                INSERT INTO users (nombre, username, email, password, telefono, direccion_envio, preferencias, enabled, token_version)
                VALUES (:nombre, :username, :email, :password, :telefono, :direccionEnvio, :preferencias, :enabled, :tokenVersion)
                RETURNING id
                """);
        spec = bindNullable(spec, "nombre", u.nombre(), String.class);
        spec = bindNullable(spec, "username", u.username(), String.class);
        spec = bindNullable(spec, "email", u.email(), String.class);
        spec = spec.bind("password", u.password())
                .bind("enabled", u.enabled())
                .bind("tokenVersion", u.tokenVersion());
        spec = bindNullable(spec, "telefono", u.telefono(), String.class);
        spec = bindNullable(spec, "direccionEnvio", u.direccionEnvio(), String.class);
        spec = bindNullable(spec, "preferencias", u.preferencias(), String.class);
        return spec.map((row, meta) -> row.get("id", Long.class)).one();
    }

    private Mono<Long> updateUser(Usuario u) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql("""
                UPDATE users
                SET nombre = :nombre, username = :username, email = :email, password = :password,
                    telefono = :telefono, direccion_envio = :direccionEnvio,
                    preferencias = :preferencias, enabled = :enabled, token_version = :tokenVersion
                WHERE id = :id
                """);
        spec = bindNullable(spec, "nombre", u.nombre(), String.class);
        spec = bindNullable(spec, "username", u.username(), String.class);
        spec = bindNullable(spec, "email", u.email(), String.class);
        spec = spec.bind("password", u.password())
                .bind("enabled", u.enabled())
                .bind("tokenVersion", u.tokenVersion())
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
        Integer tv = row.get("token_version", Integer.class);
        return Usuario.builder()
                .id(row.get("id", Long.class))
                .nombre(row.get("nombre", String.class))
                .username(row.get("username", String.class))
                .email(row.get("email", String.class))
                .password(row.get("password", String.class))
                .telefono(row.get("telefono", String.class))
                .direccionEnvio(row.get("direccion_envio", String.class))
                .preferencias(row.get("preferencias", String.class))
                .enabled(enabled == null || enabled)
                .tokenVersion(tv != null ? tv : 0)
                .roles(Set.of())
                .build();
    }

    private <T> DatabaseClient.GenericExecuteSpec bindNullable(
            DatabaseClient.GenericExecuteSpec spec, String name, T value, Class<T> type) {
        return value != null ? spec.bind(name, value) : spec.bindNull(name, type);
    }
}
