package com.ecommerce.webflux.config;

import com.ecommerce.webflux.model.usuario.Usuario;
import com.ecommerce.webflux.model.usuario.gateways.PasswordEncoderGateway;
import com.ecommerce.webflux.model.usuario.gateways.RolRepository;
import com.ecommerce.webflux.model.usuario.gateways.UsuarioRepository;
import io.r2dbc.spi.ConnectionFactory;
import lombok.extern.java.Log;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.core.io.ClassPathResource;
import org.springframework.r2dbc.connection.init.ConnectionFactoryInitializer;
import org.springframework.r2dbc.connection.init.ResourceDatabasePopulator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Set;
import java.util.logging.Level;

@Log
@Configuration
public class DatabaseBootstrapConfig {

    private final RolRepository rolRepository;
    private final UsuarioRepository usuarioRepository;
    private final PasswordEncoderGateway passwordEncoderGateway;
    private final boolean schemaInitEnabled;
    private final boolean seedMenuEnabled;
    private final String bootstrapAdminEmail;
    private final String bootstrapAdminPassword;
    private final String bootstrapAdminName;

    public DatabaseBootstrapConfig(
            RolRepository rolRepository,
            UsuarioRepository usuarioRepository,
            PasswordEncoderGateway passwordEncoderGateway,
            @Value("${app.db.init-schema:true}") boolean schemaInitEnabled,
            @Value("${app.db.seed-menu:true}") boolean seedMenuEnabled,
            @Value("${app.security.bootstrap-admin.email:}") String bootstrapAdminEmail,
            @Value("${app.security.bootstrap-admin.password:}") String bootstrapAdminPassword,
            @Value("${app.security.bootstrap-admin.name:Administrador}") String bootstrapAdminName
    ) {
        this.rolRepository = rolRepository;
        this.usuarioRepository = usuarioRepository;
        this.passwordEncoderGateway = passwordEncoderGateway;
        this.schemaInitEnabled = schemaInitEnabled;
        this.seedMenuEnabled = seedMenuEnabled;
        this.bootstrapAdminEmail = bootstrapAdminEmail;
        this.bootstrapAdminPassword = bootstrapAdminPassword;
        this.bootstrapAdminName = bootstrapAdminName;
    }

    @Bean
    public ConnectionFactoryInitializer connectionFactoryInitializer(ConnectionFactory connectionFactory) {
        ConnectionFactoryInitializer initializer = new ConnectionFactoryInitializer();
        initializer.setConnectionFactory(connectionFactory);
        initializer.setEnabled(schemaInitEnabled);
        ResourceDatabasePopulator populator = new ResourceDatabasePopulator(
                new ClassPathResource("db/migration/V1__init_schema.sql")
        );
        if (seedMenuEnabled) {
            populator.addScript(new ClassPathResource("db/migration/V2__seed_menu_chowyinn.sql"));
        }
        populator.addScript(new ClassPathResource("db/migration/V3__operacion_salon_caja.sql"));
        initializer.setDatabasePopulator(populator);
        return initializer;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void seedRolesAndOptionalAdmin() {
        if (!schemaInitEnabled) {
            return;
        }
        Flux.fromIterable(List.of("ADMIN", "USER", "COCINA", "CAJA", "MESERO", "DOMICILIARIO"))
                .concatMap(rolRepository::ensureRoleExists)
                .then(Mono.defer(this::seedAdminIfConfigured))
                .doOnError(err -> log.log(Level.WARNING, "No se pudo ejecutar semilla inicial: {0}", err.getMessage()))
                .subscribe();
    }

    private Mono<Void> seedAdminIfConfigured() {
        // Sin credenciales por defecto en código: solo crea admin si se inyectan las variables de entorno
        if (bootstrapAdminEmail == null || bootstrapAdminEmail.isBlank()
                || bootstrapAdminPassword == null || bootstrapAdminPassword.isBlank()) {
            return Mono.empty();
        }
        String normalizedEmail = bootstrapAdminEmail.trim().toLowerCase();
        return usuarioRepository.existsByEmail(normalizedEmail)
                .flatMap(exists -> {
                    if (Boolean.TRUE.equals(exists)) {
                        return Mono.empty();
                    }
                    return passwordEncoderGateway.encode(bootstrapAdminPassword)
                            .flatMap(encoded -> usuarioRepository.save(Usuario.builder()
                                    .nombre(bootstrapAdminName)
                                    .email(normalizedEmail)
                                    .password(encoded)
                                    .enabled(true)
                                    .roles(Set.of("ADMIN", "USER"))
                                    .build()))
                            .doOnSuccess(u -> log.log(Level.INFO, "Usuario administrador bootstrap inicializado desde entorno"))
                            .then();
                });
    }
}
