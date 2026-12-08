package com.ecommerce.webflux.usecase.auth;

import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.usuario.AuthToken;
import com.ecommerce.webflux.model.usuario.Usuario;
import com.ecommerce.webflux.model.usuario.gateways.JwtTokenGateway;
import com.ecommerce.webflux.model.usuario.gateways.PasswordEncoderGateway;
import com.ecommerce.webflux.model.usuario.gateways.RolRepository;
import com.ecommerce.webflux.model.usuario.gateways.UsuarioRepository;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;

import java.util.Set;
import java.util.UUID;

@RequiredArgsConstructor
public class AuthUseCase {

    private final UsuarioRepository usuarioRepository;
    private final RolRepository rolRepository;
    private final PasswordEncoderGateway passwordEncoderGateway;
    private final JwtTokenGateway jwtTokenGateway;

    public Mono<AuthToken> login(String email, String rawPassword) {
        if (email == null || email.isBlank() || rawPassword == null || rawPassword.isBlank()) {
            return Mono.error(DomainException.badRequest("Email y contraseña requeridos"));
        }
        String normalizedEmail = email.trim().toLowerCase();
        return usuarioRepository.findByEmail(normalizedEmail)
                .switchIfEmpty(Mono.error(DomainException.unauthorized("Credenciales inválidas")))
                .flatMap(user -> {
                    if (!user.enabled()) {
                        return Mono.error(DomainException.forbidden("La cuenta se encuentra deshabilitada"));
                    }
                    return passwordEncoderGateway.matches(rawPassword, user.password())
                            .flatMap(matches -> Boolean.TRUE.equals(matches)
                                    ? Mono.just(buildAuthToken(user))
                                    : Mono.error(DomainException.unauthorized("Credenciales inválidas")));
                });
    }

    public Mono<AuthToken> register(String nombre, String email, String rawPassword,
                                    String telefono, String direccionEnvio, String preferencias) {
        if (email == null || email.isBlank() || rawPassword == null || rawPassword.isBlank()) {
            return Mono.error(DomainException.badRequest("Email y contraseña requeridos"));
        }
        String normalizedEmail = email.trim().toLowerCase();
        return usuarioRepository.existsByEmail(normalizedEmail)
                .flatMap(exists -> {
                    if (Boolean.TRUE.equals(exists)) {
                        return Mono.error(DomainException.conflict("El email ya está registrado"));
                    }
                    return rolRepository.ensureRoleExists("USER")
                            .then(passwordEncoderGateway.encode(rawPassword))
                            .flatMap(encodedPassword -> {
                                Usuario nuevo = Usuario.builder()
                                        .nombre(nombre != null && !nombre.isBlank() ? nombre.trim() : "Cliente")
                                        .email(normalizedEmail)
                                        .password(encodedPassword)
                                        .telefono(telefono)
                                        .direccionEnvio(direccionEnvio)
                                        .preferencias(preferencias)
                                        .enabled(true)
                                        .roles(Set.of("USER"))
                                        .build();
                                return usuarioRepository.save(nuevo);
                            })
                            .map(this::buildAuthToken);
                });
    }

    public Mono<AuthToken> loginOrRegisterOAuth2(String email, String nombre) {
        if (email == null || email.isBlank()) {
            return Mono.error(DomainException.badRequest("No se recibió email desde el proveedor OAuth2"));
        }
        String normalizedEmail = email.trim().toLowerCase();
        return usuarioRepository.findByEmail(normalizedEmail)
                .switchIfEmpty(Mono.defer(() -> rolRepository.ensureRoleExists("USER")
                        .then(passwordEncoderGateway.encode(UUID.randomUUID().toString()))
                        .flatMap(encoded -> usuarioRepository.save(Usuario.builder()
                                .nombre(nombre != null && !nombre.isBlank() ? nombre : normalizedEmail)
                                .email(normalizedEmail)
                                .password(encoded)
                                .enabled(true)
                                .roles(Set.of("USER"))
                                .build()))))
                .map(this::buildAuthToken);
    }

    private AuthToken buildAuthToken(Usuario user) {
        String jwt = jwtTokenGateway.generateToken(user);
        return new AuthToken(jwt, "Bearer", jwtTokenGateway.getExpirationMs(), user.nombre());
    }
}
