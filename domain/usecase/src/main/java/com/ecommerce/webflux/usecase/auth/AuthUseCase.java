package com.ecommerce.webflux.usecase.auth;

import com.ecommerce.webflux.model.common.AppTime;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.usuario.AuthToken;
import com.ecommerce.webflux.model.usuario.Usuario;
import com.ecommerce.webflux.model.usuario.gateways.*;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;

import java.time.LocalTime;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.UUID;

@RequiredArgsConstructor
public class AuthUseCase {

    public static final String CLAVE_HORARIO_INICIO = "horario_staff_inicio";
    public static final String CLAVE_HORARIO_FIN = "horario_staff_fin";
    public static final String DEFAULT_HORARIO_INICIO = "08:00";
    public static final String DEFAULT_HORARIO_FIN = "23:00";

    private final UsuarioRepository usuarioRepository;
    private final RolRepository rolRepository;
    private final PasswordEncoderGateway passwordEncoderGateway;
    private final JwtTokenGateway jwtTokenGateway;
    private final ConfiguracionRepository configuracionRepository;
    private final TokenVersionCacheGateway tokenVersionCacheGateway;

    public Mono<AuthToken> login(String identificador, String rawPassword) {
        if (identificador == null || identificador.isBlank() || rawPassword == null || rawPassword.isBlank()) {
            return Mono.error(DomainException.badRequest("Usuario (o correo) y contraseña requeridos"));
        }
        String normalized = identificador.trim().toLowerCase();
        return usuarioRepository.findByIdentificador(normalized)
                .switchIfEmpty(Mono.error(DomainException.unauthorized("Credenciales inválidas")))
                .flatMap(user -> {
                    if (!user.enabled()) {
                        return Mono.error(DomainException.forbidden("La cuenta se encuentra deshabilitada"));
                    }
                    return passwordEncoderGateway.matches(rawPassword, user.password())
                            .flatMap(matches -> {
                                if (!Boolean.TRUE.equals(matches)) {
                                    return Mono.error(DomainException.unauthorized("Credenciales inválidas"));
                                }
                                return validarHorarioLaboralSiAplica(user)
                                        .then(Mono.defer(() -> cachearVersionYGenerarToken(user)));
                            });
                });
    }

    public Mono<Boolean> esSesionValida(Long userId, int tokenVersionEnJwt) {
        if (userId == null) {
            // Tokens emitidos antes de V3 sin claim uid continúan válidos hasta expirar
            return Mono.just(true);
        }
        return tokenVersionCacheGateway.obtenerVersionCacheada(userId)
                .flatMap(cachedVersion -> Mono.just(cachedVersion == tokenVersionEnJwt))
                .switchIfEmpty(Mono.defer(() -> usuarioRepository.findById(userId)
                        .flatMap(user -> {
                            if (!user.enabled()) {
                                return Mono.just(false);
                            }
                            return tokenVersionCacheGateway.guardarVersionCacheada(userId, user.tokenVersion())
                                    .thenReturn(user.tokenVersion() == tokenVersionEnJwt);
                        })
                        .defaultIfEmpty(false)));
    }

    private Mono<Void> validarHorarioLaboralSiAplica(Usuario user) {
        if (!user.isStaffSubjectToSchedule()) {
            return Mono.empty();
        }
        return Mono.zip(
                        configuracionRepository.obtenerValor(CLAVE_HORARIO_INICIO, DEFAULT_HORARIO_INICIO),
                        configuracionRepository.obtenerValor(CLAVE_HORARIO_FIN, DEFAULT_HORARIO_FIN)
                )
                .flatMap(tuple -> {
                    LocalTime inicio = parseHora(tuple.getT1(), LocalTime.of(8, 0));
                    LocalTime fin = parseHora(tuple.getT2(), LocalTime.of(23, 0));
                    LocalTime ahora = AppTime.currentTime();

                    boolean dentroDeHorario;
                    if (!fin.isBefore(inicio)) {
                        dentroDeHorario = !ahora.isBefore(inicio) && !ahora.isAfter(fin);
                    } else {
                        // Soporte por si el turno cruza medianoche (ej. 18:00 a 01:00)
                        dentroDeHorario = !ahora.isBefore(inicio) || !ahora.isAfter(fin);
                    }

                    if (!dentroDeHorario) {
                        return Mono.error(DomainException.forbidden(
                                "Tu cuenta solo puede usarse en horario de trabajo ("
                                        + tuple.getT1() + " – " + tuple.getT2() + ")"));
                    }
                    return Mono.empty();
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
                                        .tokenVersion(0)
                                        .roles(Set.of("USER"))
                                        .build();
                                return usuarioRepository.save(nuevo);
                            })
                            .flatMap(this::cachearVersionYGenerarToken);
                });
    }

    public Mono<AuthToken> loginOrRegisterOAuth2(String email, String nombre) {
        if (email == null || email.isBlank()) {
            return Mono.error(DomainException.badRequest("No se recibió email desde el proveedor OAuth2"));
        }
        String normalizedEmail = email.trim().toLowerCase();
        return usuarioRepository.findByEmail(normalizedEmail)
                .flatMap(existing -> {
                    if (!existing.enabled()) {
                        return Mono.error(DomainException.forbidden("La cuenta se encuentra deshabilitada"));
                    }
                    return Mono.just(existing);
                })
                .switchIfEmpty(Mono.defer(() -> rolRepository.ensureRoleExists("USER")
                        .then(passwordEncoderGateway.encode(UUID.randomUUID().toString()))
                        .flatMap(encoded -> usuarioRepository.save(Usuario.builder()
                                .nombre(nombre != null && !nombre.isBlank() ? nombre : normalizedEmail)
                                .email(normalizedEmail)
                                .password(encoded)
                                .enabled(true)
                                .tokenVersion(0)
                                .roles(Set.of("USER"))
                                .build()))))
                .flatMap(this::cachearVersionYGenerarToken);
    }

    private Mono<AuthToken> cachearVersionYGenerarToken(Usuario user) {
        Mono<Void> cacheOp = user.id() != null
                ? tokenVersionCacheGateway.guardarVersionCacheada(user.id(), user.tokenVersion())
                : Mono.empty();
        return cacheOp.then(Mono.fromSupplier(() -> {
            String jwt = jwtTokenGateway.generateToken(user);
            return new AuthToken(jwt, "Bearer", jwtTokenGateway.getExpirationMs(), user.nombre());
        }));
    }

    private LocalTime parseHora(String raw, LocalTime fallback) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            return LocalTime.parse(raw.trim());
        } catch (DateTimeParseException ex) {
            return fallback;
        }
    }
}
