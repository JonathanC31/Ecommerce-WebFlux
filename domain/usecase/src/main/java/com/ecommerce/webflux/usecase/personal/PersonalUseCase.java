package com.ecommerce.webflux.usecase.personal;

import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.usuario.Usuario;
import com.ecommerce.webflux.model.usuario.gateways.*;
import com.ecommerce.webflux.usecase.auth.AuthUseCase;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalTime;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Set;

@RequiredArgsConstructor
public class PersonalUseCase {

    private static final Set<String> ROLES_STAFF_PERMITIDOS = Set.of(
            "ADMIN", "CAJA", "MESERO", "DOMICILIARIO", "COCINA"
    );

    private final UsuarioRepository usuarioRepository;
    private final RolRepository rolRepository;
    private final PasswordEncoderGateway passwordEncoderGateway;
    private final ConfiguracionRepository configuracionRepository;
    private final TokenVersionCacheGateway tokenVersionCacheGateway;

    public record HorarioLaboral(String inicio, String fin) {
    }

    public Flux<Usuario> listarPersonal() {
        return usuarioRepository.findAllStaff();
    }

    public Flux<Usuario> listarMeserosActivos() {
        return usuarioRepository.findByRole("MESERO")
                .filter(Usuario::enabled);
    }

    public Mono<Usuario> crearPersonal(String username, String nombre, String rawPassword, String rol) {
        if (username == null || username.isBlank()) {
            return Mono.error(DomainException.badRequest("El usuario de acceso es obligatorio (ej: meserayeimi)"));
        }
        if (rawPassword == null || rawPassword.length() < 4) {
            return Mono.error(DomainException.badRequest("La contraseña debe tener al menos 4 caracteres"));
        }
        String rolNormalizado = normalizarRol(rol);
        String userNormalizado = username.trim().toLowerCase().replaceAll("\\s+", "");
        String emailOpcional = userNormalizado.contains("@") ? userNormalizado : null;
        String usernameFinal = userNormalizado.contains("@") ? null : userNormalizado;

        Mono<Boolean> checkDuplicado = usernameFinal != null
                ? usuarioRepository.existsByUsername(usernameFinal)
                : usuarioRepository.existsByEmail(emailOpcional);

        return checkDuplicado.flatMap(existe -> {
            if (Boolean.TRUE.equals(existe)) {
                return Mono.error(DomainException.conflict("Ya existe una cuenta con el usuario: " + userNormalizado));
            }
            return rolRepository.ensureRoleExists(rolNormalizado)
                    .then(passwordEncoderGateway.encode(rawPassword))
                    .flatMap(encoded -> usuarioRepository.save(Usuario.builder()
                            .nombre(nombre != null && !nombre.isBlank() ? nombre.trim() : userNormalizado)
                            .username(usernameFinal)
                            .email(emailOpcional)
                            .password(encoded)
                            .enabled(true)
                            .tokenVersion(0)
                            .roles(Set.of(rolNormalizado))
                            .build()));
        });
    }

    public Mono<Usuario> actualizarPersonal(Long id, String nombre, String rol, Boolean enabled, String nuevaPassword) {
        if (id == null) {
            return Mono.error(DomainException.badRequest("Identificador de usuario requerido"));
        }
        return usuarioRepository.findById(id)
                .switchIfEmpty(Mono.error(DomainException.notFound("Usuario no encontrado: " + id)))
                .flatMap(actual -> {
                    boolean cambiaClave = nuevaPassword != null && !nuevaPassword.isBlank();
                    boolean deshabilita = enabled != null && !enabled && actual.enabled();
                    boolean cambiaRol = rol != null && !rol.isBlank() && !actual.hasRole(rol.trim().toUpperCase());
                    boolean revocarSesion = cambiaClave || deshabilita || cambiaRol;

                    Set<String> nuevosRoles = (rol != null && !rol.isBlank())
                            ? Set.of(normalizarRol(rol))
                            : actual.roles();

                    Mono<String> passwordMono = cambiaClave
                            ? passwordEncoderGateway.encode(nuevaPassword)
                            : Mono.just(actual.password());

                    int nuevaVersion = revocarSesion ? actual.tokenVersion() + 1 : actual.tokenVersion();

                    return passwordMono.flatMap(pwd -> {
                        Usuario actualizado = actual.toBuilder()
                                .nombre(nombre != null && !nombre.isBlank() ? nombre.trim() : actual.nombre())
                                .password(pwd)
                                .enabled(enabled != null ? enabled : actual.enabled())
                                .tokenVersion(nuevaVersion)
                                .roles(nuevosRoles)
                                .build();
                        return usuarioRepository.save(actualizado);
                    }).flatMap(saved -> tokenVersionCacheGateway.invalidarUsuario(saved.id()).thenReturn(saved));
                });
    }

    public Mono<HorarioLaboral> obtenerHorarioLaboral() {
        return configuracionRepository.obtenerTodas()
                .map( (Map<String, String> mapa) -> new HorarioLaboral(
                        mapa.getOrDefault(AuthUseCase.CLAVE_HORARIO_INICIO, AuthUseCase.DEFAULT_HORARIO_INICIO),
                        mapa.getOrDefault(AuthUseCase.CLAVE_HORARIO_FIN, AuthUseCase.DEFAULT_HORARIO_FIN)
                ));
    }

    public Mono<HorarioLaboral> actualizarHorarioLaboral(String inicio, String fin) {
        validarFormatoHora(inicio);
        validarFormatoHora(fin);
        String i = inicio.trim();
        String f = fin.trim();
        return configuracionRepository.guardarValor(AuthUseCase.CLAVE_HORARIO_INICIO, i)
                .then(configuracionRepository.guardarValor(AuthUseCase.CLAVE_HORARIO_FIN, f))
                .thenReturn(new HorarioLaboral(i, f));
    }

    private String normalizarRol(String rol) {
        if (rol == null || rol.isBlank()) {
            throw DomainException.badRequest("El rol es obligatorio");
        }
        String clean = rol.trim().toUpperCase().replace("ROLE_", "");
        if (!ROLES_STAFF_PERMITIDOS.contains(clean)) {
            throw DomainException.badRequest("Rol de personal no válido: " + rol);
        }
        return clean;
    }

    private void validarFormatoHora(String raw) {
        if (raw == null || raw.isBlank()) {
            throw DomainException.badRequest("Debe indicar hora de inicio y fin en formato HH:mm");
        }
        try {
            LocalTime.parse(raw.trim());
        } catch (DateTimeParseException ex) {
            throw DomainException.badRequest("Formato de hora inválido (use HH:mm, ej. 08:00): " + raw);
        }
    }
}
