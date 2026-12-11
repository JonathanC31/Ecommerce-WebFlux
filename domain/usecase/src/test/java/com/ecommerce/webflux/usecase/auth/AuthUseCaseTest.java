package com.ecommerce.webflux.usecase.auth;

import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.usuario.Usuario;
import com.ecommerce.webflux.model.usuario.gateways.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AuthUseCaseTest {

    @Mock
    private UsuarioRepository usuarioRepository;
    @Mock
    private RolRepository rolRepository;
    @Mock
    private PasswordEncoderGateway passwordEncoderGateway;
    @Mock
    private JwtTokenGateway jwtTokenGateway;
    @Mock
    private ConfiguracionRepository configuracionRepository;
    @Mock
    private TokenVersionCacheGateway tokenVersionCacheGateway;

    private AuthUseCase authUseCase;

    @BeforeEach
    void setUp() {
        authUseCase = new AuthUseCase(
                usuarioRepository,
                rolRepository,
                passwordEncoderGateway,
                jwtTokenGateway,
                configuracionRepository,
                tokenVersionCacheGateway
        );
    }

    @Test
    void loginPermiteUsuarioSinArrobaDentroDeHorario() {
        Usuario mesera = Usuario.builder()
                .id(15L)
                .nombre("Yeimi")
                .username("meserayeimi")
                .password("$2a$hash")
                .enabled(true)
                .tokenVersion(2)
                .roles(Set.of("MESERO"))
                .build();

        when(usuarioRepository.findByIdentificador("meserayeimi")).thenReturn(Mono.just(mesera));
        when(passwordEncoderGateway.matches("clave123", "$2a$hash")).thenReturn(Mono.just(true));
        // Ventana 00:00 - 23:59 para que el test sea determinista a cualquier hora de ejecución
        when(configuracionRepository.obtenerValor(eqOrAny(AuthUseCase.CLAVE_HORARIO_INICIO), anyString()))
                .thenReturn(Mono.just("00:00"));
        when(configuracionRepository.obtenerValor(eqOrAny(AuthUseCase.CLAVE_HORARIO_FIN), anyString()))
                .thenReturn(Mono.just("23:59"));
        when(tokenVersionCacheGateway.guardarVersionCacheada(15L, 2)).thenReturn(Mono.empty());
        when(jwtTokenGateway.generateToken(any())).thenReturn("jwt-yeimi");
        when(jwtTokenGateway.getExpirationMs()).thenReturn(43200000L);

        StepVerifier.create(authUseCase.login("meserayeimi", "clave123"))
                .assertNext(token -> {
                    assertEquals("jwt-yeimi", token.token());
                    assertEquals("Yeimi", token.nombre());
                })
                .verifyComplete();
    }

    @Test
    void loginRechazaMeseroFueraDeHorarioLaboralPeroPermiteCaja() {
        Usuario mesera = Usuario.builder()
                .id(15L)
                .nombre("Yeimi")
                .username("meserayeimi")
                .password("$2a$hash")
                .enabled(true)
                .roles(Set.of("MESERO"))
                .build();

        Usuario caja = Usuario.builder()
                .id(16L)
                .nombre("Caja Principal")
                .username("caja")
                .password("$2a$hash")
                .enabled(true)
                .tokenVersion(0)
                .roles(Set.of("CAJA"))
                .build();

        when(usuarioRepository.findByIdentificador("meserayeimi")).thenReturn(Mono.just(mesera));
        when(usuarioRepository.findByIdentificador("caja")).thenReturn(Mono.just(caja));
        when(passwordEncoderGateway.matches("clave123", "$2a$hash")).thenReturn(Mono.just(true));
        // Ventana imposible de 1 segundo (03:00 a 03:00) para forzar fuera de horario
        when(configuracionRepository.obtenerValor(AuthUseCase.CLAVE_HORARIO_INICIO, AuthUseCase.DEFAULT_HORARIO_INICIO))
                .thenReturn(Mono.just("03:00"));
        when(configuracionRepository.obtenerValor(AuthUseCase.CLAVE_HORARIO_FIN, AuthUseCase.DEFAULT_HORARIO_FIN))
                .thenReturn(Mono.just("03:01"));
        when(tokenVersionCacheGateway.guardarVersionCacheada(16L, 0)).thenReturn(Mono.empty());
        when(jwtTokenGateway.generateToken(any())).thenReturn("jwt-caja");

        StepVerifier.create(authUseCase.login("meserayeimi", "clave123"))
                .expectError(DomainException.class)
                .verify();

        // Caja sí puede entrar fuera del horario para abrir o cerrar turno
        StepVerifier.create(authUseCase.login("caja", "clave123"))
                .assertNext(t -> assertEquals("jwt-caja", t.token()))
                .verifyComplete();
    }

    @Test
    void esSesionValidaRechazaTokenRevocadoAlInstante() {
        when(tokenVersionCacheGateway.obtenerVersionCacheada(15L)).thenReturn(Mono.just(4));

        StepVerifier.create(authUseCase.esSesionValida(15L, 3))
                .assertNext(valida -> assertFalse(valida))
                .verifyComplete();
    }

    private static String eqOrAny(String expected) {
        return org.mockito.ArgumentMatchers.eq(expected);
    }
}
