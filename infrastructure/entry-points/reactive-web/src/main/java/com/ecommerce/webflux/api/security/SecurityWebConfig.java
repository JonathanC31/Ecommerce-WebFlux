package com.ecommerce.webflux.api.security;

import com.ecommerce.webflux.model.usuario.gateways.JwtTokenGateway;
import com.ecommerce.webflux.usecase.auth.AuthUseCase;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.ReactiveAuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.SecurityWebFiltersOrder;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.client.registration.ReactiveClientRegistrationRepository;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.authentication.AuthenticationWebFilter;
import org.springframework.security.web.server.authentication.HttpStatusServerEntryPoint;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.web.cors.reactive.CorsConfigurationSource;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

@Configuration
@EnableWebFluxSecurity
public class SecurityWebConfig {

    @Bean
    public SecurityWebFilterChain springSecurityFilterChain(
            ServerHttpSecurity http,
            JwtTokenGateway jwtTokenGateway,
            AuthUseCase authUseCase,
            CorsConfigurationSource corsConfigurationSource,
            ReactiveOAuth2SuccessHandler oAuth2SuccessHandler,
            ObjectProvider<ReactiveClientRegistrationRepository> clientRegistrationProvider
    ) {
        ReactiveAuthenticationManager authManager = authentication -> {
            String token = (String) authentication.getCredentials();
            if (token == null || !jwtTokenGateway.isTokenValid(token)) {
                return Mono.empty();
            }

            Long uid = jwtTokenGateway.extractUserId(token);
            int tv = jwtTokenGateway.extractTokenVersion(token);

            return authUseCase.esSesionValida(uid, tv)
                    .flatMap(valida -> {
                        if (!Boolean.TRUE.equals(valida)) {
                            return Mono.empty();
                        }
                        String subject = jwtTokenGateway.extractEmail(token);
                        String nombre = (jwtTokenGateway instanceof JwtTokenAdapter adapter)
                                ? adapter.extractNombre(token)
                                : subject;
                        List<SimpleGrantedAuthority> authorities = jwtTokenGateway.extractRoles(token).stream()
                                .map(r -> r.startsWith("ROLE_") ? r : "ROLE_" + r)
                                .map(SimpleGrantedAuthority::new)
                                .toList();
                        Set<String> roleSet = authorities.stream()
                                .map(SimpleGrantedAuthority::getAuthority)
                                .collect(Collectors.toSet());

                        UsernamePasswordAuthenticationToken authToken =
                                new UsernamePasswordAuthenticationToken(subject, null, authorities);
                        authToken.setDetails(new AuthenticatedActor(uid, subject, nombre, roleSet));
                        return Mono.just(authToken);
                    });
        };

        AuthenticationWebFilter jwtWebFilter = new AuthenticationWebFilter(authManager);
        jwtWebFilter.setSecurityContextRepository(NoOpServerSecurityContextRepository.getInstance());
        jwtWebFilter.setServerAuthenticationConverter(exchange -> {
            String header = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
            if (header != null && header.startsWith("Bearer ")) {
                String token = header.substring(7).trim();
                return Mono.just(new UsernamePasswordAuthenticationToken(token, token));
            }
            // Soporta token por query param exclusivamente en endpoints EventSource SSE
            String path = exchange.getRequest().getPath().value();
            if (path.startsWith("/api/cocina/pedidos/stream") || path.startsWith("/api/operacion/stream")) {
                String queryToken = exchange.getRequest().getQueryParams().getFirst("token");
                if (queryToken != null && !queryToken.isBlank()) {
                    return Mono.just(new UsernamePasswordAuthenticationToken(queryToken, queryToken));
                }
            }
            return Mono.empty();
        });

        ServerHttpSecurity configured = http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
                .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
                .cors(cors -> cors.configurationSource(corsConfigurationSource))
                .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
                .exceptionHandling(ex -> ex.authenticationEntryPoint(
                        new HttpStatusServerEntryPoint(HttpStatus.UNAUTHORIZED)))
                .authorizeExchange(exchanges -> exchanges
                        .pathMatchers(HttpMethod.OPTIONS, "/**").permitAll()
                        .pathMatchers("/actuator/health/**", "/actuator/prometheus", "/uploads/**").permitAll()
                        .pathMatchers("/api/auth/**").permitAll()
                        .pathMatchers("/api/webhooks/whatsapp/**").permitAll()
                        .pathMatchers(HttpMethod.GET, "/api/producto/**").permitAll()
                        .pathMatchers(HttpMethod.POST, "/api/ventas").permitAll()
                        .pathMatchers(HttpMethod.GET, "/api/ventas/*/factura").authenticated()

                        // Bus SSE de Operación
                        .pathMatchers(HttpMethod.GET, "/api/operacion/stream")
                            .hasAnyRole("ADMIN", "CAJA", "MESERO", "DOMICILIARIO", "COCINA")

                        // Cocina: solo lectura para COCINA, CAJA y ADMIN (cerrada brecha de USER)
                        .pathMatchers(HttpMethod.GET, "/api/cocina/**").hasAnyRole("ADMIN", "CAJA", "COCINA")
                        .pathMatchers("/api/cocina/**").hasAnyRole("ADMIN", "CAJA", "DOMICILIARIO")

                        // Salón y Meseros
                        .pathMatchers(HttpMethod.PUT, "/api/salon/mesas/**").hasRole("ADMIN")
                        .pathMatchers(HttpMethod.GET, "/api/salon/mesas", "/api/salon/meseros")
                            .hasAnyRole("ADMIN", "CAJA", "MESERO")
                        .pathMatchers(HttpMethod.PUT, "/api/salon/pedidos/*/entregado", "/api/salon/pedidos/*/atendida")
                            .hasAnyRole("ADMIN", "MESERO")
                        .pathMatchers(HttpMethod.POST, "/api/salon/pedidos/*/solicitud-anulacion")
                            .hasAnyRole("ADMIN", "MESERO")
                        .pathMatchers("/api/salon/**").hasAnyRole("ADMIN", "CAJA", "MESERO")

                        // Caja y Turnos (historial completo exclusivo de ADMIN)
                        .pathMatchers(HttpMethod.GET, "/api/caja/turnos", "/api/caja/turnos/**").hasRole("ADMIN")
                        .pathMatchers("/api/caja/**").hasAnyRole("ADMIN", "CAJA")

                        // Domiciliarios
                        .pathMatchers("/api/domicilios/**").hasAnyRole("ADMIN", "CAJA", "DOMICILIARIO")

                        // Productos: marcar agotado permitido a ADMIN y CAJA (quitado a COCINA)
                        .pathMatchers(HttpMethod.PATCH, "/api/producto/*/disponibilidad").hasAnyRole("ADMIN", "CAJA")
                        .pathMatchers(HttpMethod.PUT, "/api/producto/*/disponibilidad").hasAnyRole("ADMIN", "CAJA")
                        .pathMatchers(HttpMethod.POST, "/api/producto/**").hasRole("ADMIN")
                        .pathMatchers(HttpMethod.PUT, "/api/producto/**").hasRole("ADMIN")
                        .pathMatchers(HttpMethod.DELETE, "/api/producto/**").hasRole("ADMIN")

                        // Reportes, Contabilidad y Personal (solo ADMIN)
                        .pathMatchers("/api/reportes/**").hasRole("ADMIN")
                        .pathMatchers("/api/contabilidad/**").hasRole("ADMIN")
                        .pathMatchers("/api/admin/**").hasRole("ADMIN")
                        .anyExchange().authenticated()
                )
                .addFilterAt(jwtWebFilter, SecurityWebFiltersOrder.AUTHENTICATION);

        if (clientRegistrationProvider.getIfAvailable() != null) {
            configured.oauth2Login(oauth2 -> oauth2.authenticationSuccessHandler(oAuth2SuccessHandler));
        }

        return configured.build();
    }
}
