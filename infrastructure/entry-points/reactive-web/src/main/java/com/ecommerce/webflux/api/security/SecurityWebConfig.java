package com.ecommerce.webflux.api.security;

import com.ecommerce.webflux.model.usuario.gateways.JwtTokenGateway;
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

@Configuration
@EnableWebFluxSecurity
public class SecurityWebConfig {

    @Bean
    public SecurityWebFilterChain springSecurityFilterChain(
            ServerHttpSecurity http,
            JwtTokenGateway jwtTokenGateway,
            CorsConfigurationSource corsConfigurationSource,
            ReactiveOAuth2SuccessHandler oAuth2SuccessHandler,
            ObjectProvider<ReactiveClientRegistrationRepository> clientRegistrationProvider
    ) {
        ReactiveAuthenticationManager authManager = authentication -> {
            String token = (String) authentication.getCredentials();
            if (token == null || !jwtTokenGateway.isTokenValid(token)) {
                return Mono.empty();
            }
            String email = jwtTokenGateway.extractEmail(token);
            List<SimpleGrantedAuthority> authorities = jwtTokenGateway.extractRoles(token).stream()
                    .map(r -> r.startsWith("ROLE_") ? r : "ROLE_" + r)
                    .map(SimpleGrantedAuthority::new)
                    .toList();
            return Mono.just(new UsernamePasswordAuthenticationToken(email, null, authorities));
        };

        AuthenticationWebFilter jwtWebFilter = new AuthenticationWebFilter(authManager);
        jwtWebFilter.setSecurityContextRepository(NoOpServerSecurityContextRepository.getInstance());
        jwtWebFilter.setServerAuthenticationConverter(exchange -> {
            String header = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
            if (header != null && header.startsWith("Bearer ")) {
                String token = header.substring(7).trim();
                return Mono.just(new UsernamePasswordAuthenticationToken(token, token));
            }
            // Soporta token por query param únicamente para EventSource SSE de Cocina
            String path = exchange.getRequest().getPath().value();
            if (path.startsWith("/api/cocina/pedidos/stream")) {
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
                        .pathMatchers("/api/cocina/**").hasAnyRole("USER", "COCINA", "ADMIN")
                        .pathMatchers(HttpMethod.POST, "/api/producto/**").hasRole("ADMIN")
                        .pathMatchers(HttpMethod.PUT, "/api/producto/**").hasRole("ADMIN")
                        .pathMatchers(HttpMethod.PATCH, "/api/producto/**").hasAnyRole("COCINA", "ADMIN")
                        .pathMatchers(HttpMethod.DELETE, "/api/producto/**").hasRole("ADMIN")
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
