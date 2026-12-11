package com.ecommerce.webflux.api.security;

import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import reactor.core.publisher.Mono;

import java.util.Set;
import java.util.stream.Collectors;

public record AuthenticatedActor(
        Long userId,
        String identificador,
        String nombre,
        Set<String> roles
) {
    public boolean isStaff() {
        return roles.stream().anyMatch(r ->
                r.equals("ROLE_ADMIN")
                        || r.equals("ROLE_CAJA")
                        || r.equals("ROLE_MESERO")
                        || r.equals("ROLE_DOMICILIARIO")
                        || r.equals("ROLE_COCINA")
        );
    }

    public static Mono<AuthenticatedActor> current() {
        return ReactiveSecurityContextHolder.getContext()
                .map(SecurityContext::getAuthentication)
                .filter(Authentication::isAuthenticated)
                .map(AuthenticatedActor::fromAuthentication);
    }

    public static AuthenticatedActor fromAuthentication(Authentication auth) {
        Set<String> roles = auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .collect(Collectors.toSet());
        if (auth.getDetails() instanceof AuthenticatedActor actor) {
            return actor;
        }
        return new AuthenticatedActor(null, auth.getName(), auth.getName(), roles);
    }
}
