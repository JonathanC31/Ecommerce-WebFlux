package com.ecommerce.webflux.model.usuario;

import lombok.Builder;

import java.util.Set;

@Builder(toBuilder = true)
public record Usuario(
        Long id,
        String nombre,
        String email,
        String password,
        String telefono,
        String direccionEnvio,
        String preferencias,
        boolean enabled,
        Set<String> roles
) {
    public boolean isAdmin() {
        return roles != null && (roles.contains("ADMIN") || roles.contains("ROLE_ADMIN"));
    }
}
