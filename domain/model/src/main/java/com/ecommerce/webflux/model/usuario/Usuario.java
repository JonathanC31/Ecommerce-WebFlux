package com.ecommerce.webflux.model.usuario;

import lombok.Builder;

import java.util.Set;

@Builder(toBuilder = true)
public record Usuario(
        Long id,
        String nombre,
        String username,
        String email,
        String password,
        String telefono,
        String direccionEnvio,
        String preferencias,
        boolean enabled,
        int tokenVersion,
        Set<String> roles
) {
    public String identificadorPrincipal() {
        if (username != null && !username.isBlank()) {
            return username.trim();
        }
        return email != null ? email.trim() : "";
    }

    public boolean hasRole(String role) {
        if (roles == null || role == null) {
            return false;
        }
        String raw = role.startsWith("ROLE_") ? role.substring(5) : role;
        String prefixed = "ROLE_" + raw;
        return roles.contains(raw) || roles.contains(prefixed);
    }

    public boolean isAdmin() {
        return hasRole("ADMIN");
    }

    public boolean isCaja() {
        return hasRole("CAJA");
    }

    public boolean isStaffSubjectToSchedule() {
        if (isAdmin() || isCaja()) {
            return false;
        }
        return hasRole("MESERO") || hasRole("COCINA") || hasRole("DOMICILIARIO");
    }
}
