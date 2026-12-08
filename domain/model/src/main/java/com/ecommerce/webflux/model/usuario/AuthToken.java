package com.ecommerce.webflux.model.usuario;

public record AuthToken(
        String token,
        String tokenType,
        long expiresIn,
        String nombre
) {
}
