package com.ecommerce.webflux.model.usuario.gateways;

import com.ecommerce.webflux.model.usuario.Usuario;

import java.util.List;

public interface JwtTokenGateway {
    String generateToken(Usuario usuario);
    String extractEmail(String token);
    Long extractUserId(String token);
    int extractTokenVersion(String token);
    List<String> extractRoles(String token);
    boolean isTokenValid(String token);
    long getExpirationMs();
}
