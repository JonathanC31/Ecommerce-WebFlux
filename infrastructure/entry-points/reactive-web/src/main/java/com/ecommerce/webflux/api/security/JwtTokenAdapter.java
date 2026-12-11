package com.ecommerce.webflux.api.security;

import com.ecommerce.webflux.model.usuario.Usuario;
import com.ecommerce.webflux.model.usuario.gateways.JwtTokenGateway;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.io.Decoders;
import io.jsonwebtoken.security.Keys;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Date;
import java.util.List;

@Component
public class JwtTokenAdapter implements JwtTokenGateway {

    private final SecretKey signingKey;
    private final long expirationMs;

    public JwtTokenAdapter(
            @Value("${app.security.jwt.secret}") String secret,
            @Value("${app.security.jwt.expiration-ms:43200000}") long expirationMs
    ) {
        this.signingKey = buildKey(secret);
        this.expirationMs = expirationMs;
    }

    @Override
    public String generateToken(Usuario usuario) {
        List<String> roles = usuario.roles() == null || usuario.roles().isEmpty()
                ? List.of("ROLE_USER")
                : usuario.roles().stream()
                        .map(r -> r.startsWith("ROLE_") ? r : "ROLE_" + r)
                        .toList();

        Date now = new Date();
        Date expiration = new Date(now.getTime() + expirationMs);
        String subject = usuario.identificadorPrincipal();

        var builder = Jwts.builder()
                .subject(subject)
                .claim("roles", roles)
                .claim("nombre", usuario.nombre())
                .claim("tv", usuario.tokenVersion())
                .issuedAt(now)
                .expiration(expiration);

        if (usuario.id() != null) {
            builder.claim("uid", usuario.id());
        }

        return builder.signWith(signingKey).compact();
    }

    @Override
    public String extractEmail(String token) {
        return extractClaims(token).getSubject();
    }

    @Override
    public Long extractUserId(String token) {
        Object raw = extractClaims(token).get("uid");
        if (raw instanceof Number num) {
            return num.longValue();
        }
        if (raw instanceof String s && !s.isBlank()) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    @Override
    public int extractTokenVersion(String token) {
        Object raw = extractClaims(token).get("tv");
        if (raw instanceof Number num) {
            return num.intValue();
        }
        return 0;
    }

    public String extractNombre(String token) {
        Object raw = extractClaims(token).get("nombre");
        return raw != null ? String.valueOf(raw) : extractEmail(token);
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<String> extractRoles(String token) {
        Object raw = extractClaims(token).get("roles");
        if (raw instanceof List<?> list) {
            return list.stream().map(String::valueOf).toList();
        }
        return Collections.emptyList();
    }

    @Override
    public boolean isTokenValid(String token) {
        try {
            Claims claims = extractClaims(token);
            return claims.getSubject() != null
                    && claims.getExpiration() != null
                    && claims.getExpiration().after(new Date());
        } catch (Exception ex) {
            return false;
        }
    }

    @Override
    public long getExpirationMs() {
        return expirationMs;
    }

    private Claims extractClaims(String token) {
        return Jwts.parser()
                .verifyWith(signingKey)
                .build()
                .parseSignedClaims(token)
                .getPayload();
    }

    private SecretKey buildKey(String secret) {
        try {
            byte[] decoded = Decoders.BASE64.decode(secret);
            if (decoded.length >= 32) {
                return Keys.hmacShaKeyFor(decoded);
            }
        } catch (Exception ignored) {
        }
        byte[] raw = secret.getBytes(StandardCharsets.UTF_8);
        if (raw.length < 32) {
            byte[] padded = new byte[32];
            System.arraycopy(raw, 0, padded, 0, raw.length);
            return Keys.hmacShaKeyFor(padded);
        }
        return Keys.hmacShaKeyFor(raw);
    }
}
