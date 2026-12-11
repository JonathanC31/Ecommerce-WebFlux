package com.ecommerce.webflux.redis.adapter;

import com.ecommerce.webflux.model.usuario.gateways.TokenVersionCacheGateway;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Component
@RequiredArgsConstructor
public class TokenVersionCacheRedisAdapter implements TokenVersionCacheGateway {

    private static final String KEY_PREFIX = "ecommerce:auth:tv:";
    private static final Duration TTL = Duration.ofHours(2);

    private final ReactiveStringRedisTemplate redisTemplate;

    @Override
    public Mono<Integer> obtenerVersionCacheada(Long userId) {
        if (userId == null) {
            return Mono.empty();
        }
        return redisTemplate.opsForValue()
                .get(KEY_PREFIX + userId)
                .map(Integer::parseInt)
                .onErrorResume(err -> Mono.empty());
    }

    @Override
    public Mono<Void> guardarVersionCacheada(Long userId, int tokenVersion) {
        if (userId == null) {
            return Mono.empty();
        }
        return redisTemplate.opsForValue()
                .set(KEY_PREFIX + userId, String.valueOf(tokenVersion), TTL)
                .then()
                .onErrorResume(err -> Mono.empty());
    }

    @Override
    public Mono<Void> invalidarUsuario(Long userId) {
        if (userId == null) {
            return Mono.empty();
        }
        return redisTemplate.delete(KEY_PREFIX + userId)
                .then()
                .onErrorResume(err -> Mono.empty());
    }
}
