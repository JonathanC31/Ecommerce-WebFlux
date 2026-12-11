package com.ecommerce.webflux.model.usuario.gateways;

import reactor.core.publisher.Mono;

public interface TokenVersionCacheGateway {
    Mono<Integer> obtenerVersionCacheada(Long userId);
    Mono<Void> guardarVersionCacheada(Long userId, int tokenVersion);
    Mono<Void> invalidarUsuario(Long userId);
}
