package com.ecommerce.webflux.redis.adapter;

import com.ecommerce.webflux.model.pedido.gateways.ReferenciaClienteGateway;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;

@Component
@RequiredArgsConstructor
public class ReferenciaClienteRedisAdapter implements ReferenciaClienteGateway {

    private static final String KEY_PREFIX = "ecommerce:pedido:ref:";
    private static final Duration TTL = Duration.ofHours(12);

    private final ReactiveStringRedisTemplate redisTemplate;

    @Override
    public Mono<Void> guardarReferencia(Long pedidoId, String referencia) {
        if (pedidoId == null || referencia == null || referencia.isBlank()) {
            return Mono.empty();
        }
        return redisTemplate.opsForValue()
                .set(KEY_PREFIX + pedidoId, referencia.trim(), TTL)
                .then()
                .onErrorResume(err -> Mono.empty());
    }

    @Override
    public Mono<String> obtenerReferencia(Long pedidoId) {
        if (pedidoId == null) {
            return Mono.empty();
        }
        return redisTemplate.opsForValue()
                .get(KEY_PREFIX + pedidoId)
                .filter(val -> val != null && !val.isBlank())
                .onErrorResume(err -> Mono.empty());
    }

    @Override
    public Mono<Map<Long, String>> obtenerReferencias(Collection<Long> pedidoIds) {
        if (pedidoIds == null || pedidoIds.isEmpty()) {
            return Mono.just(Map.of());
        }
        return Flux.fromIterable(pedidoIds)
                .distinct()
                .flatMap(id -> obtenerReferencia(id).map(ref -> Map.entry(id, ref)))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                .onErrorReturn(Map.of());
    }

    @Override
    public Mono<Void> eliminarReferencia(Long pedidoId) {
        if (pedidoId == null) {
            return Mono.empty();
        }
        return redisTemplate.delete(KEY_PREFIX + pedidoId)
                .then()
                .onErrorResume(err -> Mono.empty());
    }
}
