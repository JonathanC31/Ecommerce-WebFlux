package com.ecommerce.webflux.redis.adapter;

import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.model.producto.gateways.ProductoCacheGateway;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;

@Component
@RequiredArgsConstructor
public class ProductoCacheRedisAdapter implements ProductoCacheGateway {

    private static final String CATALOGO_KEY = "ecommerce:catalogo:productos:v1";
    private static final Duration TTL = Duration.ofMinutes(15);

    private final ReactiveStringRedisTemplate redisTemplate;
    private final JsonMapper jsonMapper;

    @Override
    public Flux<Producto> getCatalogoCacheado() {
        return redisTemplate.opsForValue().get(CATALOGO_KEY)
                .flatMapMany(json -> {
                    List<Producto> list = jsonMapper.readValue(json, new TypeReference<List<Producto>>() {});
                    return Flux.fromIterable(list);
                })
                .onErrorResume(err -> Flux.empty());
    }

    @Override
    public Mono<Void> guardarCatalogo(List<Producto> productos) {
        if (productos == null || productos.isEmpty()) {
            return Mono.empty();
        }
        return Mono.fromCallable(() -> jsonMapper.writeValueAsString(productos))
                .flatMap(json -> redisTemplate.opsForValue().set(CATALOGO_KEY, json, TTL))
                .then()
                .onErrorResume(err -> Mono.empty());
    }

    @Override
    public Mono<Void> invalidarCatalogo() {
        return redisTemplate.delete(CATALOGO_KEY)
                .then()
                .onErrorResume(err -> Mono.empty());
    }
}
