package com.ecommerce.webflux.model.producto.gateways;

import com.ecommerce.webflux.model.producto.Producto;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

public interface ProductoCacheGateway {
    Flux<Producto> getCatalogoCacheado();
    Mono<Void> guardarCatalogo(List<Producto> productos);
    Mono<Void> invalidarCatalogo();
}
