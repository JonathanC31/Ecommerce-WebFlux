package com.ecommerce.webflux.model.producto.gateways;

import com.ecommerce.webflux.model.producto.Producto;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface ProductoRepository {
    Flux<Producto> findAll();
    Flux<Producto> findAllDisponibles();
    Mono<Producto> findById(Long id);
    Mono<Producto> save(Producto producto);
    Mono<Void> deleteById(Long id);
}
