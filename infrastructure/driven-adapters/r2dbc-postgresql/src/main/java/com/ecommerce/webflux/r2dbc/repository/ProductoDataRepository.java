package com.ecommerce.webflux.r2dbc.repository;

import com.ecommerce.webflux.r2dbc.entity.ProductoData;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import reactor.core.publisher.Flux;

public interface ProductoDataRepository extends ReactiveCrudRepository<ProductoData, Long> {
    Flux<ProductoData> findAllByOrderByIdAsc();
    Flux<ProductoData> findByDisponibleTrueOrderByIdAsc();
}
