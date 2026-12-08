package com.ecommerce.webflux.r2dbc.repository;

import com.ecommerce.webflux.r2dbc.entity.EgresoData;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import reactor.core.publisher.Flux;

public interface EgresoDataRepository extends ReactiveCrudRepository<EgresoData, Long> {
    Flux<EgresoData> findAllByOrderByFechaDesc();
}
