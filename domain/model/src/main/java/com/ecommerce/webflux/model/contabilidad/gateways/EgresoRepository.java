package com.ecommerce.webflux.model.contabilidad.gateways;

import com.ecommerce.webflux.model.contabilidad.Egreso;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface EgresoRepository {
    Mono<Egreso> save(Egreso egreso);
    Flux<Egreso> findAllOrderByFechaDesc();
    Mono<Void> deleteById(Long id);
}
