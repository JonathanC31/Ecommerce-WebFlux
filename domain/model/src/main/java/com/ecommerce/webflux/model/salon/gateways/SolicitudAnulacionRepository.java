package com.ecommerce.webflux.model.salon.gateways;

import com.ecommerce.webflux.model.salon.SolicitudAnulacion;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface SolicitudAnulacionRepository {
    Mono<SolicitudAnulacion> save(SolicitudAnulacion solicitud);
    Mono<SolicitudAnulacion> findById(Long id);
    Flux<SolicitudAnulacion> findPendientes();
}
