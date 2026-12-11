package com.ecommerce.webflux.model.salon.gateways;

import com.ecommerce.webflux.model.salon.MesaSalon;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface MesaSalonRepository {
    Flux<MesaSalon> findAllOrderByNumeroAsc();
    Mono<MesaSalon> findById(Long id);
    Mono<MesaSalon> findByNumero(int numero);
    Mono<MesaSalon> save(MesaSalon mesa);
}
