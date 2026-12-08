package com.ecommerce.webflux.model.usuario.gateways;

import com.ecommerce.webflux.model.usuario.Rol;
import reactor.core.publisher.Mono;

public interface RolRepository {
    Mono<Rol> findByName(String name);
    Mono<Rol> ensureRoleExists(String name);
}
