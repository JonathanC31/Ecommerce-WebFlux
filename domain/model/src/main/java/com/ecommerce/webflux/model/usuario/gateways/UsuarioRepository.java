package com.ecommerce.webflux.model.usuario.gateways;

import com.ecommerce.webflux.model.usuario.Usuario;
import reactor.core.publisher.Mono;

public interface UsuarioRepository {
    Mono<Usuario> findById(Long id);
    Mono<Usuario> findByEmail(String email);
    Mono<Boolean> existsByEmail(String email);
    Mono<Usuario> save(Usuario usuario);
}
