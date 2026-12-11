package com.ecommerce.webflux.model.usuario.gateways;

import com.ecommerce.webflux.model.usuario.Usuario;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface UsuarioRepository {
    Mono<Usuario> findById(Long id);
    Mono<Usuario> findByEmail(String email);
    Mono<Usuario> findByUsername(String username);
    Mono<Usuario> findByIdentificador(String identificador);
    Mono<Boolean> existsByEmail(String email);
    Mono<Boolean> existsByUsername(String username);
    Flux<Usuario> findAllStaff();
    Flux<Usuario> findByRole(String roleName);
    Mono<Integer> incrementTokenVersion(Long userId);
    Flux<Long> incrementTokenVersionByRole(String roleName);
    Mono<Usuario> save(Usuario usuario);
}
