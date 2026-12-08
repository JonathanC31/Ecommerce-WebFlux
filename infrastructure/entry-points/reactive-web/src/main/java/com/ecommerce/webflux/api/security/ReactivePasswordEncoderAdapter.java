package com.ecommerce.webflux.api.security;

import com.ecommerce.webflux.model.usuario.gateways.PasswordEncoderGateway;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@Component
public class ReactivePasswordEncoderAdapter implements PasswordEncoderGateway {

    private final PasswordEncoder delegate = PasswordEncoderFactories.createDelegatingPasswordEncoder();

    @Override
    public Mono<String> encode(String rawPassword) {
        // Offload CPU-intensive BCrypt hashing off Netty event loop threads
        return Mono.fromCallable(() -> delegate.encode(rawPassword))
                .subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<Boolean> matches(String rawPassword, String encodedPassword) {
        return Mono.fromCallable(() -> delegate.matches(rawPassword, encodedPassword))
                .subscribeOn(Schedulers.boundedElastic());
    }
}
