package com.ecommerce.webflux.api.handler;

import com.ecommerce.webflux.api.dto.ApiDtos.LoginRequest;
import com.ecommerce.webflux.api.dto.ApiDtos.RegisterRequest;
import com.ecommerce.webflux.usecase.auth.AuthUseCase;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class AuthHandler {

    private final AuthUseCase authUseCase;

    public Mono<ServerResponse> login(ServerRequest request) {
        return request.bodyToMono(LoginRequest.class)
                .flatMap(body -> authUseCase.login(body.identificador(), body.password()))
                .flatMap(token -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(token));
    }

    public Mono<ServerResponse> register(ServerRequest request) {
        return request.bodyToMono(RegisterRequest.class)
                .flatMap(body -> authUseCase.register(
                        body.nombre(),
                        body.email(),
                        body.password(),
                        body.telefono(),
                        body.direccionEnvio(),
                        body.preferencias()
                ))
                .flatMap(token -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(token));
    }
}
