package com.ecommerce.webflux.model.producto.gateways;

import reactor.core.publisher.Mono;

public interface ImagenStorageGateway {
    Mono<String> uploadImage(String originalFileName, String contentType, byte[] content);
}
