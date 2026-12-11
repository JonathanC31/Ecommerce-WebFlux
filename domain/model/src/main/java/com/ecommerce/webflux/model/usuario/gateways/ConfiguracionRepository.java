package com.ecommerce.webflux.model.usuario.gateways;

import reactor.core.publisher.Mono;

import java.util.Map;

public interface ConfiguracionRepository {
    Mono<String> obtenerValor(String clave, String valorPorDefecto);
    Mono<Map<String, String>> obtenerTodas();
    Mono<Void> guardarValor(String clave, String valor);
}
