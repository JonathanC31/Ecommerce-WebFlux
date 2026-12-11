package com.ecommerce.webflux.model.pedido.gateways;

import reactor.core.publisher.Mono;

import java.util.Collection;
import java.util.Map;

public interface ReferenciaClienteGateway {
    Mono<Void> guardarReferencia(Long pedidoId, String referencia);
    Mono<String> obtenerReferencia(Long pedidoId);
    Mono<Map<Long, String>> obtenerReferencias(Collection<Long> pedidoIds);
    Mono<Void> eliminarReferencia(Long pedidoId);
}
