package com.ecommerce.webflux.model.agente.gateways;

import com.ecommerce.webflux.model.agente.MensajeHistorial;
import reactor.core.publisher.Mono;

import java.util.List;

public interface SesionConversacionGateway {
    Mono<List<MensajeHistorial>> obtenerHistorial(String telefono);
    Mono<Void> guardarInteraccion(String telefono, String mensajeUsuario, String respuestaAgente);
    Mono<Void> limpiarSesion(String telefono);
}
