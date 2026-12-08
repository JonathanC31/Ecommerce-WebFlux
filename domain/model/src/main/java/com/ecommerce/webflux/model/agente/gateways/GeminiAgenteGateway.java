package com.ecommerce.webflux.model.agente.gateways;

import com.ecommerce.webflux.model.agente.DecisionAgente;
import com.ecommerce.webflux.model.agente.MensajeHistorial;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.producto.Producto;
import reactor.core.publisher.Mono;

import java.util.List;

public interface GeminiAgenteGateway {
    boolean isEnabled();
    Mono<DecisionAgente> analizarMensajeDomicilio(
            String telefonoCliente,
            String nombrePerfil,
            String mensajeCliente,
            List<Producto> menuDisponible,
            List<Pedido> pedidosRecientesCliente,
            List<MensajeHistorial> historial
    );
}
