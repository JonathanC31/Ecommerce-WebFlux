package com.ecommerce.webflux.model.pedido.gateways;

import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.Pedido;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Collection;

public interface PedidoRepository {
    Mono<Pedido> crearPedidoConFactura(Pedido pedido);
    Mono<Pedido> findByIdConDetalles(Long id);
    Flux<Pedido> findByEstadosOrderByFechaAsc(Collection<EstadoPedido> estados);
    Flux<Pedido> findLatestByTelefono(String telefono, int limit);
    Mono<Pedido> actualizarEstado(Long id, EstadoPedido nuevoEstado);
}
