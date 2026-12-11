package com.ecommerce.webflux.model.pedido.gateways;

import com.ecommerce.webflux.model.pedido.DetallePedido;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.pedido.TipoServicio;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Collection;
import java.util.List;

public interface PedidoRepository {
    Mono<Pedido> crearPedidoConFactura(Pedido pedido);
    Mono<Pedido> guardarCambiosPedidoYFactura(Pedido pedido);
    Mono<Pedido> agregarDetallesYActualizarPedido(Pedido pedidoActualizado, List<DetallePedido> nuevosDetalles);
    Mono<Pedido> eliminarDetalleYActualizarPedido(Pedido pedidoActualizado, Long detalleId);
    Mono<Pedido> findByIdConDetalles(Long id);
    Flux<Pedido> findByEstadosOrderByFechaAsc(Collection<EstadoPedido> estados);
    Flux<Pedido> findOperativosActivos();
    Flux<Pedido> findOperativosPorTipo(TipoServicio tipoServicio);
    Mono<Pedido> findActivoEnMesa(Integer numeroMesa);
    Flux<Pedido> findPagadosSinTurno();
    Mono<Long> asignarPagosSinTurnoATurno(Long turnoId);
    Flux<Pedido> findLatestByTelefono(String telefono, int limit);
    Mono<Pedido> actualizarEstado(Long id, EstadoPedido nuevoEstado);
}
