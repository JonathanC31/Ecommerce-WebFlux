package com.ecommerce.webflux.usecase.salon;

import com.ecommerce.webflux.model.common.AppTime;
import com.ecommerce.webflux.model.events.gateways.OperacionStreamGateway;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.pedido.TipoServicio;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.pedido.gateways.ReferenciaClienteGateway;
import com.ecommerce.webflux.model.salon.MesaEstado;
import com.ecommerce.webflux.model.salon.MesaSalon;
import com.ecommerce.webflux.model.salon.gateways.MesaSalonRepository;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

@RequiredArgsConstructor
public class SalonUseCase {

    private final MesaSalonRepository mesaSalonRepository;
    private final PedidoRepository pedidoRepository;
    private final ReferenciaClienteGateway referenciaClienteGateway;
    private final OperacionStreamGateway operacionStreamGateway;

    public Flux<MesaEstado> listarMesasConEstado() {
        Mono<List<MesaSalon>> mesasMono = mesaSalonRepository.findAllOrderByNumeroAsc().collectList();
        Mono<List<Pedido>> activosMono = pedidoRepository.findOperativosActivos().collectList();

        return Mono.zip(mesasMono, activosMono)
                .flatMapMany(tuple -> {
                    List<MesaSalon> mesas = tuple.getT1();
                    List<Pedido> activos = tuple.getT2().stream()
                            .filter(p -> !p.estaCerrado() && p.numeroMesa() != null)
                            .toList();

                    List<Long> ids = activos.stream().map(Pedido::id).toList();
                    return referenciaClienteGateway.obtenerReferencias(ids)
                            .defaultIfEmpty(Map.of())
                            .flatMapMany(refs -> {
                                // Prioriza pedido tipo MESA sobre un pedido PARA_LLEVAR esperando en esa mesa
                                Map<Integer, Pedido> porMesa = activos.stream()
                                        .collect(Collectors.toMap(
                                                Pedido::numeroMesa,
                                                Function.identity(),
                                                (p1, p2) -> p1.tipoServicioEfectivo() == TipoServicio.MESA ? p1 : p2
                                        ));

                                LocalDateTime ahora = AppTime.now();
                                return Flux.fromIterable(mesas)
                                        .map(mesa -> construirMesaEstado(mesa, porMesa.get(mesa.numero()), refs, ahora));
                            });
                });
    }

    public Mono<MesaEstado> emitirEstadoActualizadoDeMesa(Integer numeroMesa) {
        if (numeroMesa == null || numeroMesa <= 0) {
            return Mono.empty();
        }
        return mesaSalonRepository.findByNumero(numeroMesa)
                .flatMap(mesa -> pedidoRepository.findActivoEnMesa(numeroMesa)
                        .flatMap(pedido -> referenciaClienteGateway.obtenerReferencia(pedido.id())
                                .map(Optional::of)
                                .defaultIfEmpty(Optional.empty())
                                .map(refOpt -> construirMesaEstado(
                                        mesa,
                                        pedido,
                                        refOpt.map(r -> Map.of(pedido.id(), r)).orElse(Map.of()),
                                        AppTime.now()
                                )))
                        .switchIfEmpty(Mono.fromSupplier(() -> construirMesaEstado(mesa, null, Map.of(), AppTime.now()))))
                .doOnNext(estado -> operacionStreamGateway.emitir(
                        OperacionStreamGateway.EVENTO_MESA,
                        String.valueOf(estado.numero()),
                        estado
                ));
    }

    public Mono<MesaEstado> actualizarPlanoMesa(Long mesaId, double posX, double posZ,
                                                double rotacion, int capacidad, boolean activa) {
        if (mesaId == null) {
            return Mono.error(DomainException.badRequest("Identificador de mesa requerido"));
        }
        if (capacidad <= 0 || capacidad > 24) {
            return Mono.error(DomainException.badRequest("La capacidad de la mesa debe estar entre 1 y 24"));
        }
        return mesaSalonRepository.findById(mesaId)
                .switchIfEmpty(Mono.error(DomainException.notFound("Mesa no encontrada: " + mesaId)))
                .flatMap(actual -> mesaSalonRepository.save(actual.toBuilder()
                        .posX(posX)
                        .posZ(posZ)
                        .rotacion(rotacion)
                        .capacidad(capacidad)
                        .activa(activa)
                        .build()))
                .flatMap(saved -> emitirEstadoActualizadoDeMesa(saved.numero()));
    }

    private MesaEstado construirMesaEstado(MesaSalon mesa, Pedido pedido,
                                           Map<Long, String> referencias, LocalDateTime ahora) {
        if (pedido == null || pedido.estaCerrado()) {
            return MesaEstado.builder()
                    .mesaId(mesa.id())
                    .numero(mesa.numero())
                    .nombre(mesa.nombre())
                    .capacidad(mesa.capacidad())
                    .posX(mesa.posX())
                    .posZ(mesa.posZ())
                    .rotacion(mesa.rotacion())
                    .activa(mesa.activa())
                    .estado("LIBRE")
                    .items(List.of())
                    .build();
        }

        String estadoVisual;
        if (pedido.tipoServicioEfectivo() == TipoServicio.PARA_LLEVAR) {
            estadoVisual = "ESPERA_PARA_LLEVAR";
        } else if (pedido.estado() == EstadoPedido.PREPARANDO || pedido.estado() == EstadoPedido.CONFIRMADO) {
            estadoVisual = "EN_COCINA";
        } else if (pedido.estado() == EstadoPedido.MESA_ATENDIDA && !pedido.estaPagado()) {
            estadoVisual = "POR_COBRAR";
        } else {
            estadoVisual = "SERVIDA";
        }

        long minutos = pedido.fecha() != null
                ? Math.max(0L, Duration.between(pedido.fecha(), ahora).toMinutes())
                : 0L;

        List<MesaEstado.ItemMesa> items = pedido.detalles() == null ? List.of() : pedido.detalles().stream()
                .map(d -> new MesaEstado.ItemMesa(d.nombreProducto(), d.cantidad(), d.rondaEfectiva()))
                .toList();

        String ref = pedido.referenciaCliente() != null
                ? pedido.referenciaCliente()
                : referencias.get(pedido.id());

        return MesaEstado.builder()
                .mesaId(mesa.id())
                .numero(mesa.numero())
                .nombre(mesa.nombre())
                .capacidad(mesa.capacidad())
                .posX(mesa.posX())
                .posZ(mesa.posZ())
                .rotacion(mesa.rotacion())
                .activa(mesa.activa())
                .estado(estadoVisual)
                .pedidoId(pedido.id())
                .numeroFactura(pedido.factura() != null ? pedido.factura().numeroFactura() : null)
                .total(pedido.total())
                .pagado(pedido.estaPagado())
                .minutosTranscurridos(minutos)
                .meseroId(pedido.meseroId())
                .meseroNombre(pedido.meseroNombre())
                .referenciaCliente(ref)
                .items(items)
                .build();
    }
}
