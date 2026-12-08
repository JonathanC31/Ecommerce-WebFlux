package com.ecommerce.webflux.usecase.pedido;

import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.MetodoPago;
import com.ecommerce.webflux.model.pedido.OrigenCanal;
import com.ecommerce.webflux.model.pedido.gateways.CocinaStreamGateway;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.model.producto.gateways.ProductoRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PedidoUseCaseTest {

    @Mock
    private PedidoRepository pedidoRepository;
    @Mock
    private ProductoRepository productoRepository;
    @Mock
    private EventsGateway eventsGateway;
    @Mock
    private CocinaStreamGateway cocinaStreamGateway;

    private PedidoUseCase pedidoUseCase;

    @BeforeEach
    void setUp() {
        pedidoUseCase = new PedidoUseCase(pedidoRepository, productoRepository, eventsGateway, cocinaStreamGateway);
    }

    @Test
    void crearPedidoEfectivoCalculaIvaYCambioExactoSinPasarela() {
        Producto arroz = Producto.builder()
                .id(10L)
                .nombre("Arroz Valenciano")
                .categoria("Valenciano")
                .precioUnitario(new BigDecimal("20000.00"))
                .disponible(true)
                .build();

        when(productoRepository.findById(10L)).thenReturn(Mono.just(arroz));
        when(pedidoRepository.crearPedidoConFactura(any())).thenAnswer(inv -> {
            var p = (com.ecommerce.webflux.model.pedido.Pedido) inv.getArgument(0);
            return Mono.just(p.toBuilder()
                    .id(1L)
                    .factura(p.factura().toBuilder().numeroFactura("FAC-000001").build())
                    .build());
        });
        when(eventsGateway.emit(anyString(), any())).thenReturn(Mono.empty());

        var cmd = new PedidoUseCase.CrearPedidoCommand(
                "Doña Marta",
                "marta@correo.com",
                "3130000000",
                "Calle 5 #4-07",
                "Centro",
                "Casa blanca esquina",
                "Timbrar segundo piso",
                MetodoPago.EFECTIVO,
                new BigDecimal("50000.00"),
                OrigenCanal.WEB,
                List.of(new PedidoUseCase.ItemSolicitud(10L, 2, "Sin cebolla"))
        );

        StepVerifier.create(pedidoUseCase.crearPedido(cmd))
                .assertNext(pedido -> {
                    assertEquals(EstadoPedido.PREPARANDO, pedido.estado());
                    assertEquals(new BigDecimal("40000.00"), pedido.subtotal());
                    assertEquals(new BigDecimal("7600.00"), pedido.iva());
                    assertEquals(new BigDecimal("47600.00"), pedido.total());
                    assertEquals(new BigDecimal("2400.00"), pedido.cambioEntregar());
                    assertEquals("FAC-000001", pedido.factura().numeroFactura());
                })
                .verifyComplete();

        verify(cocinaStreamGateway).emitirActualizacionCocina(any());
    }

    @Test
    void crearPedidoRechazaProductoAgotado() {
        Producto agotado = Producto.builder()
                .id(11L)
                .nombre("Camarones Apanados")
                .categoria("Especiales")
                .precioUnitario(new BigDecimal("35000.00"))
                .disponible(false)
                .build();

        when(productoRepository.findById(11L)).thenReturn(Mono.just(agotado));

        var cmd = new PedidoUseCase.CrearPedidoCommand(
                "Cliente", null, "3130000000", "", "La Granja", "Frente al parque", "",
                MetodoPago.NEQUI, null, OrigenCanal.WHATSAPP,
                List.of(new PedidoUseCase.ItemSolicitud(11L, 1, null))
        );

        StepVerifier.create(pedidoUseCase.crearPedido(cmd))
                .expectError(DomainException.class)
                .verify();
    }
}
