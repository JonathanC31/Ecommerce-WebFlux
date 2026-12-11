package com.ecommerce.webflux.usecase.pedido;

import com.ecommerce.webflux.model.caja.TurnoCaja;
import com.ecommerce.webflux.model.caja.gateways.TurnoCajaRepository;
import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import com.ecommerce.webflux.model.events.gateways.OperacionStreamGateway;
import com.ecommerce.webflux.model.exception.DomainException;
import com.ecommerce.webflux.model.pedido.*;
import com.ecommerce.webflux.model.pedido.gateways.CocinaStreamGateway;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.pedido.gateways.ReferenciaClienteGateway;
import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.model.producto.gateways.ProductoRepository;
import com.ecommerce.webflux.model.salon.MesaEstado;
import com.ecommerce.webflux.model.salon.MesaSalon;
import com.ecommerce.webflux.model.salon.gateways.MesaSalonRepository;
import com.ecommerce.webflux.model.salon.gateways.SolicitudAnulacionRepository;
import com.ecommerce.webflux.usecase.caja.CajaUseCase;
import com.ecommerce.webflux.usecase.salon.SalonUseCase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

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
    @Mock
    private OperacionStreamGateway operacionStreamGateway;
    @Mock
    private ReferenciaClienteGateway referenciaClienteGateway;
    @Mock
    private TurnoCajaRepository turnoCajaRepository;
    @Mock
    private MesaSalonRepository mesaSalonRepository;
    @Mock
    private SolicitudAnulacionRepository solicitudAnulacionRepository;
    @Mock
    private SalonUseCase salonUseCase;
    @Mock
    private CajaUseCase cajaUseCase;

    private PedidoUseCase pedidoUseCase;

    @BeforeEach
    void setUp() {
        pedidoUseCase = new PedidoUseCase(
                pedidoRepository,
                productoRepository,
                eventsGateway,
                cocinaStreamGateway,
                operacionStreamGateway,
                referenciaClienteGateway,
                turnoCajaRepository,
                mesaSalonRepository,
                solicitudAnulacionRepository,
                salonUseCase,
                cajaUseCase
        );
        lenient().when(cajaUseCase.notificarActualizacionCajaEnVivo()).thenReturn(Mono.empty());
        lenient().when(eventsGateway.emit(anyString(), any())).thenReturn(Mono.empty());
        lenient().when(referenciaClienteGateway.obtenerReferencia(anyLong())).thenReturn(Mono.empty());
        lenient().when(referenciaClienteGateway.eliminarReferencia(anyLong())).thenReturn(Mono.empty());
    }

    @Test
    void crearPedidoDomicilioNacePendientePagoYCalculaCambioExacto() {
        Producto arroz = Producto.builder()
                .id(10L)
                .nombre("Arroz Valenciano")
                .categoria("Valenciano")
                .precioUnitario(new BigDecimal("20000.00"))
                .disponible(true)
                .build();

        when(productoRepository.findById(10L)).thenReturn(Mono.just(arroz));
        when(pedidoRepository.crearPedidoConFactura(any())).thenAnswer(inv -> {
            Pedido p = inv.getArgument(0);
            return Mono.just(p.toBuilder()
                    .id(1L)
                    .factura(p.factura().toBuilder().numeroFactura("FAC-000001").build())
                    .build());
        });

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
                    assertEquals(TipoServicio.DOMICILIO, pedido.tipoServicioEfectivo());
                    assertEquals(new BigDecimal("40000.00"), pedido.subtotal());
                    assertEquals(new BigDecimal("40000.00"), pedido.total());
                    assertEquals(new BigDecimal("10000.00"), pedido.cambioEntregar());
                    assertEquals("PENDIENTE_PAGO", pedido.factura().estado());
                    assertFalse(pedido.estaPagado());
                })
                .verifyComplete();

        verify(cocinaStreamGateway).emitirActualizacionCocina(any());
        verify(operacionStreamGateway).emitir(eq(OperacionStreamGateway.EVENTO_PEDIDO), eq("1"), any());
    }

    @Test
    void mesaExigeConfirmarEntregaAntesDeMesaAtendidaYRegresaACocinaEnNuevaRonda() {
        MesaSalon mesa7 = MesaSalon.builder().id(7L).numero(7).nombre("Mesa 7").capacidad(4).activa(true).build();
        Producto pollo = Producto.builder()
                .id(2L)
                .nombre("Pollo Brostead")
                .categoria("Pollo")
                .precioUnitario(new BigDecimal("12000.00"))
                .disponible(true)
                .build();
        Producto gaseosa = Producto.builder()
                .id(20L)
                .nombre("Gaseosa 1.5L")
                .categoria("Bebidas")
                .precioUnitario(new BigDecimal("7000.00"))
                .disponible(true)
                .build();

        when(mesaSalonRepository.findByNumero(7)).thenReturn(Mono.just(mesa7));
        when(pedidoRepository.findActivoEnMesa(7)).thenReturn(Mono.empty());
        when(productoRepository.findById(2L)).thenReturn(Mono.just(pollo));
        when(referenciaClienteGateway.guardarReferencia(50L, "Camisa de rayas")).thenReturn(Mono.empty());
        when(salonUseCase.emitirEstadoActualizadoDeMesa(7))
                .thenReturn(Mono.just(MesaEstado.builder().mesaId(7L).numero(7).estado("EN_COCINA").build()));

        when(pedidoRepository.crearPedidoConFactura(any())).thenAnswer(inv -> {
            Pedido p = inv.getArgument(0);
            return Mono.just(p.toBuilder()
                    .id(50L)
                    .factura(p.factura().toBuilder().numeroFactura("FAC-000050").build())
                    .build());
        });

        var crearCmd = new PedidoUseCase.CrearPedidoOperativoCommand(
                TipoServicio.MESA, 7, "Camisa de rayas", "Mesa 7", null, null, null, null, null,
                MetodoPago.EFECTIVO, null, 3L, "Yeimi", OrigenCanal.SALON,
                List.of(new PedidoUseCase.ItemSolicitud(2L, 2, null))
        );

        final Pedido[] estadoActual = new Pedido[1];
        StepVerifier.create(pedidoUseCase.crearPedidoOperativo(crearCmd))
                .assertNext(creado -> {
                    estadoActual[0] = creado;
                    assertEquals(TipoServicio.MESA, creado.tipoServicio());
                    assertEquals("Camisa de rayas", creado.referenciaCliente());
                    assertEquals("Yeimi", creado.meseroNombre());
                })
                .verifyComplete();

        when(pedidoRepository.findByIdConDetalles(50L)).thenAnswer(inv -> Mono.just(estadoActual[0]));
        lenient().when(pedidoRepository.guardarCambiosPedidoYFactura(any())).thenAnswer(inv -> {
            estadoActual[0] = inv.getArgument(0);
            return Mono.just(estadoActual[0]);
        });

        // Intentar marcar Mesa Atendida ANTES de Entregado en mesa debe fallar
        StepVerifier.create(pedidoUseCase.marcarMesaAtendida(50L))
                .expectError(DomainException.class)
                .verify();

        // Confirmar Entregado en mesa -> sale de cocina
        StepVerifier.create(pedidoUseCase.marcarEntregadoEnMesa(50L, 4L, "Carlos"))
                .assertNext(p -> {
                    assertEquals(EstadoPedido.ENTREGADO_EN_MESA, p.estado());
                    assertEquals("Carlos", p.entregadoPorNombre());
                })
                .verifyComplete();

        // Ahora sí permite Mesa Atendida
        StepVerifier.create(pedidoUseCase.marcarMesaAtendida(50L))
                .assertNext(p -> assertEquals(EstadoPedido.MESA_ATENDIDA, p.estado()))
                .verifyComplete();

        // Agregar nueva ronda (gaseosa) -> regresa a PREPARANDO (cocina) con ronda 2
        when(productoRepository.findById(20L)).thenReturn(Mono.just(gaseosa));
        when(pedidoRepository.agregarDetallesYActualizarPedido(any(), anyList())).thenAnswer(inv -> {
            estadoActual[0] = inv.getArgument(0);
            return Mono.just(estadoActual[0]);
        });

        StepVerifier.create(pedidoUseCase.agregarRondaItems(
                        50L,
                        List.of(new PedidoUseCase.ItemSolicitud(20L, 1, "Bien fría")),
                        3L,
                        "Yeimi"
                ))
                .assertNext(p -> {
                    assertEquals(EstadoPedido.PREPARANDO, p.estado());
                    assertEquals(2, p.rondaActualEfectiva());
                    assertEquals(new BigDecimal("31000.00"), p.total());
                    assertNull(p.mesaAtendidaAt());
                })
                .verifyComplete();
    }

    @Test
    void domicilioEfectivoRegistraSalidaDeVueltasAlDespacharYLiquidaPagoAlEntregar() {
        Pedido dom = Pedido.builder()
                .id(88L)
                .tipoServicio(TipoServicio.DOMICILIO)
                .clienteNombre("Jonathan")
                .clienteTelefono("3138117136")
                .subtotal(new BigDecimal("35000.00"))
                .iva(BigDecimal.ZERO)
                .total(new BigDecimal("35000.00"))
                .metodoPago(MetodoPago.EFECTIVO)
                .montoRecibido(new BigDecimal("50000.00"))
                .cambioEntregar(new BigDecimal("15000.00"))
                .estado(EstadoPedido.PREPARANDO)
                .origenCanal(OrigenCanal.WHATSAPP)
                .factura(Factura.builder()
                        .id(88L)
                        .pedidoId(88L)
                        .numeroFactura("FAC-000088")
                        .subtotal(new BigDecimal("35000.00"))
                        .iva(BigDecimal.ZERO)
                        .total(new BigDecimal("35000.00"))
                        .estado("PENDIENTE_PAGO")
                        .build())
                .detalles(List.of())
                .build();

        final Pedido[] ref = new Pedido[]{dom};
        when(pedidoRepository.findByIdConDetalles(88L)).thenAnswer(inv -> Mono.just(ref[0]));
        when(pedidoRepository.guardarCambiosPedidoYFactura(any())).thenAnswer(inv -> {
            ref[0] = inv.getArgument(0);
            return Mono.just(ref[0]);
        });
        when(turnoCajaRepository.findTurnoAbierto()).thenReturn(Mono.just(
                TurnoCaja.builder().id(10L).estado("ABIERTA").baseInicial(new BigDecimal("100000.00")).build()
        ));
        when(turnoCajaRepository.registrarMovimiento(any())).thenAnswer(inv -> Mono.just(inv.getArgument(0)));

        // 1. Recoger / En camino -> activa vueltasEntregadas = true
        StepVerifier.create(pedidoUseCase.despacharDomicilioEnCamino(88L, 9L, "Domiciliario"))
                .assertNext(p -> {
                    assertEquals(EstadoPedido.EN_CAMINO, p.estado());
                    assertTrue(p.vueltasEntregadas());
                })
                .verifyComplete();

        // 2. Entregado en efectivo -> queda ENTREGADO, factura PAGADA, turnoCajaId = 10, vueltasEntregadas = false
        StepVerifier.create(pedidoUseCase.entregarDomicilio(
                        88L,
                        new PedidoUseCase.ConfirmacionEntregaDomicilio(true, false, new BigDecimal("50000.00")),
                        9L,
                        "Domiciliario"
                ))
                .assertNext(p -> {
                    assertEquals(EstadoPedido.ENTREGADO, p.estado());
                    assertTrue(p.estaPagado());
                    assertFalse(p.vueltasEntregadas());
                    assertEquals(10L, p.turnoCajaId());
                    assertTrue(p.estaCerrado());
                })
                .verifyComplete();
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
