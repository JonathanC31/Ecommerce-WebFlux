package com.ecommerce.webflux.usecase.caja;

import com.ecommerce.webflux.model.caja.TurnoCaja;
import com.ecommerce.webflux.model.caja.gateways.TurnoCajaRepository;
import com.ecommerce.webflux.model.contabilidad.Egreso;
import com.ecommerce.webflux.model.contabilidad.gateways.EgresoRepository;
import com.ecommerce.webflux.model.events.gateways.OperacionStreamGateway;
import com.ecommerce.webflux.model.pedido.*;
import com.ecommerce.webflux.model.pedido.gateways.PedidoRepository;
import com.ecommerce.webflux.model.usuario.gateways.TokenVersionCacheGateway;
import com.ecommerce.webflux.model.usuario.gateways.UsuarioRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CajaUseCaseTest {

    @Mock
    private TurnoCajaRepository turnoCajaRepository;
    @Mock
    private PedidoRepository pedidoRepository;
    @Mock
    private EgresoRepository egresoRepository;
    @Mock
    private UsuarioRepository usuarioRepository;
    @Mock
    private TokenVersionCacheGateway tokenVersionCacheGateway;
    @Mock
    private OperacionStreamGateway operacionStreamGateway;

    private CajaUseCase cajaUseCase;

    @BeforeEach
    void setUp() {
        cajaUseCase = new CajaUseCase(
                turnoCajaRepository,
                pedidoRepository,
                egresoRepository,
                usuarioRepository,
                tokenVersionCacheGateway,
                operacionStreamGateway
        );
    }

    @Test
    void arqueoEnVivoSeparaEfectivoDeNequiYDescuentaVueltasEnCalleYGastosDeCaja() {
        TurnoCaja turno = TurnoCaja.builder()
                .id(5L)
                .estado("ABIERTA")
                .baseInicial(new BigDecimal("100000.00"))
                .build();

        // Venta mesa pagada en efectivo: +$40.000
        Pedido ventaMesaEfectivo = Pedido.builder()
                .id(1L)
                .tipoServicio(TipoServicio.MESA)
                .turnoCajaId(5L)
                .total(new BigDecimal("40000.00"))
                .metodoPago(MetodoPago.EFECTIVO)
                .estado(EstadoPedido.MESA_ATENDIDA)
                .factura(Factura.builder().estado("PAGADA").metodoPagoReal("EFECTIVO").build())
                .build();

        // Venta domicilio pagada por Nequi: +$55.000 digitales (no entra al cajón físico)
        Pedido ventaNequi = Pedido.builder()
                .id(2L)
                .tipoServicio(TipoServicio.DOMICILIO)
                .turnoCajaId(5L)
                .total(new BigDecimal("55000.00"))
                .metodoPago(MetodoPago.NEQUI)
                .estado(EstadoPedido.ENTREGADO)
                .factura(Factura.builder().estado("PAGADA").metodoPagoReal("NEQUI").build())
                .build();

        // Domicilio en camino con $15.000 de vueltas sacadas del cajón
        Pedido domEnCaminoConVueltas = Pedido.builder()
                .id(3L)
                .tipoServicio(TipoServicio.DOMICILIO)
                .total(new BigDecimal("35000.00"))
                .metodoPago(MetodoPago.EFECTIVO)
                .cambioEntregar(new BigDecimal("15000.00"))
                .vueltasEntregadas(true)
                .estado(EstadoPedido.EN_CAMINO)
                .factura(Factura.builder().numeroFactura("FAC-000003").estado("PENDIENTE_PAGO").build())
                .build();

        // Gasto de pollo pagado con efectivo de caja: -$20.000
        Egreso gastoPollo = Egreso.builder()
                .id(10L)
                .descripcion("Pollo fresco")
                .monto(new BigDecimal("20000.00"))
                .turnoCajaId(5L)
                .pagadoConCaja(true)
                .build();

        when(turnoCajaRepository.findTurnoAbierto()).thenReturn(Mono.just(turno));
        when(pedidoRepository.findPagadosSinTurno()).thenReturn(Flux.empty());
        when(pedidoRepository.findOperativosActivos()).thenReturn(Flux.just(domEnCaminoConVueltas));
        when(egresoRepository.findAllOrderByFechaDesc()).thenReturn(Flux.just(gastoPollo));
        when(pedidoRepository.findByEstadosOrderByFechaAsc(any())).thenReturn(Flux.just(ventaMesaEfectivo, ventaNequi));

        // Efectivo esperado en cajón = 100.000 + 40.000 - 15.000 - 20.000 = 105.000
        StepVerifier.create(cajaUseCase.obtenerEstadoCajaVivo())
                .assertNext(vivo -> {
                    assertTrue(vivo.cajaAbierta());
                    assertEquals(new BigDecimal("100000.00"), vivo.baseInicial());
                    assertEquals(new BigDecimal("40000.00"), vivo.ventasEfectivoLocal());
                    assertEquals(new BigDecimal("55000.00"), vivo.ventasDigitales());
                    assertEquals(new BigDecimal("15000.00"), vivo.vueltasEnCalle());
                    assertEquals(new BigDecimal("20000.00"), vivo.gastosEfectivoCaja());
                    assertEquals(new BigDecimal("105000.00"), vivo.efectivoEsperadoCajon());
                    assertEquals(new BigDecimal("95000.00"), vivo.totalVendidoTurno());
                })
                .verifyComplete();
    }

    @Test
    void cerrarCajaRevocaSesionesDeTodosLosMeseros() {
        TurnoCaja turno = TurnoCaja.builder()
                .id(5L)
                .estado("ABIERTA")
                .baseInicial(new BigDecimal("100000.00"))
                .build();

        when(turnoCajaRepository.findTurnoAbierto()).thenReturn(Mono.just(turno), Mono.just(turno), Mono.empty());
        when(pedidoRepository.findPagadosSinTurno()).thenReturn(Flux.empty());
        when(pedidoRepository.findOperativosActivos()).thenReturn(Flux.empty());
        when(egresoRepository.findAllOrderByFechaDesc()).thenReturn(Flux.empty());
        when(pedidoRepository.findByEstadosOrderByFechaAsc(any())).thenReturn(Flux.empty());
        when(turnoCajaRepository.save(any())).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(usuarioRepository.incrementTokenVersionByRole("MESERO")).thenReturn(Flux.just(21L, 22L));
        when(tokenVersionCacheGateway.invalidarUsuario(21L)).thenReturn(Mono.empty());
        when(tokenVersionCacheGateway.invalidarUsuario(22L)).thenReturn(Mono.empty());

        StepVerifier.create(cajaUseCase.cerrarCaja(1L, "Caja Principal", new BigDecimal("100000.00"), "Cuadre exacto"))
                .assertNext(cerrado -> {
                    assertEquals("CERRADA", cerrado.estado());
                    assertEquals(new BigDecimal("0.00"), cerrado.diferencia());
                })
                .verifyComplete();

        verify(usuarioRepository).incrementTokenVersionByRole("MESERO");
        verify(tokenVersionCacheGateway).invalidarUsuario(21L);
        verify(tokenVersionCacheGateway).invalidarUsuario(22L);
    }
}
