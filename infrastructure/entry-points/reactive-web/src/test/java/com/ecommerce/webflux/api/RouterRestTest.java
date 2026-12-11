package com.ecommerce.webflux.api;

import com.ecommerce.webflux.api.handler.*;
import com.ecommerce.webflux.model.caja.EstadoCajaVivo;
import com.ecommerce.webflux.model.events.gateways.EventsGateway;
import com.ecommerce.webflux.model.producto.Producto;
import com.ecommerce.webflux.model.salon.MesaEstado;
import com.ecommerce.webflux.usecase.auth.AuthUseCase;
import com.ecommerce.webflux.usecase.caja.CajaUseCase;
import com.ecommerce.webflux.usecase.catalogo.ProductoUseCase;
import com.ecommerce.webflux.usecase.contabilidad.ContabilidadUseCase;
import com.ecommerce.webflux.usecase.contabilidad.ReportesUseCase;
import com.ecommerce.webflux.usecase.pedido.PedidoUseCase;
import com.ecommerce.webflux.usecase.personal.PersonalUseCase;
import com.ecommerce.webflux.usecase.salon.SalonUseCase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

class RouterRestTest {

    private WebTestClient webTestClient;
    private ProductoUseCase productoUseCase;
    private SalonUseCase salonUseCase;
    private CajaUseCase cajaUseCase;
    private EventsGateway eventsGateway;

    @BeforeEach
    void setUp() {
        Handler healthHandler = new Handler();
        AuthUseCase authUseCase = Mockito.mock(AuthUseCase.class);
        productoUseCase = Mockito.mock(ProductoUseCase.class);
        PedidoUseCase pedidoUseCase = Mockito.mock(PedidoUseCase.class);
        cajaUseCase = Mockito.mock(CajaUseCase.class);
        salonUseCase = Mockito.mock(SalonUseCase.class);
        PersonalUseCase personalUseCase = Mockito.mock(PersonalUseCase.class);
        ContabilidadUseCase contabilidadUseCase = Mockito.mock(ContabilidadUseCase.class);
        ReportesUseCase reportesUseCase = Mockito.mock(ReportesUseCase.class);
        eventsGateway = Mockito.mock(EventsGateway.class);

        RouterRest routerRest = new RouterRest();
        var routerFunction = routerRest.routerFunction(
                healthHandler,
                new AuthHandler(authUseCase),
                new ProductoHandler(productoUseCase),
                new PedidoHandler(pedidoUseCase),
                new CajaPersonalHandler(cajaUseCase, pedidoUseCase, salonUseCase, personalUseCase),
                new ContabilidadReportesHandler(contabilidadUseCase, reportesUseCase),
                new WhatsAppWebhookHandler(eventsGateway, JsonMapper.builder().build(), "token_secreto_test", ""),
                "uploads"
        );

        webTestClient = WebTestClient.bindToRouterFunction(routerFunction).build();
    }

    @Test
    void healthEndpointShouldReturnUp() {
        webTestClient.get()
                .uri("/api/health")
                .accept(MediaType.APPLICATION_JSON)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP");
    }

    @Test
    void getProductosShouldReturnCatalog() {
        when(productoUseCase.findAll()).thenReturn(Flux.just(
                Producto.builder()
                        .id(1L)
                        .nombre("Arroz Paisa")
                        .categoria("Paisa")
                        .precioUnitario(new BigDecimal("28000.00"))
                        .disponible(true)
                        .build()
        ));

        webTestClient.get()
                .uri("/api/producto")
                .accept(MediaType.APPLICATION_JSON)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].nombre").isEqualTo("Arroz Paisa")
                .jsonPath("$[0].disponible").isEqualTo(true);
    }

    @Test
    void getSalonMesasShouldReturn12TableContract() {
        when(salonUseCase.listarMesasConEstado()).thenReturn(Flux.just(
                MesaEstado.builder()
                        .mesaId(1L)
                        .numero(1)
                        .nombre("Mesa 1")
                        .capacidad(4)
                        .posX(-4.5)
                        .posZ(-3.0)
                        .rotacion(0)
                        .activa(true)
                        .estado("LIBRE")
                        .items(List.of())
                        .build()
        ));

        webTestClient.get()
                .uri("/api/salon/mesas")
                .accept(MediaType.APPLICATION_JSON)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].numero").isEqualTo(1)
                .jsonPath("$[0].estado").isEqualTo("LIBRE");
    }

    @Test
    void getCajaTurnoActualShouldReturnLiveStatus() {
        when(cajaUseCase.obtenerEstadoCajaVivo()).thenReturn(Mono.just(
                EstadoCajaVivo.builder()
                        .cajaAbierta(false)
                        .baseInicial(BigDecimal.ZERO)
                        .efectivoEsperadoCajon(BigDecimal.ZERO)
                        .detalleVueltasEnCalle(List.of())
                        .build()
        ));

        webTestClient.get()
                .uri("/api/caja/turno/actual")
                .accept(MediaType.APPLICATION_JSON)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.cajaAbierta").isEqualTo(false);
    }

    @Test
    void whatsAppWebhookVerificationShouldReturnChallengeWhenTokenMatches() {
        webTestClient.get()
                .uri("/api/webhooks/whatsapp?hub.mode=subscribe&hub.verify_token=token_secreto_test&hub.challenge=123456789")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .isEqualTo("123456789");
    }

    @Test
    void whatsAppWebhookPostShouldEnqueueIncomingTextMessage() {
        when(eventsGateway.emit(eq(EventsGateway.EVENT_WHATSAPP_MENSAJE_ENTRANTE), any()))
                .thenReturn(Mono.empty());

        String metaPayload = """
                {
                  "object": "whatsapp_business_account",
                  "entry": [{
                    "changes": [{
                      "value": {
                        "contacts": [{ "profile": { "name": "Carlos" } }],
                        "messages": [{
                          "from": "573138117136",
                          "id": "wamid.HBgM",
                          "type": "text",
                          "text": { "body": "Buenas, quiero pedir un arroz valenciano" }
                        }]
                      }
                    }]
                  }]
                }
                """;

        webTestClient.post()
                .uri("/api/webhooks/whatsapp")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(metaPayload)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("EVENT_RECEIVED");
    }
}
