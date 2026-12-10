package com.ecommerce.webflux.usecase.agente;

import com.ecommerce.webflux.model.agente.MensajeHistorial;
import com.ecommerce.webflux.model.pedido.EstadoPedido;
import com.ecommerce.webflux.model.pedido.Factura;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.producto.Producto;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnrutadorRespuestasRapidasTest {

    private static final ZoneId BOGOTA = ZoneId.of("America/Bogota");

    private final List<Producto> menuPrueba = List.of(
            Producto.builder().id(1L).nombre("Arroz a la Valenciana con Pollo - Bandeja (1 porción)").categoria("Valenciano").precioUnitario(new BigDecimal("14000.00")).disponible(true).build(),
            Producto.builder().id(2L).nombre("Arroz a la Valenciana con Costilla - Media (4 porciones)").categoria("Valenciano").precioUnitario(new BigDecimal("38000.00")).disponible(true).build(),
            Producto.builder().id(3L).nombre("Arroz con Todas las Carnes - Bandeja (1 porción)").categoria("Todas las Carnes").precioUnitario(new BigDecimal("12000.00")).disponible(true).build(),
            Producto.builder().id(4L).nombre("Arroz Paisa - Caja (8 porciones)").categoria("Paisa").precioUnitario(new BigDecimal("60000.00")).disponible(true).build()
    );

    @Test
    void solicitudDeMenuRespondePlantillaWhatsAppConCeroTokens() {
        ZonedDateTime juevesMediodia = ZonedDateTime.of(2026, 12, 10, 12, 30, 0, 0, BOGOTA);

        Optional<String> respuesta = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "Me puedes envía el menu?",
                "Jonathan",
                menuPrueba,
                List.of(),
                List.of(),
                juevesMediodia
        );

        assertTrue(respuesta.isPresent());
        String texto = respuesta.get();
        assertTrue(texto.contains("*Arroz con Todas las Carnes*"));
        assertTrue(texto.contains("*Arroz a la Valenciana*"));
        assertTrue(texto.contains("$38.000"));
        assertTrue(texto.contains("320 334 5261"));
        assertFalse(texto.contains("**"));
    }

    @Test
    void respuestaAfirmativaTrasOfrecerMenuEnviaLaCartaSinLlamarIa() {
        ZonedDateTime juevesMediodia = ZonedDateTime.of(2026, 12, 10, 13, 0, 0, 0, BOGOTA);
        List<MensajeHistorial> historial = List.of(
                new MensajeHistorial("user", "Hola tienen servicio?"),
                new MensajeHistorial("model", "¡Hola, Jonathan! ¿Te gustaría que te comparta nuestro menú para elegir algo delicioso?")
        );

        Optional<String> respuesta = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "Sí porfa",
                "Jonathan",
                menuPrueba,
                List.of(),
                historial,
                juevesMediodia
        );

        assertTrue(respuesta.isPresent());
        assertTrue(respuesta.get().contains("*Arroz Paisa*"));
    }

    @Test
    void preguntaFueraDeDominioComoClimaSeBloqueaConCeroTokens() {
        ZonedDateTime juevesMediodia = ZonedDateTime.of(2026, 12, 10, 14, 0, 0, 0, BOGOTA);

        Optional<String> respuesta = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "Hola, ¿cómo está el clima hoy en Algeciras?",
                "Jonathan",
                menuPrueba,
                List.of(),
                List.of(),
                juevesMediodia
        );

        assertTrue(respuesta.isPresent());
        assertTrue(respuesta.get().contains("asistente exclusivo de domicilios"));
    }

    @Test
    void consultaDeNequiYUbicacionYEstadoPedidoRespondeSinIa() {
        ZonedDateTime sabadoNoche = ZonedDateTime.of(2026, 12, 12, 19, 30, 0, 0, BOGOTA);

        Optional<String> nequi = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "¿Cuál es el número de Nequi y cuánto cobran de domicilio?",
                "Jonathan", menuPrueba, List.of(), List.of(), sabadoNoche
        );
        assertTrue(nequi.isPresent());
        assertTrue(nequi.get().contains("320 334 5261"));
        assertTrue(nequi.get().contains("GRATIS"));

        Optional<String> ubicacion = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "¿Dónde están ubicados?",
                "Jonathan", menuPrueba, List.of(), List.of(), sabadoNoche
        );
        assertTrue(ubicacion.isPresent());
        assertTrue(ubicacion.get().contains("Calle 5 #4-07 Centro, Algeciras"));

        Pedido pedido = Pedido.builder()
                .id(7L)
                .estado(EstadoPedido.EN_CAMINO)
                .total(new BigDecimal("40000.00"))
                .factura(Factura.builder().numeroFactura("FAC-000007").build())
                .build();
        Optional<String> estado = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "¿Cómo va mi pedido?",
                "Jonathan", menuPrueba, List.of(pedido), List.of(), sabadoNoche
        );
        assertTrue(estado.isPresent());
        assertTrue(estado.get().contains("FAC-000007"));
        assertTrue(estado.get().contains("En camino"));
    }

    @Test
    void pedidoRealOConsultaDePlatoEspecificoPasaAGemini() {
        ZonedDateTime juevesMediodia = ZonedDateTime.of(2026, 12, 10, 13, 15, 0, 0, BOGOTA);

        Optional<String> consultaPlato = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "Claro, ¿tienen arroz con todas las carnes?",
                "Jonathan", menuPrueba, List.of(), List.of(), juevesMediodia
        );
        assertTrue(consultaPlato.isEmpty());

        Optional<String> pedido = EnrutadorRespuestasRapidas.intentarResolverSinIa(
                "Quiero una bandeja de arroz a la valenciana con costilla para el barrio Centro",
                "Jonathan", menuPrueba, List.of(), List.of(), juevesMediodia
        );
        assertTrue(pedido.isEmpty());
    }
}
