package com.ecommerce.webflux.api;

import com.ecommerce.webflux.api.handler.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

import java.nio.file.Paths;

import static org.springframework.web.reactive.function.server.RequestPredicates.*;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

@Configuration
public class RouterRest {

    @Bean
    public RouterFunction<ServerResponse> routerFunction(
            Handler healthHandler,
            AuthHandler authHandler,
            ProductoHandler productoHandler,
            PedidoHandler pedidoHandler,
            ContabilidadReportesHandler contabilidadReportesHandler,
            WhatsAppWebhookHandler whatsAppWebhookHandler,
            @Value("${app.storage.local.dir:uploads}") String localUploadDir
    ) {
        String normalizedPath = Paths.get(localUploadDir).toAbsolutePath().normalize() + "/";

        return route(GET("/api/health"), healthHandler::listenGETUseCase)
                // Autenticación
                .andRoute(POST("/api/auth/login"), authHandler::login)
                .andRoute(POST("/api/auth/register"), authHandler::register)

                // Catálogo de productos + disponibilidad en 1 clic
                .andRoute(GET("/api/producto"), productoHandler::findAll)
                .andRoute(GET("/api/producto/{id}"), productoHandler::findById)
                .andRoute(POST("/api/producto"), productoHandler::create)
                .andRoute(PUT("/api/producto/{id}"), productoHandler::update)
                .andRoute(PATCH("/api/producto/{id}/disponibilidad"), productoHandler::cambiarDisponibilidad)
                .andRoute(PUT("/api/producto/{id}/disponibilidad"), productoHandler::cambiarDisponibilidad)
                .andRoute(POST("/api/producto/{id}/imagen"), productoHandler::uploadImagen)
                .andRoute(DELETE("/api/producto/{id}"), productoHandler::delete)

                // Ventas / Domicilios contraentrega y Cocina SSE en tiempo real
                .andRoute(POST("/api/ventas"), pedidoHandler::crearVenta)
                .andRoute(GET("/api/ventas/{id}/factura"), pedidoHandler::obtenerFactura)
                .andRoute(GET("/api/cocina/pedidos"), pedidoHandler::listarPedidosCocina)
                .andRoute(GET("/api/cocina/pedidos/stream"), pedidoHandler::streamPedidosCocina)
                .andRoute(PUT("/api/cocina/pedidos/{id}/entregado"), pedidoHandler::marcarPedidoEntregado)
                .andRoute(PUT("/api/cocina/pedidos/{id}/estado"), pedidoHandler::actualizarEstadoCocina)

                // Contabilidad autónoma sin inventario y Reportes SQL
                .andRoute(GET("/api/contabilidad/egresos"), contabilidadReportesHandler::listarEgresos)
                .andRoute(POST("/api/contabilidad/egresos"), contabilidadReportesHandler::registrarEgreso)
                .andRoute(DELETE("/api/contabilidad/egresos/{id}"), contabilidadReportesHandler::eliminarEgreso)
                .andRoute(GET("/api/reportes/ventas"), contabilidadReportesHandler::listarVentas)
                .andRoute(GET("/api/reportes/ventas/resumen"), contabilidadReportesHandler::resumenVentas)
                .andRoute(GET("/api/reportes/ventas/productos-mas-vendidos"), contabilidadReportesHandler::productosMasVendidos)
                .andRoute(GET("/api/reportes/ventas/semanal"), contabilidadReportesHandler::ventasSemanales)
                .andRoute(GET("/api/reportes/facturacion"), contabilidadReportesHandler::listarFacturas)
                .andRoute(GET("/api/reportes/facturacion/resumen"), contabilidadReportesHandler::resumenFacturacion)
                .andRoute(GET("/api/reportes/contabilidad/resumen"), contabilidadReportesHandler::resumenContabilidad)
                .andRoute(GET("/api/reportes/contabilidad/movimientos"), contabilidadReportesHandler::movimientosContables)

                // Webhook oficial de Meta WhatsApp Business Cloud API
                .andRoute(GET("/api/webhooks/whatsapp"), whatsAppWebhookHandler::verificarWebhook)
                .andRoute(POST("/api/webhooks/whatsapp"), whatsAppWebhookHandler::recibirEventoWebhook)

                // Recursos locales de imágenes cuando GCS no está activo
                .and(RouterFunctions.resources("/uploads/**", new FileSystemResource(normalizedPath)));
    }
}
