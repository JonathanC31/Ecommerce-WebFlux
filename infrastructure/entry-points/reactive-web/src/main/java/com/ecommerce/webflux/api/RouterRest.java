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
            CajaPersonalHandler cajaPersonalHandler,
            ContabilidadReportesHandler contabilidadReportesHandler,
            WhatsAppWebhookHandler whatsAppWebhookHandler,
            @Value("${app.storage.local.dir:uploads}") String localUploadDir
    ) {
        String normalizedPath = Paths.get(localUploadDir).toAbsolutePath().normalize() + "/";

        return route(GET("/api/health"), healthHandler::listenGETUseCase)
                // Autenticación (correo o usuario sin @)
                .andRoute(POST("/api/auth/login"), authHandler::login)
                .andRoute(POST("/api/auth/register"), authHandler::register)

                // Catálogo de productos + disponibilidad en 1 clic (Admin y Caja)
                .andRoute(GET("/api/producto"), productoHandler::findAll)
                .andRoute(GET("/api/producto/{id}"), productoHandler::findById)
                .andRoute(POST("/api/producto"), productoHandler::create)
                .andRoute(PUT("/api/producto/{id}"), productoHandler::update)
                .andRoute(PATCH("/api/producto/{id}/disponibilidad"), productoHandler::cambiarDisponibilidad)
                .andRoute(PUT("/api/producto/{id}/disponibilidad"), productoHandler::cambiarDisponibilidad)
                .andRoute(POST("/api/producto/{id}/imagen"), productoHandler::uploadImagen)
                .andRoute(DELETE("/api/producto/{id}"), productoHandler::delete)

                // Bus SSE unificado de Operación (Cocina, Meseros, Caja, Domicilios y Salón 3D)
                .andRoute(GET("/api/operacion/stream"), pedidoHandler::streamOperacion)

                // Ventas Web y Cocina SSE en tiempo real
                .andRoute(POST("/api/ventas"), pedidoHandler::crearVenta)
                .andRoute(GET("/api/ventas/{id}/factura"), pedidoHandler::obtenerFactura)
                .andRoute(GET("/api/cocina/pedidos"), pedidoHandler::listarPedidosCocina)
                .andRoute(GET("/api/cocina/pedidos/stream"), pedidoHandler::streamPedidosCocina)
                .andRoute(PUT("/api/cocina/pedidos/{id}/entregado"), pedidoHandler::marcarPedidoEntregado)
                .andRoute(PUT("/api/cocina/pedidos/{id}/estado"), pedidoHandler::actualizarEstadoCocina)

                // Salón, Mesas (1..12) y Meseros
                .andRoute(GET("/api/salon/mesas"), cajaPersonalHandler::listarMesasSalon)
                .andRoute(PUT("/api/salon/mesas/{id}"), cajaPersonalHandler::actualizarMesaPlano)
                .andRoute(GET("/api/salon/meseros"), cajaPersonalHandler::listarMeserosChips)
                .andRoute(POST("/api/salon/pedidos"), pedidoHandler::crearPedidoSalon)
                .andRoute(GET("/api/salon/pedidos/activos"), pedidoHandler::listarPedidosSalonActivos)
                .andRoute(POST("/api/salon/pedidos/{id}/items"), pedidoHandler::agregarItemsAPedido)
                .andRoute(PUT("/api/salon/pedidos/{id}/entregado"), pedidoHandler::marcarEntregadoEnMesa)
                .andRoute(PUT("/api/salon/pedidos/{id}/atendida"), pedidoHandler::marcarMesaAtendida)
                .andRoute(POST("/api/salon/pedidos/{id}/solicitud-anulacion"), pedidoHandler::solicitarAnulacionMesero)

                // Caja, Turnos diarios, Para llevar, Cobros y Anulaciones
                .andRoute(GET("/api/caja/turno/actual"), cajaPersonalHandler::estadoTurnoActual)
                .andRoute(POST("/api/caja/turno/abrir"), cajaPersonalHandler::abrirTurno)
                .andRoute(POST("/api/caja/turno/cerrar"), cajaPersonalHandler::cerrarTurno)
                .andRoute(GET("/api/caja/turnos"), cajaPersonalHandler::listarTurnosHistorial)
                .andRoute(GET("/api/caja/turnos/{id}"), cajaPersonalHandler::obtenerTurnoPorId)
                .andRoute(POST("/api/caja/gastos"), cajaPersonalHandler::registrarGastoCaja)
                .andRoute(GET("/api/caja/pedidos/activos"), cajaPersonalHandler::listarPedidosOperativosCaja)
                .andRoute(POST("/api/caja/pedidos"), cajaPersonalHandler::crearPedidoParaLlevar)
                .andRoute(PUT("/api/caja/pedidos/{id}/en-espera"), cajaPersonalHandler::pasarParaLlevarAEspera)
                .andRoute(PUT("/api/caja/pedidos/{id}/entregar"), cajaPersonalHandler::entregarParaLlevar)
                .andRoute(PUT("/api/caja/pedidos/{id}/pagar"), cajaPersonalHandler::pagarPedido)
                .andRoute(PUT("/api/caja/pedidos/{id}/paga-con"), cajaPersonalHandler::actualizarPagaCon)
                .andRoute(DELETE("/api/caja/pedidos/{id}/items/{detalleId}"), cajaPersonalHandler::eliminarItemDePedido)
                .andRoute(PUT("/api/caja/pedidos/{id}/cancelar"), cajaPersonalHandler::cancelarPedido)
                .andRoute(GET("/api/caja/solicitudes"), cajaPersonalHandler::listarSolicitudesAnulacion)
                .andRoute(PUT("/api/caja/solicitudes/{id}"), cajaPersonalHandler::resolverSolicitudAnulacion)

                // Domiciliarios
                .andRoute(GET("/api/domicilios/activos"), pedidoHandler::listarDomiciliosActivos)
                .andRoute(PUT("/api/domicilios/{id}/en-camino"), pedidoHandler::despacharDomicilioEnCamino)
                .andRoute(PUT("/api/domicilios/{id}/entregado"), pedidoHandler::entregarDomicilio)

                // Personal y Horario Laboral (08:00–23:00)
                .andRoute(GET("/api/admin/usuarios"), cajaPersonalHandler::listarPersonal)
                .andRoute(POST("/api/admin/usuarios"), cajaPersonalHandler::crearPersonal)
                .andRoute(PUT("/api/admin/usuarios/{id}"), cajaPersonalHandler::actualizarPersonal)
                .andRoute(GET("/api/admin/configuracion/horario"), cajaPersonalHandler::obtenerHorario)
                .andRoute(PUT("/api/admin/configuracion/horario"), cajaPersonalHandler::actualizarHorario)

                // Contabilidad Semanal y Reportes SQL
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
                .andRoute(GET("/api/reportes/contabilidad/semanal"), contabilidadReportesHandler::resumenSemanalContabilidad)
                .andRoute(GET("/api/reportes/contabilidad/semanas"), contabilidadReportesHandler::ultimasSemanasContabilidad)

                // Webhook oficial de Meta WhatsApp Business Cloud API
                .andRoute(GET("/api/webhooks/whatsapp"), whatsAppWebhookHandler::verificarWebhook)
                .andRoute(POST("/api/webhooks/whatsapp"), whatsAppWebhookHandler::recibirEventoWebhook)

                // Recursos locales de imágenes cuando GCS no está activo
                .and(RouterFunctions.resources("/uploads/**", new FileSystemResource(normalizedPath)));
    }
}
