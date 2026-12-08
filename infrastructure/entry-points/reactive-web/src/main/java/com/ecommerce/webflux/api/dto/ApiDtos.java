package com.ecommerce.webflux.api.dto;

import com.ecommerce.webflux.model.pedido.DatosEntrega;
import com.ecommerce.webflux.model.pedido.MetodoPago;
import com.ecommerce.webflux.model.pedido.Pedido;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

public final class ApiDtos {

    private ApiDtos() {
    }

    public record LoginRequest(String email, String password) {
    }

    public record RegisterRequest(
            String nombre,
            String email,
            String password,
            String telefono,
            String direccionEnvio,
            String preferencias
    ) {
    }

    public record DisponibilidadRequest(Boolean disponible) {
    }

    public record CrearEgresoRequest(
            String descripcion,
            BigDecimal monto,
            String categoria
    ) {
    }

    public record ActualizarEstadoPedidoRequest(String estado) {
    }

    public record DetalleVentaRequest(
            Long productoId,
            int cantidad,
            String especificaciones
    ) {
    }

    public record CrearVentaRequest(
            String clienteNombre,
            String clienteEmail,
            String clienteTelefono,
            String clienteDireccion,
            String barrioEntrega,
            String descripcionUbicacion,
            String indicacionesEntrega,
            MetodoPago metodoPago,
            BigDecimal montoRecibido,
            List<DetalleVentaRequest> items
    ) {
    }

    public record DetalleFacturaResponse(
            String productoNombre,
            int cantidad,
            BigDecimal precioUnitario,
            BigDecimal subtotal,
            String especificaciones
    ) {
    }

    public record FacturaResponse(
            Long ventaId,
            String numeroFactura,
            LocalDateTime fecha,
            String clienteNombre,
            String clienteEmail,
            String clienteTelefono,
            String clienteDireccion,
            String barrioEntrega,
            String descripcionUbicacion,
            String indicacionesEntrega,
            String metodoPago,
            BigDecimal montoRecibido,
            BigDecimal cambioEntregar,
            BigDecimal subtotal,
            BigDecimal iva,
            BigDecimal total,
            String estado,
            String origenCanal,
            List<DetalleFacturaResponse> items
    ) {
        public static FacturaResponse fromDomain(Pedido p) {
            DatosEntrega entrega = p.datosEntrega() != null ? p.datosEntrega() : DatosEntrega.builder().build();
            List<DetalleFacturaResponse> items = p.detalles() == null ? List.of() : p.detalles().stream()
                    .map(d -> new DetalleFacturaResponse(
                            d.nombreProducto(),
                            d.cantidad(),
                            d.precioUnitario(),
                            d.subtotal(),
                            d.especificaciones()
                    ))
                    .toList();

            return new FacturaResponse(
                    p.id(),
                    p.factura() != null ? p.factura().numeroFactura() : null,
                    p.fecha(),
                    p.clienteNombre(),
                    p.clienteEmail(),
                    p.clienteTelefono(),
                    p.clienteDireccion(),
                    entrega.barrioEntrega(),
                    entrega.descripcionUbicacion(),
                    entrega.indicacionesEntrega(),
                    p.metodoPago() != null ? p.metodoPago().name() : MetodoPago.EFECTIVO.name(),
                    p.montoRecibido(),
                    p.cambioEntregar(),
                    p.subtotal(),
                    p.iva(),
                    p.total(),
                    p.estado() != null ? p.estado().name() : "PREPARANDO",
                    p.origenCanal() != null ? p.origenCanal().name() : "WEB",
                    items
            );
        }
    }
}
