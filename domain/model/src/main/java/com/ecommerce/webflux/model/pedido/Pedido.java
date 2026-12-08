package com.ecommerce.webflux.model.pedido;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@Builder(toBuilder = true)
public record Pedido(
        Long id,
        LocalDateTime fecha,
        String clienteNombre,
        String clienteEmail,
        String clienteTelefono,
        String clienteDireccion,
        DatosEntrega datosEntrega,
        BigDecimal subtotal,
        BigDecimal iva,
        BigDecimal total,
        MetodoPago metodoPago,
        BigDecimal montoRecibido,
        BigDecimal cambioEntregar,
        EstadoPedido estado,
        OrigenCanal origenCanal,
        Factura factura,
        List<DetallePedido> detalles
) {
}
