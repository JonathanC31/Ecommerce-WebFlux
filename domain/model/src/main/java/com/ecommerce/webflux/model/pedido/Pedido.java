package com.ecommerce.webflux.model.pedido;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@Builder(toBuilder = true)
public record Pedido(
        Long id,
        LocalDateTime fecha,
        TipoServicio tipoServicio,
        Integer numeroMesa,
        Long meseroId,
        String meseroNombre,
        Long turnoCajaId,
        boolean vueltasEntregadas,
        Integer rondaActual,
        String referenciaCliente,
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
        LocalDateTime enEsperaAt,
        LocalDateTime enCaminoAt,
        LocalDateTime entregadoAt,
        LocalDateTime mesaAtendidaAt,
        LocalDateTime pagadoAt,
        Long entregadoPorId,
        String entregadoPorNombre,
        String motivoCancelacion,
        Factura factura,
        List<DetallePedido> detalles
) {
    public TipoServicio tipoServicioEfectivo() {
        return tipoServicio != null ? tipoServicio : TipoServicio.DOMICILIO;
    }

    public int rondaActualEfectiva() {
        return rondaActual != null && rondaActual > 0 ? rondaActual : 1;
    }

    public boolean estaPagado() {
        return factura != null && factura.estaPagada();
    }

    public boolean estaCerrado() {
        if (estado == EstadoPedido.CANCELADO) {
            return true;
        }
        if (!estaPagado()) {
            return false;
        }
        if (tipoServicioEfectivo() == TipoServicio.MESA) {
            return estado == EstadoPedido.MESA_ATENDIDA;
        }
        return estado == EstadoPedido.ENTREGADO;
    }
}
