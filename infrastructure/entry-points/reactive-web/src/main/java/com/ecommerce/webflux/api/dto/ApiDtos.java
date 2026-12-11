package com.ecommerce.webflux.api.dto;

import com.ecommerce.webflux.model.pedido.DatosEntrega;
import com.ecommerce.webflux.model.pedido.MetodoPago;
import com.ecommerce.webflux.model.pedido.Pedido;
import com.ecommerce.webflux.model.pedido.TipoServicio;
import com.ecommerce.webflux.model.usuario.Usuario;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;

public final class ApiDtos {

    private ApiDtos() {
    }

    public record LoginRequest(String usuario, String email, String password) {
        public String identificador() {
            if (usuario != null && !usuario.isBlank()) {
                return usuario;
            }
            return email;
        }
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
            String categoria,
            Boolean pagadoConCaja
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

    /* ── Nuevos DTOs Operativos (Salón, Caja, Domicilios, Personal) ── */

    public record CrearPedidoSalonRequest(
            Integer numeroMesa,
            String referenciaCliente,
            String indicacionesEntrega,
            List<DetalleVentaRequest> items
    ) {
    }

    public record CrearPedidoParaLlevarRequest(
            String clienteNombre,
            Integer numeroMesaEspera,
            String referenciaCliente,
            String indicacionesEntrega,
            MetodoPago metodoPago,
            BigDecimal montoRecibido,
            List<DetalleVentaRequest> items
    ) {
    }

    public record AgregarItemsRequest(
            List<DetalleVentaRequest> items
    ) {
    }

    public record SolicitudAnulacionRequest(
            String motivo
    ) {
    }

    public record ResolverSolicitudRequest(
            boolean aprobar
    ) {
    }

    public record PagarPedidoRequest(
            MetodoPago metodoPago,
            BigDecimal montoRecibido
    ) {
    }

    public record EntregarParaLlevarRequest(
            MetodoPago metodoPago,
            BigDecimal montoRecibido
    ) {
    }

    public record CancelarPedidoRequest(
            String motivo
    ) {
    }

    public record PagaConRequest(
            BigDecimal montoRecibido
    ) {
    }

    public record EntregarDomicilioRequest(
            boolean cobradoEfectivo,
            boolean transferenciaPendiente,
            BigDecimal montoRecibidoEfectivo
    ) {
    }

    public record AbrirTurnoCajaRequest(
            BigDecimal baseInicial,
            String observaciones
    ) {
    }

    public record CerrarTurnoCajaRequest(
            BigDecimal efectivoContado,
            String observaciones
    ) {
    }

    public record ActualizarMesaPlanoRequest(
            double posX,
            double posZ,
            double rotacion,
            int capacidad,
            boolean activa
    ) {
    }

    public record CrearStaffRequest(
            String username,
            String nombre,
            String password,
            String rol
    ) {
    }

    public record ActualizarStaffRequest(
            String nombre,
            String rol,
            Boolean enabled,
            String password
    ) {
    }

    public record HorarioLaboralDto(
            String inicio,
            String fin
    ) {
    }

    public record StaffSummaryResponse(
            Long id,
            String username,
            String email,
            String nombre,
            boolean enabled,
            Set<String> roles
    ) {
        public static StaffSummaryResponse fromDomain(Usuario u) {
            return new StaffSummaryResponse(
                    u.id(),
                    u.username(),
                    u.email(),
                    u.nombre(),
                    u.enabled(),
                    u.roles()
            );
        }
    }

    public record MeseroChipResponse(
            Long id,
            String username,
            String nombre
    ) {
        public static MeseroChipResponse fromDomain(Usuario u) {
            return new MeseroChipResponse(u.id(), u.identificadorPrincipal(), u.nombre());
        }
    }

    public record DetalleFacturaResponse(
            Long id,
            Long productoId,
            String productoNombre,
            int cantidad,
            BigDecimal precioUnitario,
            BigDecimal subtotal,
            String especificaciones,
            int ronda,
            String agregadoPorNombre
    ) {
    }

    public record FacturaResponse(
            Long ventaId,
            String numeroFactura,
            LocalDateTime fecha,
            String tipoServicio,
            Integer numeroMesa,
            Long meseroId,
            String meseroNombre,
            String referenciaCliente,
            int rondaActual,
            boolean pagado,
            String estadoFactura,
            boolean vueltasEntregadas,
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
            LocalDateTime enEsperaAt,
            LocalDateTime enCaminoAt,
            LocalDateTime entregadoAt,
            LocalDateTime mesaAtendidaAt,
            LocalDateTime pagadoAt,
            String entregadoPorNombre,
            String motivoCancelacion,
            List<DetalleFacturaResponse> items
    ) {
        public static FacturaResponse fromDomain(Pedido p) {
            DatosEntrega entrega = p.datosEntrega() != null ? p.datosEntrega() : DatosEntrega.builder().build();
            List<DetalleFacturaResponse> items = p.detalles() == null ? List.of() : p.detalles().stream()
                    .map(d -> new DetalleFacturaResponse(
                            d.id(),
                            d.productoId(),
                            d.nombreProducto(),
                            d.cantidad(),
                            d.precioUnitario(),
                            d.subtotal(),
                            d.especificaciones(),
                            d.rondaEfectiva(),
                            d.agregadoPorNombre()
                    ))
                    .toList();

            String estadoFactura = p.factura() != null && p.factura().estado() != null
                    ? p.factura().estado()
                    : "PENDIENTE_PAGO";

            String metodo = (p.factura() != null && p.factura().metodoPagoReal() != null)
                    ? p.factura().metodoPagoReal()
                    : (p.metodoPago() != null ? p.metodoPago().name() : MetodoPago.EFECTIVO.name());

            return new FacturaResponse(
                    p.id(),
                    p.factura() != null ? p.factura().numeroFactura() : null,
                    p.fecha(),
                    p.tipoServicioEfectivo().name(),
                    p.numeroMesa(),
                    p.meseroId(),
                    p.meseroNombre(),
                    p.referenciaCliente(),
                    p.rondaActualEfectiva(),
                    p.estaPagado(),
                    estadoFactura,
                    p.vueltasEntregadas(),
                    p.clienteNombre(),
                    p.clienteEmail(),
                    p.clienteTelefono(),
                    p.clienteDireccion(),
                    entrega.barrioEntrega(),
                    entrega.descripcionUbicacion(),
                    entrega.indicacionesEntrega(),
                    metodo,
                    p.montoRecibido(),
                    p.cambioEntregar(),
                    p.subtotal(),
                    p.iva(),
                    p.total(),
                    p.estado() != null ? p.estado().name() : "PREPARANDO",
                    p.origenCanal() != null ? p.origenCanal().name() : TipoServicio.DOMICILIO.name(),
                    p.enEsperaAt(),
                    p.enCaminoAt(),
                    p.entregadoAt(),
                    p.mesaAtendidaAt(),
                    p.pagadoAt(),
                    p.entregadoPorNombre(),
                    p.motivoCancelacion(),
                    items
            );
        }
    }
}
