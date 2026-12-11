package com.ecommerce.webflux.model.pedido;

public enum EstadoPedido {
    CONFIRMADO,
    PREPARANDO,
    LISTO_DESPACHO,
    EN_CAMINO,
    ENTREGADO_EN_MESA,
    MESA_ATENDIDA,
    ENTREGADO,
    CANCELADO
}
