package com.ecommerce.webflux.r2dbc.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.math.BigDecimal;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table("productos")
public class ProductoData {
    @Id
    private Long id;
    private String nombre;
    private String categoria;
    @Column("precio_unitario")
    private BigDecimal precioUnitario;
    @Column("imagen_url")
    private String imagenUrl;
    private Boolean disponible;
}
