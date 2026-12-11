package com.ecommerce.webflux.r2dbc.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table("egresos")
public class EgresoData {
    @Id
    private Long id;
    private String descripcion;
    private BigDecimal monto;
    private LocalDateTime fecha;
    private String categoria;
    @Column("referencia_id")
    private Long referenciaId;
    @Column("turno_caja_id")
    private Long turnoCajaId;
    @Column("pagado_con_caja")
    private Boolean pagadoConCaja;
    private String tipo;
}
