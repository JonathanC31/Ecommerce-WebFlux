package com.ecommerce.webflux.r2dbc.adapter;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.r2dbc.core.RowsFetchSpec;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ReportesR2dbcQueryAdapterTest {

    @Mock
    private DatabaseClient databaseClient;

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void todasLasConsultasSqlTienenEspaciadoValidoSinTokensPegados() {
        DatabaseClient.GenericExecuteSpec spec = mock(DatabaseClient.GenericExecuteSpec.class);
        RowsFetchSpec fetchSpec = mock(RowsFetchSpec.class);

        when(databaseClient.sql(anyString())).thenReturn(spec);
        when(spec.bind(anyString(), any())).thenReturn(spec);
        when(spec.map(any(BiFunction.class))).thenReturn(fetchSpec);
        when(fetchSpec.all()).thenReturn(Flux.empty());
        when(fetchSpec.one()).thenReturn(Mono.empty());

        ReportesR2dbcQueryAdapter adapter = new ReportesR2dbcQueryAdapter(databaseClient);
        LocalDateTime inicio = LocalDateTime.of(2026, 12, 1, 0, 0);
        LocalDateTime fin = LocalDateTime.of(2027, 1, 1, 0, 0);

        adapter.obtenerProductosMasVendidos(5).collectList().block();
        adapter.obtenerVentasPorSemanaDelMes(inicio, fin).collectList().block();
        adapter.obtenerResumenVentas(inicio, fin, inicio, fin).block();
        adapter.obtenerResumenContabilidad(inicio, fin).block();
        adapter.listarMovimientosContables(20).collectList().block();
        adapter.obtenerResumenSemanal(LocalDate.of(2026, 12, 7)).block();

        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        verify(databaseClient, atLeastOnce()).sql(sqlCaptor.capture());

        List<String> queries = sqlCaptor.getAllValues();
        assertThat(queries).isNotEmpty();

        for (String sql : queries) {
            assertThat(sql)
                    .doesNotContain("WHEREp.")
                    .doesNotContain("ANDp.")
                    .doesNotContain(")GROUP")
                    .doesNotContain(")UNION");
        }
    }
}
