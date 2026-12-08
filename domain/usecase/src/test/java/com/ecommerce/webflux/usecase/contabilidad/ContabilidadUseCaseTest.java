package com.ecommerce.webflux.usecase.contabilidad;

import com.ecommerce.webflux.model.contabilidad.Egreso;
import com.ecommerce.webflux.model.contabilidad.gateways.EgresoRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ContabilidadUseCaseTest {

    @Mock
    private EgresoRepository egresoRepository;

    @InjectMocks
    private ContabilidadUseCase contabilidadUseCase;

    @Test
    void registrarEgresoGuardaGastoMacroSinInventario() {
        when(egresoRepository.save(any())).thenAnswer(inv -> {
            Egreso e = inv.getArgument(0);
            return Mono.just(e.toBuilder().id(1L).build());
        });

        StepVerifier.create(contabilidadUseCase.registrarEgreso(
                        "Compra 2 bultos de arroz y cajas domicilio",
                        new BigDecimal("320000"),
                        "COMPRA_INSUMOS"
                ))
                .assertNext(egreso -> {
                    assertEquals(1L, egreso.id());
                    assertEquals(new BigDecimal("320000.00"), egreso.monto());
                    assertEquals("COMPRA_INSUMOS", egreso.categoria());
                })
                .verifyComplete();
    }
}
