package com.ecommerce.webflux.r2dbc;

import com.ecommerce.webflux.r2dbc.helper.ReactiveAdapterOperations;
import org.reactivecommons.utils.ObjectMapper;

public class MyReactiveRepositoryAdapter extends ReactiveAdapterOperations<
    Object,
    Object,
    String,
    MyReactiveRepository
> {
    public MyReactiveRepositoryAdapter(MyReactiveRepository repository, ObjectMapper mapper) {
        super(repository, mapper, d -> mapper.map(d, Object.class));
    }
}
