package com.ecommerce.webflux.redis.template;

import com.ecommerce.webflux.redis.template.helper.ReactiveTemplateAdapterOperations;
import org.reactivecommons.utils.ObjectMapper;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;

public class ReactiveRedisTemplateAdapter extends ReactiveTemplateAdapterOperations<Object, String, Object> {
    public ReactiveRedisTemplateAdapter(ReactiveRedisConnectionFactory connectionFactory, ObjectMapper mapper) {
        super(connectionFactory, mapper, d -> mapper.map(d, Object.class));
    }
}
