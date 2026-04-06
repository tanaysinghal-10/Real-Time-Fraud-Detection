package com.sentinel.detector.config;

import com.sentinel.detector.model.CardLocationState;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

/**
 * Redis configuration — sets up a typed RedisTemplate for storing
 * CardLocationState objects with JSON serialization.
 * <p>
 * Why Redis?
 * - Sub-millisecond reads/writes (vs. a database's 5-50ms).
 * - Perfect for "hot" state that changes with every transaction.
 * - We need to check a card's last location on EVERY incoming message —
 *   Redis makes this lookup nearly instant.
 */
@Configuration
public class RedisConfig {

    @Bean
    public RedisTemplate<String, CardLocationState> redisTemplate(RedisConnectionFactory connectionFactory) {
        var template = new RedisTemplate<String, CardLocationState>();
        template.setConnectionFactory(connectionFactory);

        // Use String keys (e.g., "card-location:CARD-2047")
        template.setKeySerializer(new StringRedisSerializer());
        template.setHashKeySerializer(new StringRedisSerializer());

        // Use JSON for values (so we can inspect them in Redis CLI)
        var objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        var jsonSerializer = new Jackson2JsonRedisSerializer<>(objectMapper, CardLocationState.class);

        template.setValueSerializer(jsonSerializer);
        template.setHashValueSerializer(jsonSerializer);

        template.afterPropertiesSet();
        return template;
    }
}
