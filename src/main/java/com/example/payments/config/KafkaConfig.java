package com.example.payments.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {
    public static final String REQUESTS = "payment.requested";
    public static final String RESULTS = "payment.completed";

    @Bean
    NewTopic paymentRequests() {
        return TopicBuilder.name(REQUESTS).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic paymentResults() {
        return TopicBuilder.name(RESULTS).partitions(3).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(500L, 2L));
    }
}
