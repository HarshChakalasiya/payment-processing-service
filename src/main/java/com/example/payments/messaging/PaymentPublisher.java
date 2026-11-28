package com.example.payments.messaging;

import com.example.payments.config.KafkaConfig;
import com.example.payments.dto.PaymentEvent;
import com.example.payments.model.PaymentTransaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import java.util.concurrent.TimeUnit;

@Service
public class PaymentPublisher {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    public PaymentPublisher(KafkaTemplate<String, String> kafka, ObjectMapper json) {
        this.kafka = kafka; this.json = json;
    }

    public void requested(PaymentEvent event, String key) throws Exception {
        kafka.send(KafkaConfig.REQUESTS, key, json.writeValueAsString(event)).get(10, TimeUnit.SECONDS);
    }

    public void completed(PaymentTransaction transaction) throws Exception {
        kafka.send(KafkaConfig.RESULTS, transaction.orderId().toString(), json.writeValueAsString(transaction))
                .get(10, TimeUnit.SECONDS);
    }
}
