package com.example.payments.messaging;

import com.example.payments.config.KafkaConfig;
import com.example.payments.dto.PaymentEvent;
import com.example.payments.service.FailureProbe;
import com.example.payments.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class PaymentListener {
    private static final Logger log = LoggerFactory.getLogger(PaymentListener.class);
    private final ObjectMapper json;
    private final Validator validator;
    private final PaymentService service;
    private final PaymentPublisher publisher;
    private final FailureProbe probe;
    private final MeterRegistry metrics;

    public PaymentListener(ObjectMapper json, Validator validator, PaymentService service,
                           PaymentPublisher publisher, FailureProbe probe, MeterRegistry metrics) {
        this.json = json; this.validator = validator; this.service = service;
        this.publisher = publisher; this.probe = probe; this.metrics = metrics;
    }

    @KafkaListener(topics = KafkaConfig.REQUESTS)
    public void receive(ConsumerRecord<String, String> record, Acknowledgment ack) throws Exception {
        var timer = Timer.start(metrics);
        try {
            var event = json.readValue(record.value(), PaymentEvent.class);
            if (!validator.validate(event).isEmpty()) throw new IllegalArgumentException("Invalid payment event");
            log.info("Received event={} partition={} offset={}", event.eventId(), record.partition(), record.offset());
            var transaction = service.process(event);
            probe.afterCommit(event.eventId());
            publisher.completed(transaction);
            ack.acknowledge();
            log.info("Processed event={} transaction={}", event.eventId(), transaction.id());
        } finally {
            timer.stop(Timer.builder("payment.processing.duration").publishPercentiles(0.95, 0.99).register(metrics));
        }
    }
}
