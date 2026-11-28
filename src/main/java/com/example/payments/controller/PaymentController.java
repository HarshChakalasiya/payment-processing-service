package com.example.payments.controller;

import com.example.payments.dto.PaymentEvent;
import com.example.payments.messaging.PaymentPublisher;
import com.example.payments.model.PaymentTransaction;
import com.example.payments.repository.PaymentRepository;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/payments")
public class PaymentController {
    private final PaymentPublisher publisher;
    private final PaymentRepository payments;
    public PaymentController(PaymentPublisher publisher, PaymentRepository payments) {
        this.publisher = publisher; this.payments = payments;
    }

    @PostMapping("/requests")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, UUID> request(@Valid @RequestBody PaymentEvent event) throws Exception {
        publisher.requested(event, event.orderId().toString());
        return Map.of("eventId", event.eventId(), "paymentId", event.paymentId());
    }

    @GetMapping("/orders/{orderId}")
    public List<PaymentTransaction> transactions(@PathVariable UUID orderId) {
        return payments.findByOrder(orderId);
    }
}
