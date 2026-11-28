package com.example.payments.service;

import com.example.payments.dto.PaymentEvent;
import com.example.payments.model.PaymentTransaction;
import com.example.payments.repository.OrderRepository;
import com.example.payments.repository.PaymentRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {
    private final OrderRepository orders;
    private final PaymentRepository payments;

    public PaymentService(OrderRepository orders, PaymentRepository payments) {
        this.orders = orders;
        this.payments = payments;
    }

    @Transactional
    public PaymentTransaction process(PaymentEvent event) {
        var order = orders.find(event.orderId()).orElseThrow(() -> new IllegalArgumentException("Unknown order"));
        if (order.amount().compareTo(event.amount()) != 0 || !order.currency().equals(event.currency())) {
            throw new IllegalArgumentException("Payment does not match order amount or currency");
        }
        return payments.insert(event);
    }
}
