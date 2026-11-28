package com.example.payments.service;

import com.example.payments.dto.PaymentEvent;
import com.example.payments.model.OrderRecord;
import com.example.payments.model.PaymentTransaction;
import com.example.payments.repository.OrderRepository;
import com.example.payments.repository.PaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaymentServiceTest {
    private OrderRepository orders;
    private PaymentRepository payments;
    private PaymentService service;
    private PaymentEvent event;

    @BeforeEach
    void setUp() {
        orders = mock(OrderRepository.class);
        payments = mock(PaymentRepository.class);
        service = new PaymentService(orders, payments);
        event = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("49.99"), "INR");
    }

    @Test
    void validPaymentIsRecorded() {
        when(orders.find(event.orderId())).thenReturn(Optional.of(new OrderRecord(event.orderId(), event.amount(), event.currency())));
        var tx = new PaymentTransaction(UUID.randomUUID(), event.eventId(), event.paymentId(), event.orderId(), event.amount(), event.currency());
        when(payments.insert(event)).thenReturn(tx);
        assertEquals(tx, service.process(event));
    }

    @Test
    void unknownOrderIsRejected() {
        when(orders.find(event.orderId())).thenReturn(Optional.empty());
        assertThrows(IllegalArgumentException.class, () -> service.process(event));
        verifyNoInteractions(payments);
    }

    @Test
    void amountMismatchIsRejected() {
        when(orders.find(event.orderId())).thenReturn(Optional.of(new OrderRecord(event.orderId(), new BigDecimal("50.00"), "INR")));
        assertThrows(IllegalArgumentException.class, () -> service.process(event));
        verifyNoInteractions(payments);
    }

    @Test
    void currencyMismatchIsRejected() {
        when(orders.find(event.orderId())).thenReturn(Optional.of(new OrderRecord(event.orderId(), event.amount(), "USD")));
        assertThrows(IllegalArgumentException.class, () -> service.process(event));
        verifyNoInteractions(payments);
    }
}
