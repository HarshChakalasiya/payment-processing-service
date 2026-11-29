package com.example.payments.service;

import com.example.payments.dto.PaymentEvent;
import com.example.payments.model.OrderRecord;
import com.example.payments.model.PaymentTransaction;
import com.example.payments.repository.OrderRepository;
import com.example.payments.repository.PaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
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

    @Test
    void sequentialDuplicateReturnsOriginalTransaction() {
        when(orders.find(event.orderId())).thenReturn(Optional.of(new OrderRecord(event.orderId(), event.amount(), event.currency())));
        var originalTx = new PaymentTransaction(UUID.randomUUID(), event.eventId(), event.paymentId(),
                event.orderId(), event.amount(), event.currency());
        when(payments.insert(event)).thenReturn(originalTx);

        var first = service.process(event);
        var second = service.process(event);
        var third = service.process(event);

        assertEquals(originalTx.id(), first.id());
        assertEquals(originalTx.id(), second.id());
        assertEquals(originalTx.id(), third.id());
    }

    @Test
    void differentEventIdsForSamePaymentReturnOriginalTransaction() {
        when(orders.find(event.orderId())).thenReturn(Optional.of(new OrderRecord(event.orderId(), event.amount(), event.currency())));
        var originalTx = new PaymentTransaction(UUID.randomUUID(), event.eventId(), event.paymentId(),
                event.orderId(), event.amount(), event.currency());
        var replayedWithNewEventId = new PaymentEvent(UUID.randomUUID(), event.paymentId(),
                event.orderId(), event.amount(), event.currency());

        when(payments.insert(event)).thenReturn(originalTx);
        when(payments.insert(replayedWithNewEventId)).thenReturn(originalTx);

        var first = service.process(event);
        var second = service.process(replayedWithNewEventId);

        assertEquals(originalTx, first);
        assertEquals(originalTx, second);
        assertEquals(first.id(), second.id());
    }

    @Test
    void conflictingOrderForExistingPaymentIdentityIsRejected() {
        var secondOrderId = UUID.randomUUID();
        var conflictingEvent = new PaymentEvent(UUID.randomUUID(), event.paymentId(),
                secondOrderId, event.amount(), event.currency());
        var existingTx = new PaymentTransaction(UUID.randomUUID(), event.eventId(), event.paymentId(),
                event.orderId(), event.amount(), event.currency());

        when(orders.find(secondOrderId)).thenReturn(Optional.of(new OrderRecord(secondOrderId, event.amount(), event.currency())));
        when(payments.insert(conflictingEvent)).thenReturn(existingTx);

        assertThrows(IllegalArgumentException.class, () -> service.process(conflictingEvent));
    }

    @Test
    void conflictingAmountOrCurrencyOnPersistedPaymentIsRejected() {
        var secondOrderId = UUID.randomUUID();
        var differentAmountEvent = new PaymentEvent(UUID.randomUUID(), event.paymentId(),
                secondOrderId, new BigDecimal("99.99"), "USD");
        var existingTx = new PaymentTransaction(UUID.randomUUID(), event.eventId(), event.paymentId(),
                event.orderId(), event.amount(), event.currency());

        when(orders.find(secondOrderId)).thenReturn(Optional.of(new OrderRecord(secondOrderId, new BigDecimal("99.99"), "USD")));
        when(payments.insert(differentAmountEvent)).thenReturn(existingTx);

        assertThrows(IllegalArgumentException.class, () -> service.process(differentAmountEvent));
    }

    @Test
    void independentValidPaymentsAreProcessedSeparately() {
        var secondEvent = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("75.50"), "USD");
        when(orders.find(event.orderId())).thenReturn(Optional.of(new OrderRecord(event.orderId(), event.amount(), event.currency())));
        when(orders.find(secondEvent.orderId())).thenReturn(Optional.of(new OrderRecord(secondEvent.orderId(), secondEvent.amount(), secondEvent.currency())));

        var tx1 = new PaymentTransaction(UUID.randomUUID(), event.eventId(), event.paymentId(), event.orderId(), event.amount(), event.currency());
        var tx2 = new PaymentTransaction(UUID.randomUUID(), secondEvent.eventId(), secondEvent.paymentId(), secondEvent.orderId(), secondEvent.amount(), secondEvent.currency());
        when(payments.insert(event)).thenReturn(tx1);
        when(payments.insert(secondEvent)).thenReturn(tx2);

        var result1 = service.process(event);
        var result2 = service.process(secondEvent);

        assertNotEquals(result1.id(), result2.id());
        assertEquals(tx1, result1);
        assertEquals(tx2, result2);
    }

    @Test
    void genuineDatabaseFailurePropagatesAndIsNotTreatedAsDuplicate() {
        when(orders.find(event.orderId())).thenReturn(Optional.of(new OrderRecord(event.orderId(), event.amount(), event.currency())));
        when(payments.insert(event)).thenThrow(new DataAccessResourceFailureException("Database connection lost"));

        assertThrows(DataAccessResourceFailureException.class, () -> service.process(event));
    }
}
