package example.payments.payment;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentTransaction(UUID id, UUID eventId, UUID paymentId, UUID orderId,
                                 BigDecimal amount, String currency) {}
