package example.payments.order;

import java.math.BigDecimal;
import java.util.UUID;

public record OrderRecord(UUID id, BigDecimal amount, String currency) {}
