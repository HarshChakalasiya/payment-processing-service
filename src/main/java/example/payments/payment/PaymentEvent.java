package example.payments.payment;

import jakarta.validation.constraints.*;
import java.math.BigDecimal;
import java.util.UUID;

public record PaymentEvent(@NotNull UUID eventId, @NotNull UUID paymentId, @NotNull UUID orderId,
                           @NotNull @DecimalMin("0.01") @Digits(integer=12, fraction=2) BigDecimal amount,
                           @NotBlank @Pattern(regexp="[A-Z]{3}") String currency) {}
