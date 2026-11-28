package com.example.payments.controller;

import com.example.payments.dto.PaymentEvent;
import com.example.payments.messaging.PaymentPublisher;
import com.example.payments.service.FailureProbe;
import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import java.util.UUID;

@Profile("lab")
@RestController
@RequestMapping("/lab")
public class LabController {
    private final FailureProbe probe;
    private final PaymentPublisher publisher;
    public LabController(FailureProbe probe, PaymentPublisher publisher) { this.probe = probe; this.publisher = publisher; }

    @PostMapping("/interrupt/{eventId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void interrupt(@PathVariable UUID eventId) { probe.arm(eventId); }

    @PostMapping("/replay")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void replay(@RequestParam String key, @Valid @RequestBody PaymentEvent event) throws Exception {
        publisher.requested(event, key);
    }
}
