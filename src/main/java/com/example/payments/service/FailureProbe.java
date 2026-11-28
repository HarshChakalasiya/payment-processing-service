package com.example.payments.service;

import org.springframework.stereotype.Component;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class FailureProbe {
    private final Set<UUID> armed = ConcurrentHashMap.newKeySet();

    public void arm(UUID eventId) { armed.add(eventId); }

    public void afterCommit(UUID eventId) {
        if (armed.remove(eventId)) throw new IllegalStateException("Injected processing interruption for " + eventId);
    }
}
