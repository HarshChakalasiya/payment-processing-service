package com.example.payments;

import com.example.payments.config.KafkaConfig;
import com.example.payments.dto.OrderRequest;
import com.example.payments.dto.PaymentEvent;
import com.example.payments.messaging.PaymentPublisher;
import com.example.payments.model.OrderRecord;
import com.example.payments.model.PaymentTransaction;
import com.example.payments.repository.OrderRepository;
import com.example.payments.repository.PaymentRepository;
import com.example.payments.service.FailureProbe;
import com.example.payments.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = {
        "spring.kafka.consumer.group-id=payment-processor-it-${random.uuid}",
        "spring.kafka.consumer.auto-offset-reset=latest"
})
class PaymentIntegrationTest {

    @Autowired
    private OrderRepository orders;

    @Autowired
    private PaymentRepository payments;

    @Autowired
    private PaymentService service;

    @Autowired
    private PaymentPublisher publisher;

    @Autowired
    private FailureProbe probe;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private DataSource dataSource;

    @Autowired
    private ObjectMapper json;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private ConsumerFactory<String, String> consumerFactory;

    @BeforeEach
    void awaitKafkaAssignment() throws InterruptedException {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            boolean assigned = listenerRegistry.getListenerContainers().stream()
                    .allMatch(container -> !container.getAssignedPartitions().isEmpty());
            if (assigned) {
                return;
            }
            Thread.sleep(100);
        }
        fail("Timed out waiting for Kafka listener partition assignment");
    }

    @Test
    void normalValidPaymentPersistsSingleTransaction() {
        var order = createOrder("49.99", "INR");
        var event = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), order.id(), order.amount(), order.currency());

        var tx = service.process(event);

        assertNotNull(tx.id());
        assertEquals(event.eventId(), tx.eventId());
        assertEquals(event.paymentId(), tx.paymentId());
        assertEquals(order.id(), tx.orderId());
        assertEquals(0, order.amount().compareTo(tx.amount()));
        assertEquals("INR", tx.currency());

        var persisted = payments.findByOrder(order.id());
        assertEquals(1, persisted.size());
        assertEquals(tx, persisted.getFirst());
    }

    @Test
    void validationRejectsUnknownOrderAndAmountOrCurrencyMismatch() {
        var unknownOrderEvent = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                new BigDecimal("49.99"), "INR");
        assertThrows(IllegalArgumentException.class, () -> service.process(unknownOrderEvent));
        assertTrue(payments.findByPaymentId(unknownOrderEvent.paymentId()).isEmpty());

        var order = createOrder("49.99", "INR");
        var wrongAmount = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), order.id(),
                new BigDecimal("50.00"), "INR");
        assertThrows(IllegalArgumentException.class, () -> service.process(wrongAmount));

        var wrongCurrency = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), order.id(),
                new BigDecimal("49.99"), "USD");
        assertThrows(IllegalArgumentException.class, () -> service.process(wrongCurrency));

        assertTrue(payments.findByOrder(order.id()).isEmpty());
    }

    @Test
    void threeSequentialDuplicateDeliveriesCreateSingleTransactionAndReuseOriginalId() {
        var order = createOrder("49.99", "INR");
        var event = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), order.id(), order.amount(), order.currency());

        var first = service.process(event);
        var second = service.process(event);
        var third = service.process(event);

        assertEquals(first.id(), second.id());
        assertEquals(first.id(), third.id());
        assertEquals(first, second);
        assertEquals(first, third);

        var persisted = payments.findByOrder(order.id());
        assertEquals(1, persisted.size());
        assertEquals(first.id(), persisted.getFirst().id());
    }

    @Test
    void differentEventIdentifiersForSameBusinessPaymentReuseOriginalTransaction() {
        var order = createOrder("125.00", "INR");
        var paymentId = UUID.randomUUID();
        var event1 = new PaymentEvent(UUID.randomUUID(), paymentId, order.id(), order.amount(), order.currency());
        var event2 = new PaymentEvent(UUID.randomUUID(), paymentId, order.id(), order.amount(), order.currency());
        var event3 = new PaymentEvent(UUID.randomUUID(), paymentId, order.id(), order.amount(), order.currency());

        var tx1 = service.process(event1);
        var tx2 = service.process(event2);
        var tx3 = service.process(event3);

        assertEquals(tx1.id(), tx2.id());
        assertEquals(tx1.id(), tx3.id());
        assertEquals(event1.eventId(), tx2.eventId());
        assertEquals(1, payments.findByOrder(order.id()).size());
        assertEquals(tx1.id(), payments.findByPaymentId(paymentId).orElseThrow().id());
    }

    @Test
    void concurrentDuplicateRequestsCreateExactlyOneTransactionWithSharedId() throws Exception {
        var order = createOrder("49.99", "INR");
        var paymentId = UUID.randomUUID();
        int workerCount = 12;

        var ready = new CountDownLatch(workerCount);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(workerCount)) {
            List<Callable<PaymentTransaction>> tasks = new ArrayList<>();
            for (int i = 0; i < workerCount; i++) {
                var event = new PaymentEvent(UUID.randomUUID(), paymentId, order.id(), order.amount(), order.currency());
                tasks.add(() -> {
                    ready.countDown();
                    assertTrue(start.await(10, TimeUnit.SECONDS));
                    return service.process(event);
                });
            }

            List<Future<PaymentTransaction>> futures = new ArrayList<>();
            for (var task : tasks) {
                futures.add(pool.submit(task));
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS));
            start.countDown();

            List<PaymentTransaction> results = new ArrayList<>();
            for (var future : futures) {
                results.add(future.get(15, TimeUnit.SECONDS));
            }

            Set<UUID> distinctIds = results.stream().map(PaymentTransaction::id).collect(Collectors.toSet());
            assertEquals(1, distinctIds.size());

            var persisted = payments.findByOrder(order.id());
            assertEquals(1, persisted.size());
            assertEquals(distinctIds.iterator().next(), persisted.getFirst().id());
        }
    }

    @Test
    void concurrentKafkaDeliveriesAcrossPartitionsCreateSingleTransaction() throws Exception {
        var order = createOrder("49.99", "INR");
        var paymentId = UUID.randomUUID();

        try (var pool = Executors.newFixedThreadPool(6)) {
            List<Future<?>> sends = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                int index = i;
                var event = new PaymentEvent(UUID.randomUUID(), paymentId, order.id(), order.amount(), order.currency());
                sends.add(pool.submit(() -> {
                    publisher.requested(event, "partition-key-" + index);
                    return null;
                }));
            }
            for (var send : sends) {
                send.get(15, TimeUnit.SECONDS);
            }
        }

        awaitOrderTransactionCount(order.id(), 1, Duration.ofSeconds(10));
        Thread.sleep(500);
        var persisted = payments.findByOrder(order.id());
        assertEquals(1, persisted.size());
        assertEquals(paymentId, persisted.getFirst().paymentId());
    }

    @Test
    void conflictingPaymentDetailsReusingExistingPaymentIdentityAreRejected() {
        var order1 = createOrder("49.99", "INR");
        var order2SameAmount = createOrder("49.99", "INR");
        var order3DifferentAmount = createOrder("89.99", "USD");

        var paymentId = UUID.randomUUID();
        var original = new PaymentEvent(UUID.randomUUID(), paymentId, order1.id(), order1.amount(), order1.currency());
        var persistedTx = service.process(original);

        var differentOrderSameAmount = new PaymentEvent(UUID.randomUUID(), paymentId,
                order2SameAmount.id(), order2SameAmount.amount(), order2SameAmount.currency());
        assertThrows(IllegalArgumentException.class, () -> service.process(differentOrderSameAmount));

        var differentOrderAndDetails = new PaymentEvent(UUID.randomUUID(), paymentId,
                order3DifferentAmount.id(), order3DifferentAmount.amount(), order3DifferentAmount.currency());
        assertThrows(IllegalArgumentException.class, () -> service.process(differentOrderAndDetails));

        var differentAmountSameOrder = new PaymentEvent(UUID.randomUUID(), paymentId,
                order1.id(), new BigDecimal("99.99"), "INR");
        assertThrows(IllegalArgumentException.class, () -> service.process(differentAmountSameOrder));

        assertEquals(1, payments.findByOrder(order1.id()).size());
        assertTrue(payments.findByOrder(order2SameAmount.id()).isEmpty());
        assertTrue(payments.findByOrder(order3DifferentAmount.id()).isEmpty());
        assertEquals(persistedTx, payments.findByPaymentId(paymentId).orElseThrow());
    }

    @Test
    void concurrentConflictingRequestsAcceptWinnerAndRejectConflictingPayload() throws Exception {
        var order1 = createOrder("49.99", "INR");
        var order2 = createOrder("99.99", "USD");
        var paymentId = UUID.randomUUID();
        var event1 = new PaymentEvent(UUID.randomUUID(), paymentId, order1.id(), order1.amount(), order1.currency());
        var event2 = new PaymentEvent(UUID.randomUUID(), paymentId, order2.id(), order2.amount(), order2.currency());

        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            Callable<Object> task1 = () -> {
                ready.countDown();
                assertTrue(start.await(10, TimeUnit.SECONDS));
                try {
                    return service.process(event1);
                } catch (IllegalArgumentException ex) {
                    return ex;
                }
            };
            Callable<Object> task2 = () -> {
                ready.countDown();
                assertTrue(start.await(10, TimeUnit.SECONDS));
                try {
                    return service.process(event2);
                } catch (IllegalArgumentException ex) {
                    return ex;
                }
            };

            var f1 = pool.submit(task1);
            var f2 = pool.submit(task2);
            assertTrue(ready.await(10, TimeUnit.SECONDS));
            start.countDown();

            var outcomes = List.of(f1.get(15, TimeUnit.SECONDS), f2.get(15, TimeUnit.SECONDS));
            long successes = outcomes.stream().filter(PaymentTransaction.class::isInstance).count();
            long rejections = outcomes.stream().filter(IllegalArgumentException.class::isInstance).count();

            assertEquals(1, successes);
            assertEquals(1, rejections);
            assertEquals(1, payments.findByOrder(order1.id()).size() + payments.findByOrder(order2.id()).size());
        }
    }

    @Test
    void independentValidPaymentsPersistDistinctTransactions() {
        var order1 = createOrder("25.00", "INR");
        var order2 = createOrder("75.50", "USD");

        var tx1 = service.process(new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(),
                order1.id(), order1.amount(), order1.currency()));
        var tx2 = service.process(new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(),
                order2.id(), order2.amount(), order2.currency()));

        assertNotEquals(tx1.id(), tx2.id());
        assertNotEquals(tx1.paymentId(), tx2.paymentId());
        assertEquals(1, payments.findByOrder(order1.id()).size());
        assertEquals(1, payments.findByOrder(order2.id()).size());
    }

    @Test
    void postCommitInterruptionRecoversOnRetryWithoutDuplicateAndPublishesCompletion() throws Exception {
        var order = createOrder("49.99", "INR");
        var event = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), order.id(), order.amount(), order.currency());

        try (Consumer<String, String> resultConsumer = createResultsConsumerAtEnd()) {
            probe.arm(event.eventId());
            publisher.requested(event, order.id().toString());

            var completedTx = awaitCompletionForOrder(resultConsumer, order.id(), Duration.ofSeconds(15));
            var persisted = payments.findByOrder(order.id());

            assertEquals(1, persisted.size());
            assertEquals(persisted.getFirst().id(), completedTx.id());
            assertEquals(event.paymentId(), completedTx.paymentId());
            assertEquals(order.id(), completedTx.orderId());
        }
    }

    @Test
    void genuineDatabaseFailuresPropagateAndAreNotSilentlyTreatedAsDuplicates() {
        var nonExistentOrderEvent = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                new BigDecimal("49.99"), "INR");
        assertThrows(DataIntegrityViolationException.class, () -> payments.insert(nonExistentOrderEvent));

        var order = createOrder("49.99", "INR");
        var negativeAmountEvent = new PaymentEvent(UUID.randomUUID(), UUID.randomUUID(), order.id(),
                new BigDecimal("-10.00"), "INR");
        assertThrows(DataIntegrityViolationException.class, () -> payments.insert(negativeAmountEvent));
    }

    @Test
    void flywayMigrationEnforcesUniqueConstraintAndRefusesPreExistingDuplicatesWithoutDataLoss() {
        Integer uniqueConstraintCount = jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM information_schema.table_constraints
                WHERE table_schema = 'public'
                  AND table_name = 'payment_transaction'
                  AND constraint_name = 'uq_payment_transaction_payment_id'
                  AND constraint_type = 'UNIQUE'
                """, Integer.class);
        assertEquals(1, uniqueConstraintCount);

        String schema = "flyway_dup_check_" + UUID.randomUUID().toString().replace("-", "");
        try {
            Flyway.configure()
                    .dataSource(dataSource)
                    .schemas(schema)
                    .target("1")
                    .load()
                    .migrate();

            UUID orderId = UUID.randomUUID();
            UUID dupPaymentId = UUID.randomUUID();
            jdbc.update("INSERT INTO " + schema + ".customer_order(id, amount, currency) VALUES (?, 49.99, 'INR')", orderId);
            jdbc.update("INSERT INTO " + schema + ".payment_transaction(id, event_id, payment_id, order_id, amount, currency) VALUES (?, ?, ?, ?, 49.99, 'INR')",
                    UUID.randomUUID(), UUID.randomUUID(), dupPaymentId, orderId);
            jdbc.update("INSERT INTO " + schema + ".payment_transaction(id, event_id, payment_id, order_id, amount, currency) VALUES (?, ?, ?, ?, 49.99, 'INR')",
                    UUID.randomUUID(), UUID.randomUUID(), dupPaymentId, orderId);

            var migrateV2 = Flyway.configure()
                    .dataSource(dataSource)
                    .schemas(schema)
                    .load();

            assertThrows(FlywayException.class, migrateV2::migrate);

            Integer remainingRows = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM " + schema + ".payment_transaction WHERE payment_id = ?",
                    Integer.class, dupPaymentId);
            assertEquals(2, remainingRows, "Migration failure must not delete or alter existing financial records");
        } finally {
            jdbc.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
        }
    }

    private OrderRecord createOrder(String amount, String currency) {
        return orders.create(new OrderRequest(new BigDecimal(amount), currency));
    }

    private void awaitOrderTransactionCount(UUID orderId, int expectedCount, Duration timeout) throws InterruptedException {
        var deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (payments.findByOrder(orderId).size() >= expectedCount) {
                return;
            }
            Thread.sleep(100);
        }
        fail("Timed out waiting for transaction on order " + orderId);
    }

    private Consumer<String, String> createResultsConsumerAtEnd() {
        Consumer<String, String> consumer = consumerFactory.createConsumer(
                "results-verifier-" + UUID.randomUUID(), "it");
        consumer.subscribe(List.of(KafkaConfig.RESULTS));
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
            consumer.poll(Duration.ofMillis(100));
        }
        assertFalse(consumer.assignment().isEmpty(), "Result consumer failed to get partition assignment");
        consumer.seekToEnd(consumer.assignment());
        consumer.poll(Duration.ofMillis(50));
        return consumer;
    }

    private PaymentTransaction awaitCompletionForOrder(Consumer<String, String> consumer, UUID orderId, Duration timeout)
            throws Exception {
        var deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(250));
            for (var record : records) {
                var tx = json.readValue(record.value(), PaymentTransaction.class);
                if (orderId.equals(tx.orderId())) {
                    return tx;
                }
            }
        }
        fail("Timed out waiting for payment.completed message for order " + orderId);
        return null;
    }
}
