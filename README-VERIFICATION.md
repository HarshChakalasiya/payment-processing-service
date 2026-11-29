# Payment idempotency: verification steps

Steps to verify the idempotency changes: `V2__payment_idempotency.sql`, `PaymentRepository`, `PaymentService`, and the unchanged `PaymentListener` retry behavior.

Idempotency key: `paymentId` (`payment_transaction.payment_id`), enforced by `uq_payment_transaction_payment_id`.

Run all commands from the repository root. Ports 5433 (PostgreSQL), 9092 (Kafka) and 8080 (app) must be free.

## 0. Prerequisites

```sh
# Gradle needs any JVM to launch; the build itself uses a JDK 21 toolchain.
export JAVA_HOME="$HOME/.sdkman/candidates/java/current"
export PATH="$JAVA_HOME/bin:$PATH"

# Start from a clean database (deletes all local data)
docker compose down -v
docker compose up -d --wait
```

Define a helper used in later steps:

```sh
psql_in() { docker compose exec -T postgres psql -U localdemo "$@"; }
```

## 1. Automated tests (unit + PostgreSQL/Kafka integration)

```sh
./gradlew clean test
```

Expected: `BUILD SUCCESSFUL`. Check the counts in `build/test-results/test/*.xml` or `build/reports/tests/test/index.html`.

The integration tests use the same database and Kafka as the app (`localhost:5433`, `localhost:9092`) and leave rows behind. Repeat step 0 for a clean state.

| Scenario | Test |
| --- | --- |
| 1. Normal valid payment | `PaymentServiceTest.validPaymentIsRecorded`, `PaymentIntegrationTest.normalValidPaymentPersistsSingleTransaction` |
| 2-4. Unknown order, amount mismatch, currency mismatch | `PaymentServiceTest.*Rejected`, `PaymentIntegrationTest.validationRejectsUnknownOrderAndAmountOrCurrencyMismatch` |
| 5. Sequential duplicates | `sequentialDuplicateReturnsOriginalTransaction`, `threeSequentialDuplicateDeliveriesCreateSingleTransactionAndReuseOriginalId` |
| 6. Different event IDs, same payment | `differentEventIdsForSamePaymentReturnOriginalTransaction`, `differentEventIdentifiersForSameBusinessPaymentReuseOriginalTransaction` |
| 7. Concurrent requests | `concurrentDuplicateRequestsCreateExactlyOneTransactionWithSharedId`, `concurrentKafkaDeliveriesAcrossPartitionsCreateSingleTransaction` |
| 8. Conflicting details | `conflictingPaymentDetailsReusingExistingPaymentIdentityAreRejected`, `concurrentConflictingRequestsAcceptWinnerAndRejectConflictingPayload` |
| 9. Independent payments | `independentValidPaymentsAreProcessedSeparately`, `independentValidPaymentsPersistDistinctTransactions` |
| 10. Post-commit interruption + retry | `postCommitInterruptionRecoversOnRetryWithoutDuplicateAndPublishesCompletion` |
| 11. Existing transaction reuse | Duplicate tests above (the original `id` is returned) |
| 12. Real DB failures are not treated as duplicates | `genuineDatabaseFailurePropagatesAndIsNotTreatedAsDuplicate`, `genuineDatabaseFailuresPropagateAndAreNotSilentlyTreatedAsDuplicates` |
| Migration safety | `flywayMigrationEnforcesUniqueConstraintAndRefusesPreExistingDuplicatesWithoutDataLoss` |

## 2. Verify the Flyway migration

The app applies V1 and V2 on startup. After step 1 has run once:

```sh
psql_in -d payments -c "SELECT version, description, success FROM flyway_schema_history ORDER BY installed_rank;"
psql_in -d payments -c "\d payment_transaction"
```

Expected:
- Versions 1 and 2 both have `success = t`.
- `uq_payment_transaction_payment_id` is listed as a `UNIQUE CONSTRAINT` on `payment_id`.
- `idx_payment_business` is gone.
- `idx_payment_event` and `idx_payment_order` remain.

### 2a. The database rejects duplicate business payments directly

```sh
psql_in -d payments -c "
  INSERT INTO customer_order(id, amount, currency) VALUES ('00000000-0000-0000-0000-0000000000b1', 10.00, 'INR');
  INSERT INTO payment_transaction(id, event_id, payment_id, order_id, amount, currency)
    VALUES (gen_random_uuid(), gen_random_uuid(), '00000000-0000-0000-0000-0000000000b2', '00000000-0000-0000-0000-0000000000b1', 10.00, 'INR');
  INSERT INTO payment_transaction(id, event_id, payment_id, order_id, amount, currency)
    VALUES (gen_random_uuid(), gen_random_uuid(), '00000000-0000-0000-0000-0000000000b2', '00000000-0000-0000-0000-0000000000b1', 10.00, 'INR');"
```

Expected: the second insert fails with `duplicate key value violates unique constraint "uq_payment_transaction_payment_id"`. The whole statement is one transaction, so no rows are added.

### 2b. The migration refuses to run over existing duplicates and deletes nothing

This uses a scratch database, so your real data is untouched.

```sh
psql_in -d payments -q -c "CREATE DATABASE migration_check;"
psql_in -d migration_check -q < src/main/resources/db/migration/V1__initial_schema.sql
psql_in -d migration_check -q \
  -c "INSERT INTO customer_order(id,amount,currency) VALUES ('00000000-0000-0000-0000-000000000001',49.99,'INR');" \
  -c "INSERT INTO payment_transaction(id,event_id,payment_id,order_id,amount,currency) VALUES
      (gen_random_uuid(),gen_random_uuid(),'00000000-0000-0000-0000-0000000000aa','00000000-0000-0000-0000-000000000001',49.99,'INR'),
      (gen_random_uuid(),gen_random_uuid(),'00000000-0000-0000-0000-0000000000aa','00000000-0000-0000-0000-000000000001',49.99,'INR');"

psql_in -d migration_check -v ON_ERROR_STOP=1 --single-transaction \
  < src/main/resources/db/migration/V2__payment_idempotency.sql; echo "exit=$?"

psql_in -d migration_check -c "SELECT count(*) AS rows_remaining FROM payment_transaction;" \
  -c "SELECT indexname FROM pg_indexes WHERE tablename='payment_transaction' ORDER BY 1;"
psql_in -d payments -q -c "DROP DATABASE migration_check;"
```

Expected:
- `ERROR: Cannot apply uq_payment_transaction_payment_id: 1 duplicate payment_id group(s) ... require manual reconciliation.`
- A non-zero exit code.
- `rows_remaining = 2`.
- `idx_payment_business` still present, because the failed migration rolled back.

## 3. Run the application

Terminal 1:

```sh
./gradlew bootRun --args='--spring.profiles.active=lab'
```

Wait for the Kafka partition assignment log lines. Then in terminal 2:

```sh
curl -s http://127.0.0.1:8080/actuator/health        # {"status":"UP"}
```

### 3a. Manual testing through Swagger UI

Open <http://127.0.0.1:8080/swagger-ui.html>. The app must be running with the `lab` profile (step 3), otherwise the `/lab/*` endpoints are missing. Use the port you started the app on if it isn't 8080.

#### How to read the results

- `POST /payments/requests` always returns **202** when the message is published to Kafka. It does not say whether the payment was accepted. The consumer processes it asynchronously.
- The result is what `GET /payments/orders/{orderId}` returns about 5 seconds later, plus the app log in terminal 1.
- A rejected event is retried twice, 500 ms apart, before the consumer gives up. So a rejection appears in the log after roughly 1 second, followed by a line like `Backoff FixedBackOff{interval=500, ...} exhausted for payment.requested-N@offset`.

#### Preparation

Generate UUIDs in a terminal. Each scenario below says which ones to use:

```sh
uuidgen | tr A-Z a-z        # run once per UUID you need; use a fresh set for every run
```

In Swagger, call `POST /orders` three times and note each returned `id`:

| Name | Body |
| --- | --- |
| `ORDER_A` | `{"amount": 49.99, "currency": "INR"}` |
| `ORDER_B` | `{"amount": 89.99, "currency": "USD"}` |
| `ORDER_C` | `{"amount": 10.00, "currency": "INR"}` |

Request bodies below use the shape of `POST /payments/requests`. `<...>` means a value you fill in:

```json
{"eventId": "<EVT>", "paymentId": "<PAY>", "orderId": "<order id>", "amount": 49.99, "currency": "INR"}
```

#### Scenario checks

**1. Normal valid payment.** Send with new `EVT_1` and `PAY_1`, `ORDER_A`, `49.99`, `INR`. Then `GET /payments/orders/{ORDER_A}`.
- Expected: exactly 1 transaction. Note its `id` as `TX_1`.

**2. Unknown order.** Send with new `EVT`/`PAY`, a **random UUID** as `orderId`, `49.99`, `INR`. Then `GET /payments/orders/{that random UUID}`.
- Expected: `[]`.
- Expected log: `Unknown order`.

**3. Amount mismatch.** Send with new `EVT`/`PAY`, `ORDER_C`, amount `11.00`, `INR`. Then `GET` for `ORDER_C`.
- Expected: `[]`.
- Expected log: `Payment does not match order amount or currency`.

**4. Currency mismatch.** Send with new `EVT`/`PAY`, `ORDER_C`, `10.00`, currency `USD`. Then `GET` for `ORDER_C`.
- Expected: `[]` (still empty).
- Expected log: `Payment does not match order amount or currency`.

**5. Sequential duplicates.** Execute scenario 1's request (same `EVT_1`, `PAY_1`) two more times, so it has been sent 3 times in total. Then `GET` for `ORDER_A`.
- Expected: still exactly 1 transaction, with the same `id` as `TX_1`.
- Expected log: `Received event=<EVT_1>` and `Processed event=<EVT_1> ...` three times, all with the same `transaction=` value.

**6. Different event IDs, same business payment.** Send with a **new** `EVT_2` and the **same** `PAY_1`, `ORDER_A`, `49.99`, `INR`. Then `GET` for `ORDER_A`.
- Expected: still exactly 1 transaction, `id` equal to `TX_1`. Its `eventId` is still `EVT_1`, the first event's.

**7. Repeated delivery from several partitions.** Call `POST /lab/replay` six times. Use `key` values `src-a` to `src-f`, one per call, and the same body each time, with new `EVT_3`/`PAY_3`, `ORDER_C`, `10.00`, `INR`. Then `GET` for `ORDER_C`.
- Expected: exactly 1 transaction.
- Expected log: `Received event=<EVT_3>` six times.
- Limit: clicking Execute by hand is sequential, so this does not produce real simultaneous processing. For true concurrency use `python3 tools/observe.py concurrent --count 12` (step 4) and the automated tests in step 1.

**8. Conflicting details on an existing payment identity.** Send with a new `EVT`, the **same** `PAY_1`, but `ORDER_B`, `89.99`, `USD`. Then `GET` for `ORDER_B`, and `GET` for `ORDER_A`.
- Expected: `ORDER_B` is `[]`. `ORDER_A` still has 1 transaction (`TX_1`).
- Expected log: `Conflicting payment details for paymentId <PAY_1>`.

**8b. Same payment ID, same order, different amount.** Send with a new `EVT`, the same `PAY_1`, `ORDER_A`, amount `99.99`, `INR`. Then `GET` for `ORDER_A`.
- Expected: still 1 transaction.
- Expected log: `Payment does not match order amount or currency`. The existing order check rejects this one before the idempotency check runs.

**9. Independent valid payments.** Send with new `EVT`/`PAY` for `ORDER_B` (`89.99`, `USD`). Then `GET` for `ORDER_B`.
- Expected: 1 transaction with an `id` different from `TX_1`, while `ORDER_A` still has its single transaction.
- Note: uniqueness is on `payment_id` only. A second payment with a different `paymentId` on the same order is treated as a separate payment. No test covers that case.

**10. Interruption after the database commit, then retry.** Create a new order `ORDER_D` (`49.99`, `INR`) and generate new `EVT_4` and `PAY_4`.
1. `POST /lab/interrupt/{eventId}` with `EVT_4` and body `{}`. Expect 204.
2. `POST /payments/requests` with `EVT_4`, `PAY_4`, `ORDER_D`, `49.99`, `INR`.
3. Wait about 5 seconds, then `GET` for `ORDER_D`.
- Expected: exactly 1 transaction.
- Expected log: `Received event=<EVT_4>` twice, and `Processed event=<EVT_4> ...` once. The first attempt fails after the commit, and the retry reuses the stored transaction.
- The completion event can't be seen in Swagger. Check it with the Kafka console consumer command in step 6, using `ORDER_D`. Expect at least one message whose `id` equals the transaction `id` from the `GET`. Extra copies with the same `id` are possible if more than one app instance is running.

**11. Retrieval and reuse of an existing transaction.** This is covered by scenarios 5, 6 and 10. Every repeat returns the original transaction `id`, not a new one.

**12. Real database failures are not treated as duplicates.** Swagger can't cause a genuine database failure without stopping the database. This is covered only by the automated tests `genuineDatabaseFailurePropagatesAndIsNotTreatedAsDuplicate` and `genuineDatabaseFailuresPropagateAndAreNotSilentlyTreatedAsDuplicates` (step 1).

#### Final check

After the scenarios, confirm no business payment has more than one row:

```sh
docker compose exec -T postgres psql -U localdemo -d payments -c \
  "SELECT payment_id, count(*) FROM payment_transaction GROUP BY payment_id HAVING count(*) > 1;"
```

Expected: `(0 rows)`.

## 4. Scenario checks with the observer

Each command creates fresh orders and prints the transaction rows seen after `--settle` seconds. Increase `--settle` if a count shows 0, because the consumer may not have caught up.

```sh
python3 tools/observe.py normal     --settle 3
python3 tools/observe.py replay     --count 3  --settle 3
python3 tools/observe.py concurrent --count 12 --settle 4
python3 tools/observe.py interrupt  --settle 4
python3 tools/observe.py burst      --count 10 --settle 4
```

| Command | What it does | Expected |
| --- | --- | --- |
| `normal` | One payment | `transaction_counts: [1]` |
| `replay --count 3` | Same payment delivered 3 times | `[1]` |
| `concurrent --count 12` | Same payment sent 12 times with different Kafka keys, so several consumers see it | `[1]` |
| `interrupt` | Injects a failure after the DB commit, so Kafka redelivers | `[1]`, and the same `id` in `payment.completed` (see step 6) |
| `burst --count 10` | 10 independent payments | `[1,1,1,1,1,1,1,1,1,1]` |

## 5. Different event IDs and conflicting payloads

```sh
json() { python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])'; }
H='Content-Type: application/json'
O1=$(curl -s -X POST localhost:8080/orders -H "$H" -d '{"amount":49.99,"currency":"INR"}' | json)
O2=$(curl -s -X POST localhost:8080/orders -H "$H" -d '{"amount":89.99,"currency":"USD"}' | json)
PID=$(uuidgen | tr A-Z a-z)

# Same paymentId, two different eventIds: still one transaction
for i in 1 2; do
  curl -s -X POST localhost:8080/payments/requests -H "$H" \
    -d "{\"eventId\":\"$(uuidgen | tr A-Z a-z)\",\"paymentId\":\"$PID\",\"orderId\":\"$O1\",\"amount\":49.99,\"currency\":\"INR\"}"
done

# Conflicting payload: same paymentId, different order, amount and currency
curl -s -X POST localhost:8080/payments/requests -H "$H" \
  -d "{\"eventId\":\"$(uuidgen | tr A-Z a-z)\",\"paymentId\":\"$PID\",\"orderId\":\"$O2\",\"amount\":89.99,\"currency\":\"USD\"}"

sleep 5
curl -s localhost:8080/payments/orders/$O1; echo    # expect exactly 1 transaction
curl -s localhost:8080/payments/orders/$O2; echo    # expect []
```

Expected:
- `$O1` has one transaction, whose `eventId` is the first event's.
- `$O2` is empty.
- Terminal 1 shows `Conflicting payment details for paymentId <PID>`.
- All three POSTs return 202, because the API only confirms broker publication.
- The consumer rejects the conflicting event, retries it twice (500 ms apart), then logs the error and moves on.

## 6. Inspect persisted data and the completion event

```sh
docker compose exec -T postgres psql -U localdemo -d payments < tools/inspect.sql
```

Expected:
- Every row of the first result has `row_count = 1`.
- In the second result, `transaction_rows` equals `distinct_payments`.

Check `payment.completed` for the interrupted payment. Use the `orderId` printed by `observe.py interrupt`:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic payment.completed \
  --from-beginning --timeout-ms 4000 --property print.key=true | grep "<orderId>"
```

Expected: at least one message whose `id` equals the single database row for that order. Delivery to `payment.completed` is at-least-once, so a duplicate message with the same `id` is possible.

## 7. Review the change set

```sh
git status
git diff
```

Expected changes only:
- Modified: `README.md`, `PaymentRepository.java`, `PaymentService.java`, `PaymentServiceTest.java`
- New: `V2__payment_idempotency.sql`, `PaymentIntegrationTest.java`, `README-VERIFICATION.md`
- `V1__initial_schema.sql` and `PaymentListener.java` are untouched.

## 8. Clean up

Stop the app with Ctrl+C in terminal 1, then:

```sh
docker compose down        # keep data
docker compose down -v     # delete all local data
```

## Known limitations

- `payment.completed` publication is at-least-once. The transactional outbox is out of scope for this task.
- Different `paymentId`s on the same order are treated as different payments. Uniqueness is on `payment_id` only.
