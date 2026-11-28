# Payment processing platform

A synthetic local payment-processing service with an order API, Kafka ingestion and completion events, PostgreSQL persistence, schema migrations and business validation. No real payment gateway, accounts, funds or customer records are involved. The service is intentionally a development baseline, not production software.

## Requirements

- Java 21, Docker Compose v2, Python 3.10+. Gradle is provided by the included wrapper (`./gradlew`).
- Free local ports 5432, 9092 and 8080. Docker images and Gradle dependencies require network access on first setup.

## Run

```sh
docker compose up -d --wait
./gradlew test
./gradlew bootRun --args='--spring.profiles.active=lab'
```

Wait for the application startup and Kafka consumer partition assignment. In a second terminal:

```sh
curl -s http://127.0.0.1:8080/actuator/health
python3 tools/observe.py normal
python3 tools/observe.py interrupt
python3 tools/observe.py replay --count 3
python3 tools/observe.py concurrent --count 12
python3 tools/observe.py burst --count 30 --settle 5
```

The observer creates fresh orders with synthetic IDs, publishes messages, waits for processing and prints raw database-backed observations. Increase `--settle` if the consumer has not caught up; the reported counts are observations at the chosen instant, not a guarantee of completion. The interrupt scenario injects one exception following the database operation; it exercises listener redelivery, not a real process crash. The replay and concurrent scenarios issue deliberate duplicate messages. Concurrent replay uses different keys to exercise multiple partitions; actual partition assignments are visible in logs. The lab-only endpoints are not enabled without the `lab` profile.

Inspect database and application metrics:

```sh
docker compose exec -T postgres psql -U localdemo -d payments < tools/inspect.sql
curl -s http://127.0.0.1:8080/actuator/metrics/payment.processing.duration
```

Inspect Kafka result messages (stop the command when finished):

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic payment.completed --from-beginning --property print.key=true
```

## API

- `POST /orders` — body `{ "amount": 49.99, "currency": "INR" }`; returns order ID.
- `GET /orders/{id}` — order details.
- `POST /payments/requests` — body with `eventId`, `paymentId`, `orderId` (UUID strings), `amount`, `currency`; returns 202 after broker publication, not payment completion.
- `GET /payments/orders/{orderId}` — recorded transaction rows.

Each order represents one intended full-amount payment; the sample event model carries both a transport event ID and a business payment ID. The baseline validates the amount/currency against the stored order. Completion publication is a separate action. The lab does not implement refunds or inventory services.

## Source layout

Application code lives under `src/main/java/com/example/payments/`:

- `controller/`: REST API for orders and payments, plus the lab-only failure injection and replay endpoints.
- `service/`: transactional payment processing and the lab failure probe.
- `repository/`: JDBC persistence for orders and payment transactions.
- `model/`: persisted order and payment transaction records.
- `dto/`: API request bodies and the payment event payload.
- `messaging/`: Kafka consumer and publisher.
- `config/`: Kafka topics and retry configuration.

Other locations:

- `src/main/resources/db/migration/`: database schema.
- `src/test/java/`: baseline unit tests for valid and invalid business requests.
- `tools/`: raw observation and database inspection helpers.

## Reset

Stop the application, then run `docker compose down` to stop infrastructure. To delete all local database data and broker containers and begin with fresh state, use `docker compose down -v` instead, then start again. Do not use the destructive reset against any environment with valuable data.

## Scope and limitations

This is a newly authored synthetic repository, not a pre-existing third-party production project. Credentials are fixed local demonstration values, not secrets. No authentication or external payment integration is provided. The code intentionally leaves reliability and performance improvements unresolved. No runtime results or performance targets are asserted here.
