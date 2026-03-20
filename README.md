# Kafka Order Fulfillment POC

An end-to-end event-driven order fulfillment pipeline built with Apache Kafka, demonstrating real-world streaming architecture patterns including Saga orchestration, CQRS, schema-driven contracts, and production-hardened reliability features.

## Architecture

```
NiFi (CSV Ingestion)
    │
    ▼
orders.placed ──► Order Enrichment ──► orders.enriched ──► Payment Service
                   (stream-table join)                        │
                                                    ┌────────┴────────┐
                                                    ▼                 ▼
                                             payments.processed   saga.compensate
                                                    │
                                                    ▼
                                             Inventory Service
                                                    │
                                            ┌───────┴───────┐
                                            ▼               ▼
                                     inventory.reserved  saga.compensate
                                            │
                                            ▼
                                     Shipping Service
                                            │
                                    ┌───────┼───────┐
                                    ▼       ▼       ▼
                             shipping.  orders.  saga.compensate
                             scheduled  completed
                                    │       │
                                    ▼       ▼
                              Order Status API (CQRS)
                              GET /orders/:id
                              GET /orders?status=...
                              GET /stats
```

## Patterns Demonstrated

| Pattern | Implementation |
|---------|---------------|
| **Event-Driven Architecture** | All services communicate exclusively through Kafka topics |
| **Stream-Table Join** | Order enrichment loads customer reference data into an in-memory Map, joins with order stream |
| **Saga (Choreography)** | Payment → Inventory → Shipping chain with compensating events on failure |
| **CQRS** | Order Status API builds a read model by consuming events from 6 topics, serves via REST |
| **Schema Contracts** | Avro schemas registered in Confluent Schema Registry for all event types |
| **Event Sourcing (Partial)** | Order Status API reconstructs order state from event history |
| **Exactly-Once Semantics** | Idempotent producers, Kafka transactions, and manual offset commits prevent duplicate processing |
| **Dead Letter Queues** | Failed messages routed to DLQ topics with error metadata for debugging and replay |
| **Schema Evolution** | Backward-compatible Avro schema changes (added `payment_method` + `currency` fields) |
| **Observability** | Prometheus metrics, health endpoints, and pre-provisioned Grafana dashboard |
| **Containerization** | All services Dockerized, full stack orchestrated via Docker Compose |
| **CI/CD** | GitHub Actions workflow validates Docker image builds on every push/PR |

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Message Broker | Confluent Cloud (Apache Kafka) |
| Schema Registry | Confluent Schema Registry (Avro) |
| Data Ingestion | Apache NiFi (Docker) |
| Services | Node.js + KafkaJS |
| REST API | Express |
| Monitoring | Prometheus + Grafana + prom-client |
| Containerization | Docker + Docker Compose |
| CI/CD | GitHub Actions |
| Dataset | [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle) |

## Kafka Topics

| Topic | Purpose | Cleanup Policy |
|-------|---------|---------------|
| `orders.placed` | Raw orders from NiFi ingestion | delete (7-day) |
| `customers.reference` | Customer lookup data | compact |
| `products.reference` | Product lookup data | compact |
| `orders.enriched` | Orders joined with customer data | delete (7-day) |
| `payments.processed` | Successful payment results | delete (7-day) |
| `inventory.reserved` | Inventory reservation confirmations | delete (7-day) |
| `shipping.scheduled` | Shipping details with delivery estimates | delete (7-day) |
| `orders.completed` | Fully processed orders | delete (7-day) |
| `saga.compensate` | Failure/compensation events | delete (7-day) |

## Services

### Order Enrichment (`services/order-enrichment/`)
Loads the full customer reference dataset (~99K records) into an in-memory lookup table, then enriches each incoming order with customer city and state via a stream-table join.

### Payment Service (`services/payment-service/`)
First step of the saga. Simulates payment processing with a 90% approval rate. Approved orders flow to inventory; declined orders publish a compensating event.

### Inventory Service (`services/inventory-service/`)
Second step of the saga. Simulates inventory reservation with a 95% success rate. Failures trigger compensation for the preceding payment step.

### Shipping Service (`services/shipping-service/`)
Final step of the saga. Simulates shipping scheduling with a 98% success rate. Successful orders publish to both `shipping.scheduled` and `orders.completed`. Failures trigger compensation for inventory and payment.

### Order Status API (`services/order-status-api/`)
CQRS read model. Consumes events from all 6 downstream topics and builds an in-memory materialized view. Exposes three REST endpoints:

- `GET /orders/:id` — Full order status with event history
- `GET /orders?status=completed&limit=10` — Filtered order list
- `GET /stats` — Order counts by status

## Prerequisites

- Node.js 18+
- Docker & Docker Compose
- Confluent Cloud account (free tier works)
- [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) CSVs in `data/seed/`

## Setup

### 1. Clone and install

```bash
git clone https://github.com/ransrcri23/kafka-order-fulfillment-poc.git
cd kafka-order-fulfillment-poc
npm install
```

### 2. Configure environment

Create a `.env` file in the project root:

```
KAFKA_BOOTSTRAP_SERVERS=your-cluster.confluent.cloud:9092
KAFKA_API_KEY=your-api-key
KAFKA_API_SECRET=your-api-secret
SCHEMA_REGISTRY_URL=https://your-registry.confluent.cloud
SCHEMA_REGISTRY_API_KEY=your-sr-key
SCHEMA_REGISTRY_API_SECRET=your-sr-secret
```

### 3. Register schemas

```bash
node register-schemas.js
```

### 4. Start the full stack

```bash
cd infrastructure
docker compose up --build
```

This starts all services, NiFi, Prometheus, and Grafana in Docker containers.

| Service | URL |
|---------|-----|
| NiFi | https://localhost:8443 (admin / admin1234567) |
| Order Status API | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3100 (admin / admin) |

### 5. Seed data via NiFi

Configure the NiFi ingestion flow to load Kaggle CSVs into Kafka topics. See [docs/nifi-setup.md](docs/nifi-setup.md) for detailed step-by-step instructions.

### 6. Query the API

```bash
# Dashboard stats
curl http://localhost:3000/stats

# Single order
curl http://localhost:3000/orders/{order_id}

# Filtered list
curl "http://localhost:3000/orders?status=completed&limit=5"
```

## Sample API Responses

### GET /stats
```json
{
  "total_orders": 3902,
  "by_status": {
    "enriched": 1428,
    "completed": 2223,
    "failed": 200,
    "inventory_reserved": 51
  }
}
```

### GET /orders/:id (completed order)
```json
{
  "order_id": "35b7d83c8629ba8d0f718d9d293cf436",
  "status": "completed",
  "customer_id": "61544bf6d5b15f5dcec75603b22fcda8",
  "customer_city": "mesquita",
  "customer_state": "RJ",
  "payment_status": "approved",
  "payment_amount": 237.03,
  "reservation_status": "reserved",
  "shipping_status": "scheduled",
  "estimated_delivery": "2026-03-16T18:25:09.806Z",
  "completed_at": "2026-03-03T18:25:09.806Z",
  "events": [
    { "topic": "payments.processed", "timestamp": "2026-03-04T01:04:54.773Z" },
    { "topic": "shipping.scheduled", "timestamp": "2026-03-04T01:04:54.875Z" },
    { "topic": "orders.enriched", "timestamp": "2026-03-04T01:04:56.173Z" },
    { "topic": "inventory.reserved", "timestamp": "2026-03-04T01:04:56.270Z" },
    { "topic": "orders.completed", "timestamp": "2026-03-04T01:04:56.366Z" }
  ]
}
```

### GET /orders/:id (failed order)
```json
{
  "order_id": "418764469a9e73f76f56783c1863bd05",
  "status": "failed",
  "customer_id": "b3c3c1b58dad3d55671825fe3715321c",
  "customer_city": "salvador",
  "customer_state": "BA",
  "failed_step": "payment",
  "failure_reason": "Payment declined",
  "compensate_steps": [],
  "events": [
    { "topic": "orders.enriched", "timestamp": "2026-03-04T01:04:55.105Z" },
    { "topic": "saga.compensate", "timestamp": "2026-03-04T01:04:55.500Z" }
  ]
}
```

## Project Structure

```
kafka-order-fulfillment-poc/
├── .github/workflows/      # GitHub Actions CI pipeline
├── data/seed/              # Kaggle CSVs (gitignored)
├── docs/                   # Architecture documentation
├── infrastructure/
│   ├── docker-compose.yml  # Full stack orchestration
│   ├── prometheus.yml      # Prometheus scrape config
│   └── grafana/            # Grafana provisioning (datasources + dashboards)
├── schemas/                # Avro schema definitions (.avsc)
│   ├── order-placed.avsc
│   ├── order-enriched.avsc
│   ├── payment-processed.avsc
│   ├── inventory-reserved.avsc
│   └── shipping-scheduled.avsc
├── services/
│   ├── order-enrichment/   # Stream-table join (Dockerfile + /metrics + /health)
│   ├── payment-service/    # Saga step 1 (Dockerfile + /metrics + /health)
│   ├── inventory-service/  # Saga step 2 (Dockerfile + /metrics + /health)
│   ├── shipping-service/   # Saga step 3 (Dockerfile + /metrics + /health)
│   └── order-status-api/   # CQRS read model + REST (Dockerfile + /metrics + /health)
├── register-schemas.js     # Schema Registry setup
├── test-consumer.js        # Basic consumer for testing
└── .env                    # Confluent Cloud credentials (gitignored)
```

## Monitoring

All services expose Prometheus metrics on `/metrics` and health checks on `/health`. A pre-provisioned Grafana dashboard provides:

- **Messages Processed Rate** — Per-service throughput (rate of messages/sec)
- **Error Rate** — Errors by service and type
- **Processing Duration (p95)** — 95th percentile latency per service
- **Total Messages Processed** — Cumulative message counts
- **Service Health** — UP/DOWN status for all services
- **Memory Usage** — Node.js heap usage per service

## Avro Schemas

All events use Avro schemas registered in Confluent Schema Registry, enforcing data contracts between services. Schemas are defined in the `schemas/` directory and registered via `register-schemas.js`.
