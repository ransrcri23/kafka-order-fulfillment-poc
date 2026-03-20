# NiFi Flow Setup Guide

This guide walks through creating the NiFi data ingestion flow that seeds Kaggle CSV data into Kafka topics.

## Overview

The flow reads 3 CSV files from the Olist dataset and publishes each row as a JSON message to the corresponding Kafka topic:

| CSV File | Kafka Topic |
|----------|-------------|
| `olist_orders_dataset.csv` | `orders.placed` |
| `olist_customers_dataset.csv` | `customers.reference` |
| `olist_products_dataset.csv` | `products.reference` |

## Prerequisites

- NiFi running at `https://localhost:8443` (started via `docker compose up`)
- Kaggle CSVs placed in `data/seed/` directory
- Confluent Cloud credentials (bootstrap server, API key, API secret)

## Flow Architecture

Each CSV file uses the same 3-processor pattern:

```
GetFile → SplitRecord → PublishKafka_2_6
```

- **GetFile** — Reads the CSV file from disk
- **SplitRecord** — Converts CSV rows into individual JSON records
- **PublishKafka_2_6** — Publishes each JSON record to the Kafka topic

## Step-by-Step Setup

### 1. Create Controller Services

Before adding processors, create two shared controller services that all flows will reuse.

1. Right-click the canvas → **Configure** → **Controller Services** tab → **+**
2. Add a **CSVReader**:
   - Use default settings
   - Click the lightning bolt icon to **Enable** it
3. Add a **JsonRecordSetWriter**:
   - Use default settings
   - Click the lightning bolt icon to **Enable** it

### 2. Build the Orders Flow

#### GetFile Processor
1. Drag a processor onto the canvas → search for **GetFile**
2. Configure properties:
   - **Input Directory:** `/data/seed`
   - **File Filter:** `olist_orders_dataset.csv`
   - **Keep Source File:** `true`

#### SplitRecord Processor
1. Drag a processor → search for **SplitRecord**
2. Configure properties:
   - **Record Reader:** select the CSVReader created in step 1
   - **Record Writer:** select the JsonRecordSetWriter created in step 1
   - **Records Per Split:** `1`
3. Under **Relationships** tab:
   - Auto-terminate: `original`, `failure`

#### PublishKafka_2_6 Processor
1. Drag a processor → search for **PublishKafka_2_6**
2. Configure properties:
   - **Kafka Brokers:** `<your-confluent-cloud-bootstrap-server>` (same as `KAFKA_BOOTSTRAP_SERVERS` in `.env`)
   - **Topic Name:** `orders.placed`
   - **Security Protocol:** `SASL_SSL`
   - **SASL Mechanism:** `PLAIN`
   - **Username:** `<your KAFKA_API_KEY>`
   - **Password:** `<your KAFKA_API_SECRET>`
3. Under **Relationships** tab:
   - Auto-terminate: `success`, `failure`

#### Connect the Processors
1. Drag a connection from **GetFile** → **SplitRecord** (select `success`)
2. Drag a connection from **SplitRecord** → **PublishKafka_2_6** (select `splits`)

### 3. Build the Customers Flow

Repeat step 2 with these differences:
- GetFile **File Filter:** `olist_customers_dataset.csv`
- PublishKafka **Topic Name:** `customers.reference`
- Reuse the same CSVReader and JsonRecordSetWriter

### 4. Build the Products Flow

Repeat step 2 with these differences:
- GetFile **File Filter:** `olist_products_dataset.csv`
- PublishKafka **Topic Name:** `products.reference`
- Reuse the same CSVReader and JsonRecordSetWriter

## Running the Flow

1. Select all processors (Ctrl+A)
2. Click the **Play** button in the toolbar to start all processors
3. Monitor the flow — you should see data counts on the connections
4. Once all records are processed, stop the processors to avoid re-reading files

## Important Notes

- **Keep Source File** must be `true` or NiFi will delete the CSV after reading it
- **Records Per Split = 1** ensures each Kafka message contains exactly one record
- The `customers.reference` topic uses **compacted** cleanup, so customer records persist indefinitely
- NiFi wraps JSON output in arrays — the order-enrichment service handles this with `JSON.parse()[0]`

## Exporting the Flow

After setup, export the flow for future use:
1. Right-click on an empty area of the canvas
2. Select **Download flow definition**
3. Save as `infrastructure/nifi-flow.json`
