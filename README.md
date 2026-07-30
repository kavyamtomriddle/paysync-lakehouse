# Real-Time Payment Reconciliation Engine (Streaming Lakehouse)

A high-throughput streaming data pipeline for real-time financial transaction reconciliation, built on a Medallion Lakehouse architecture with ACID guarantees, automated orchestration, and a live dashboard for reconciliation metrics.

## Overview

This project ingests, processes, and reconciles financial transaction streams in near real-time. It combines Apache Kafka for distributed ingestion, PySpark and Apache Hudi for transactional lake storage, Apache Airflow for orchestration, and a Node.js/React serving layer for visualization.

## Architecture

```
Kafka Topics (partitioned, distributed)
        │
        ▼
  Bronze Layer  ──▶  Silver Layer  ──▶  Gold Layer
 (raw ingest)      (cleaned/CDC)      (reconciled metrics)
        │                 │                  │
        └──────── PySpark + Apache Hudi ─────┘
                          │
                 Apache Airflow DAGs
              (scheduling, retries, deps)
                          │
                          ▼
            Node.js / Express Query API
                          │
                          ▼
              React Reconciliation Dashboard
```

## Key Features

- **High-Throughput Streaming Ingestion**
  Apache Kafka ingests, partitions, and buffers real-time financial transaction streams across distributed topic clusters.

- **Medallion Architecture (Bronze → Silver → Gold)**
  Implemented with PySpark and Apache Hudi to provide:
  - ACID transactional guarantees
  - CDC (Change Data Capture) upserts
  - Automated schema evolution

- **Workflow Orchestration**
  Apache Airflow DAGs manage:
  - Batch processing schedules
  - Task dependency graphs
  - Automated retry mechanisms against failure modes

- **Low-Latency Query & Serving Layer**
  A Node.js and Express API fetches refined Gold-tier reconciliation metrics and serves them to a React-based system dashboard in real time.

## Tech Stack

| Layer            | Technology                     |
|-------------------|--------------------------------|
| Ingestion         | Apache Kafka                   |
| Processing        | PySpark                        |
| Storage / Table Format | Apache Hudi (Bronze/Silver/Gold) |
| Orchestration     | Apache Airflow                 |
| API / Backend     | Node.js, Express.js            |
| Frontend          | React                          |

## Project Structure

```
.
├── kafka/              # Topic configs, producers, consumers
├── spark_jobs/         # PySpark ETL jobs (Bronze, Silver, Gold)
├── airflow/            # DAGs, operators, retry/failure handling
├── backend/            # Express API for Gold-tier metrics
├── frontend/           # React reconciliation dashboard
└── README.md
```

## Getting Started

### Prerequisites
- Apache Kafka
- Apache Spark (with Hudi support)
- Apache Airflow
- Node.js (v18+)
- npm or yarn

### Setup

```bash
# Clone the repository
git clone https://github.com/<your-username>/payment-reconciliation-engine.git
cd payment-reconciliation-engine

# Install backend dependencies
cd backend && npm install

# Install frontend dependencies
cd ../frontend && npm install

# Start Airflow (scheduler + webserver)
airflow standalone

# Submit Spark streaming job
spark-submit spark_jobs/bronze_ingest.py
```

## Roadmap

- [ ] Add automated data quality checks in Silver layer
- [ ] Extend dashboard with historical reconciliation trends
- [ ] Add support for multi-currency transaction reconciliation
- [ ] Implement alerting for reconciliation mismatches

## License

This project is open source and available under the [MIT License](LICENSE).

## Contributing

Contributions, issues, and feature requests are welcome. Feel free to open a PR or submit an issue.
