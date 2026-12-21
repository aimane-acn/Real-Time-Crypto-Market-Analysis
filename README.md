
# Real-Time Crypto Market Analysis

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Apache Hudi](https://img.shields.io/badge/Apache%20Hudi-FF6F00?style=for-the-badge)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-F46800?style=for-the-badge&logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-C72E49?style=for-the-badge&logo=minio&logoColor=white)

## 📌 Project Overview

An end-to-end real-time Big Data pipeline designed to collect, process, store, analyze, and visualize cryptocurrency market data.

The platform ingests live cryptocurrency prices from Binance through Apache Kafka, processes streaming data using PySpark Structured Streaming, and stores it in an Apache Hudi Lakehouse based on the **Medallion Architecture (Bronze / Silver / Gold)**.

The system computes technical indicators using sliding windows, detects abnormal market movements through an MLlib KMeans model, automates maintenance workflows with Apache Airflow, and provides interactive real-time monitoring through Grafana dashboards.

This project was developed as part of the Master's program in Data Analytics and Artificial Intelligence (ADIA) at Ibn Zohr University — Faculty of Sciences, Agadir.

---

## 🎯 Project Objectives

### 1. Real-Time Data Ingestion

- Collect live cryptocurrency trades through the Binance WebSocket API.
- Stream market data using Apache Kafka.
- Ensure continuous ingestion with automatic reconnection and error handling.
- Monitor Bitcoin (BTC), Ethereum (ETH), Binance Coin (BNB), and Solana (SOL).

### 2. Data Engineering & Lakehouse

- Implement a Medallion Architecture with Bronze, Silver, and Gold layers.
- Store and manage streaming data using Apache Hudi.
- Clean, transform, and aggregate raw market data.
- Handle late-arriving data and duplicate records.

### 3. Streaming Analytics & Machine Learning

- Process market data using PySpark Structured Streaming.
- Compute technical indicators such as SMA, EMA, volatility, and volume ratio.
- Detect abnormal market movements using MLlib KMeans.
- Compare cryptocurrency performance through Spark SQL.

### 4. Orchestration & Visualization

- Automate maintenance workflows using Apache Airflow.
- Perform data quality checks and generate daily reports.
- Visualize market indicators through Grafana dashboards.
- Configure alerts for abnormal market movements.

---

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data ingestion, processing, and automation |
| Binance WebSocket API | Real-time cryptocurrency market data |
| Apache Kafka | Distributed event streaming |
| PySpark | Distributed data processing |
| Spark Structured Streaming | Real-time streaming analytics |
| Spark MLlib | KMeans anomaly detection |
| Spark SQL | Market analysis and asset comparisons |
| Apache Hudi | Lakehouse storage and incremental updates |
| MinIO | S3-compatible object storage |
| Apache Airflow | Workflow orchestration and maintenance |
| Grafana | Interactive dashboards and alerting |
| Docker & Docker Compose | Containerization and deployment |
| Git / GitHub | Version control and collaboration |

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    B[Binance WebSocket] --> P[Python Producer]
    P --> K[Apache Kafka - prix]
    K --> S[Spark Structured Streaming]
    S --> R[Hudi Bronze - Raw Data]
    R --> C[Hudi Silver - Cleaned Data]
    C --> G[Hudi Gold - Analytics]
    G --> D[Grafana Dashboards]
    G --> A[Apache Airflow Maintenance]
```

### Architecture Components

| Layer | Technology | Responsibility |
|---|---|---|
| Data Source | Binance WebSocket | Live trades for BTC, ETH, BNB, and SOL |
| Ingestion | Apache Kafka | Streaming through the `prix` topic |
| Processing | PySpark, Spark SQL, MLlib | Indicators, anomaly detection, and comparisons |
| Storage | Apache Hudi, MinIO / Local FS | Bronze, Silver, and Gold layers |
| Orchestration | Apache Airflow | Compaction, quality checks, and reporting |
| Visualization | Grafana | Live prices, technical indicators, and alerts |

---

## 🗄️ Medallion Architecture

The Lakehouse is organized into three complementary data layers.

| Layer | Data Type | Description |
|---|---|---|
| Bronze | Raw data | Original cryptocurrency trades received from Kafka |
| Silver | Cleaned and structured data | One-minute OHLCV aggregations |
| Gold | Enriched analytical data | Technical indicators and anomaly alerts |

### Bronze Layer

- Stores raw cryptocurrency ticks.
- Preserves original market information.
- Provides the foundation for downstream processing.

### Silver Layer

- Cleans and structures incoming data.
- Computes one-minute OHLCV aggregations.
- Uses Apache Hudi Merge-on-Read (MoR).
- Supports incremental updates and late-arriving data.

### Gold Layer

- Stores calculated technical indicators.
- Contains market anomaly detection results.
- Provides analytical data for Grafana dashboards.

---

## 📂 Project Structure

```text
Real-Time-Crypto-Market-Analysis/
│
├── docker-compose.yml
├── README.md
│
├── producer/
│   ├── producer.py
│   └── requirements.txt
│
├── spark/
│   ├── bronze_job.py
│   ├── silver_job.py
│   ├── gold_job.py
│   ├── gold_schema.py
│   ├── train_kmeans.py
│   ├── anomaly_stream.py
│   ├── sync_grafana.py
│   ├── queries.sql
│   └── requirements.txt
│
├── airflow/
│   └── dags/
│       └── daily_maintenance.py
│
├── grafana/
│   ├── provisioning/
│   └── dashboards/
│
├── models/
│   └── kmeans_model/
│
├── tests/
│   ├── mock_producer.py
│   ├── read_hudi.py
│   └── test_hudi_storage.py
│
└── data/
    ├── bronze/
    ├── silver/
    └── gold/
```

---

## ⚙️ Prerequisites

Before running the project, make sure the following tools are installed:

- Docker and Docker Compose
- Python 3.10 or later
- Java 11 or 17
- Apache Spark 3.4 or later
- Compatible Apache Hudi bundle (`hudi-spark3.4-bundle`)
- Git

---

## 📥 Installation

### 1. Clone the repository

```bash
git clone https://github.com/aimane-acn/Real-Time-Crypto-Market-Analysis.git

cd Real-Time-Crypto-Market-Analysis
```

### 2. Start the infrastructure

Launch the containerized services.

```bash
docker compose up -d
```

Check the status of the containers:

```bash
docker compose ps
```

---

## 🚀 Quick Start

### 1. Create the Kafka topic

```bash
docker exec -it kafka kafka-topics.sh --create \
  --topic prix --partitions 4 --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### 2. Start the Binance producer

```bash
cd producer

pip install -r requirements.txt

python producer.py
```

### 3. Verify incoming Kafka messages

```bash
docker exec -it kafka kafka-console-consumer.sh \
  --topic prix --from-beginning \
  --bootstrap-server localhost:9092
```

### 4. Start the Bronze streaming job

```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  spark/bronze_job.py
```

### 5. Start the Silver streaming job

```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  spark/silver_job.py
```

### 6. Initialize the Gold schema

```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \
  spark/gold_schema.py
```

### 7. Run Hudi storage tests

```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \
  tests/test_hudi_storage.py
```

### 8. Optional: Create a Python virtual environment

From the project root directory:

```bash
python -m venv .venv
```

For Linux and macOS:

```bash
source .venv/bin/activate
```

For Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install the Spark development dependencies:

```bash
pip install -r spark/requirements.txt
```

### 9. Access the dashboards

| Service | URL |
|---|---|
| Grafana | http://localhost:3000 |
| Apache Airflow | http://localhost:8080 |

> Run long-running streaming jobs in separate terminals. Gold processing, anomaly detection, and Grafana synchronization must also be running for the complete analytical pipeline.

---

## 📡 Data Schema

Each cryptocurrency trade published to the Kafka topic `prix` follows the JSON structure below:

```json
{
  "symbol": "BTCUSDT",
  "price": 67250.12,
  "quantity": 0.0042,
  "event_time": "2026-11-25T10:15:03.412Z",
  "trade_id": 3849201123
}
```

| Field | Description |
|---|---|
| `symbol` | Cryptocurrency trading pair |
| `price` | Trade execution price |
| `quantity` | Traded cryptocurrency quantity |
| `event_time` | Original event timestamp |
| `trade_id` | Trade identifier |

---

## 🔄 Pipeline Components

### Part 1 — Data Ingestion

**Apache Kafka & Binance WebSocket**

- Connect to the Binance WebSocket streaming API.
- Subscribe to BTC, ETH, BNB, and SOL trade streams.
- Parse incoming messages into a standardized JSON schema.
- Publish messages to the Kafka topic `prix`.
- Use the cryptocurrency symbol as the Kafka message key.
- Automatically reconnect using a backoff strategy.
- Log connection and ingestion errors.

**WebSocket endpoint:**

```text
wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/bnbusdt@trade/solusdt@trade
```

**Deliverable:** A continuous stream of cryptocurrency market events in Apache Kafka.

### Part 2 — Lakehouse Storage

**Apache Hudi & Medallion Architecture**

- Store raw cryptocurrency ticks in the Bronze layer.
- Generate one-minute OHLCV aggregations in the Silver layer.
- Store analytical indicators and anomaly alerts in the Gold layer.

Silver layer configuration:

| Parameter | Value |
|---|---|
| Storage type | Merge-on-Read (MoR) |
| Record key | `symbol + minute` |
| Precombine field | `event_time` |
| Write operation | `upsert` |
| Inline compaction | Disabled |
| Compaction orchestration | Apache Airflow |

**Deliverable:** Bronze, Silver, and Gold Hudi tables accessible through Spark.

### Part 3 — Streaming Analytics & Machine Learning

**PySpark Structured Streaming**

The streaming engine uses event-time processing with the following configuration:

| Parameter | Value |
|---|---|
| Sliding window | 5 minutes |
| Slide interval | 1 minute |
| Watermark | 2 minutes |

The system computes several technical indicators:

- Simple Moving Average (SMA).
- Exponential Moving Average (EMA).
- Market volatility.
- Trading volume ratio.
- Relative cryptocurrency performance.

**Machine Learning — KMeans Anomaly Detection**

The anomaly detection model uses Spark MLlib KMeans with three main features:

- Price returns.
- Market volatility.
- Volume ratio.

The model is trained offline using historical cryptocurrency market data.

During streaming inference, observations whose distance from their assigned cluster centroid exceeds the 99th-percentile threshold are flagged as anomalies and stored in the alerts table.

**Spark SQL Analytics**

- Bitcoin and Ethereum correlation.
- Relative cryptocurrency performance.
- Cryptocurrency ranking by volatility.
- Market activity comparisons.

**Deliverable:** Technical indicators and anomaly detection results updated in near real time.

### Part 4 — Orchestration & Dashboard

**Apache Airflow**

The `daily_maintenance` DAG automates the daily maintenance workflow:

```mermaid
flowchart LR
    A[Hudi Silver Compaction] --> B[Data Quality Check]
    B --> C[Generate Daily Report]
    C --> D[Save or Send Report]
```

The workflow includes:

1. Triggering Apache Hudi compaction on the Silver layer.
2. Checking data quality, including missing minutes and duplicate records.
3. Generating a daily market report containing top movers, volatility, and anomaly counts.
4. Saving or distributing the generated report.

**Grafana**

Grafana provides interactive monitoring of cryptocurrency market activity through:

- Live cryptocurrency prices.
- SMA and EMA moving averages.
- Cumulative market performance.
- Market volatility.
- Trading volume.
- Detected market anomalies.
- Configurable alert rules.

The visualization layer can access analytical data through PostgreSQL, Trino, or Spark Thrift Server, depending on the configured data source.

**Deliverable:** An automated maintenance workflow and a real-time analytical dashboard with alerts.

---

## 📊 Technical Indicators

| Indicator | Description |
|---|---|
| SMA | Average market price over a defined period |
| EMA | Moving average assigning greater weight to recent prices |
| Volatility | Standard deviation of market returns |
| Volume Ratio | Comparison of trading volume with a reference volume |
| Cumulative Performance | Relative price evolution over a selected period |
| Anomaly Score | Distance between an observation and its KMeans cluster centroid |

---

## 🔍 End-to-End Data Traceability

A cryptocurrency tick can be tracked throughout the pipeline using the following checkpoints:

| Checkpoint | Source File | What to Inspect |
|---|---|---|
| Ingestion | [producer.py](producer/producer.py) | Symbol, price, and timestamp in the `prix` topic |
| Bronze Storage | [bronze_job.py](spark/bronze_job.py) | Original cryptocurrency ticks |
| Silver Storage | [silver_job.py](spark/silver_job.py) | Cleaned and aggregated market data |
| Gold Processing | [gold_job.py](spark/gold_job.py) | Completed event-time windows and indicators |
| Visualization | [sync_grafana.py](spark/sync_grafana.py) | Synchronization and dashboard time range |

For repeatable local tests, use:

- [Mock Producer](tests/mock_producer.py)
- [Hudi Reader](tests/read_hudi.py)
- [Hudi Storage Tests](tests/test_hudi_storage.py)

If Bronze contains recent records but Grafana displays no data, inspect watermark progression and window completion before restarting ingestion.

---

## 🔧 Configuration

| Environment Variable | Default Value | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `prix` | Kafka topic name |
| `SYMBOLS` | `btcusdt,ethusdt,bnbusdt,solusdt` | Monitored trading pairs |
| `LAKE_PATH` | `./data` | Root directory of the Lakehouse |
| `WATERMARK` | `2 minutes` | Late-arriving data tolerance |
| `WINDOW` | `5 minutes` | Streaming window duration |
| `SLIDE` | `1 minute` | Streaming window slide interval |

> Configuration values may differ between local execution and Docker containers.

---

## 🐛 Troubleshooting

| Issue | Recommended Solution |
|---|---|
| No messages in Kafka | Check producer logs and Binance WebSocket connectivity |
| Spark cannot find Hudi classes | Verify compatibility between Spark, Scala, and Hudi versions |
| Duplicate Silver records | Check the record key and precombine field |
| Grafana displays no data | Verify the data source, table names, synchronization, and time range |
| Empty Gold tables | Inspect streaming windows and watermark progression |
| Container startup failure | Inspect container status and Docker logs |

Useful Docker commands:

```bash
docker compose ps

docker compose logs -f

docker compose down
```

---

## 🤝 Team Organization

The project was divided into four complementary workstreams.

| Workstream | Responsibilities |
|---|---|
| Data Ingestion | Binance WebSocket integration and Kafka streaming |
| Lakehouse Storage | Apache Hudi and Medallion Architecture |
| Streaming Analytics & ML | PySpark, technical indicators, and KMeans |
| Orchestration & Visualization | Apache Airflow, Grafana, and alerting |

This organization enabled parallel development, collaborative integration, and end-to-end testing of the Big Data pipeline.

---

## 👥 Contributors

This project was developed collaboratively as part of the Master's program in Data Analytics and Artificial Intelligence (ADIA).

<table>
  <tr>
    <td align="center">
      <a href="https://github.com/aimane-acn">
        <img src="https://github.com/aimane-acn.png" width="100" alt="Aimane Achibane"/>
        <br />
        <sub><b>Aimane Achibane</b></sub>
      </a>
      <br />
      <sub>@aimane-acn</sub>
    </td>
    <td align="center">
      <a href="https://github.com/aitsmainabderrahim">
        <img src="https://github.com/aitsmainabderrahim.png" width="100" alt="Abderrahim Ait Smain"/>
        <br />
        <sub><b>Abderrahim Ait Smain</b></sub>
      </a>
      <br />
      <sub>@aitsmainabderrahim</sub>
    </td>
    <td align="center">
      <a href="https://github.com/Mouniraithammadi">
        <img src="https://github.com/Mouniraithammadi.png" width="100" alt="Mounir Ait Hammadi"/>
        <br />
        <sub><b>Mounir Ait Hammadi</b></sub>
      </a>
      <br />
      <sub>@Mouniraithammadi</sub>
    </td>
    <td align="center">
      <a href="https://github.com/charaf226">
        <img src="https://github.com/charaf226.png" width="100" alt="Charaf Eddine Bathahi"/>
        <br />
        <sub><b>Charaf Eddine Bathahi</b></sub>
      </a>
      <br />
      <sub>@charaf226</sub>
    </td>
  </tr>
</table>

[View all project contributions](https://github.com/aimane-acn/Real-Time-Crypto-Market-Analysis/graphs/contributors)

---

## 🎓 Academic Context

- **University:** Ibn Zohr University
- **Institution:** Faculty of Sciences, Agadir
- **Program:** Master's in Data Analytics and Artificial Intelligence (ADIA)
- **Module:** Big Data
- **Academic Year:** 2026–2027

---

## ⚠️ Disclaimer

This project was developed exclusively for academic, educational, and data analysis purposes.

It does not constitute financial or investment advice.

---

## 🏷️ Topics

[data-engineering](https://github.com/topics/data-engineering) ·
[big-data](https://github.com/topics/big-data) ·
[kafka](https://github.com/topics/kafka) ·
[pyspark](https://github.com/topics/pyspark) ·
[spark-structured-streaming](https://github.com/topics/spark-structured-streaming) ·
[apache-hudi](https://github.com/topics/apache-hudi) ·
[airflow](https://github.com/topics/airflow) ·
[grafana](https://github.com/topics/grafana) ·
[machine-learning](https://github.com/topics/machine-learning) ·
[docker](https://github.com/topics/docker) ·
[python](https://github.com/topics/python) ·
[binance](https://github.com/topics/binance)

---

<p align="center">
  Developed as part of an academic project in Big Data Engineering and Artificial Intelligence.
</p>
