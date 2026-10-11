# Real-Time Crypto Analytics Pipeline

## Project Overview
A fully functional, end-to-end data engineering pipeline designed to ingest, process, and visualize high-throughput cryptocurrency transactions from the Binance WebSocket API in real-time. This project demonstrates a production-ready stream processing architecture, focusing on low-latency data ingestion, stateful window aggregations, and resilient micro-batching.

## System Architecture
![Architecture_preview](architecture.png)

The pipeline utilizes a modern Big Data ecosystem to ensure scalability and data integrity:
* **Data Ingestion:** A robust Python Producer maintains a persistent connection to the Binance WebSocket, capturing live BTC/USDT tick data.
* **Message Broker:** Raw events are streamed directly into an Apache Kafka cluster, decoupling ingestion from processing and acting as a fault-tolerant buffer.
* **Stream Processing:** Apache Spark (PySpark Structured Streaming) consumes the Kafka topics, performing stateful aggregations (calculating average price and total volume) using 1-minute tumbling windows.
* **Persistence:** Aggregated micro-batches are securely written to a PostgreSQL relational database for fast analytical querying.
* **Visualization:** An interactive Streamlit dashboard (powered by Plotly) continuously polls the database, providing real-time monitoring of market volatility.

## Fault Tolerance & Engineering Choices
* **Resilient Ingestion:** The producer includes automated reconnect logic to handle unexpected WebSocket drops or API rate limits.
* **Exactly-Once Semantics (EOS):** Spark Structured Streaming utilizes checkpointing to ensure data consistency and prevent message loss or duplication during cluster restarts.
* **Containerization:** The entire infrastructure (Kafka, Zookeeper, Spark environment, DB) is isolated and orchestrated via Docker Compose, guaranteeing zero-configuration replication on any machine.

## Tech Stack
* **Languages & Core:** Python 3.11, SQL
* **Streaming & Processing:** Apache Kafka, Apache Zookeeper, Apache Spark (PySpark)
* **Storage:** PostgreSQL
* **DevOps & Infra:** Docker, Docker Compose, Git
* **Frontend:** Streamlit, Plotly, Pandas

## Repository Structure
- `infrastructure/` - `docker-compose.yml` and environment configurations.
- `src/` 
  - `producer.py` - WebSocket client and Kafka producer logic.
  - `spark_processor.py` - PySpark Structured Streaming logic, windowing, and DB sink.
  - `app.py` - Streamlit interactive dashboard.
- `requirements.txt` - Project dependencies.

## Quick Start (Local Deployment)

**1. Spin up the Infrastructure**
Start the Kafka cluster and PostgreSQL database via Docker:
```bash
docker-compose up -d
```

**2. Install Dependencies**
```bash
pip install -r requirements.txt
```

**3. Run the Pipeline**
Launch the components in separate terminal instances:

*Terminal 1 (Start the Data Producer):*
```bash
python src/producer.py
```
*Terminal 2 (Start Stream Processing):*
```bash
python src/spark_processor.py
```
*Terminal 3 (Launch the Dashboard):*
```bash
streamlit run src/app.py
```

## Dashboard Preview
![Live Streamlit Dashboard](dashboard_preview.png)