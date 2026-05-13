# 🚀 Real-Time Crypto Analytics Pipeline

## 📌 Project Overview
This project is a fully functional, end-to-end data pipeline designed to ingest, process, and visualize cryptocurrency transactions from the Binance exchange in real-time. It demonstrates a robust Big Data architecture capable of handling live data streams with high throughput.

## 🏗 System Architecture
The pipeline is built using a modern Big Data tech stack:
1. **Data Ingestion:** A Python-based Producer connects to the **Binance WebSocket API**, capturing live BTC/USDT trade ticks.
2. **Message Broker:** Raw data is streamed directly into an **Apache Kafka** cluster.
3. **Stream Processing:** **Apache Spark (PySpark Structured Streaming)** consumes data from Kafka, performing real-time aggregations in 1-minute tumbling windows (calculating average price and total volume).
4. **Storage:** Processed micro-batches are persisted into a **PostgreSQL** database.
5. **Data Visualization:** An interactive **Streamlit** dashboard (using Plotly) queries the database to display live, updating price and volume charts.

## 🛠 Tech Stack
* **Language:** Python 3.11
* **Streaming:** Apache Kafka, Apache Zookeeper
* **Processing:** Apache Spark (PySpark)
* **Database:** PostgreSQL
* **Infrastructure:** Docker & Docker Compose
* **Frontend:** Streamlit, Plotly, Pandas

## 🏗️ Repository Structure
* `infrastructure/` - `docker-compose.yml` and environment configurations.
* `src/` - Modularized Python source code:
  * `producer.py` - Kafka Producer for Binance API ingestion.
  * `spark_processor.py` - PySpark streaming logic and DB persistence.
  * `app.py` - Streamlit dashboard for real-time visualization.
* `requirements.txt` - Project dependencies.

## 🚀 Quick Start (Local Deployment)

### 1. Spin up the Infrastructure (Docker)
Ensure Docker is running and execute:
```bash
docker-compose up -d

### 2. Install Dependencies
pip install -r requirements.txt

3. Run the Pipeline (In separate terminals)

Terminal 1 (Data Producer):
python src/producer.py

Terminal 2 (Spark Processing):
python src/spark_processor.py

Terminal 3 (Dashboard):
streamlit run src/app.py

Dashboard Preview
The dashboard provides live updates on market trends, allowing users to track volatility and volume spikes as they happen.