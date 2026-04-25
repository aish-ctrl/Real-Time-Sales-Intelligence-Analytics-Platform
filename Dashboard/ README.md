# 🚀 Real-Time Sales Intelligence & Analytics Platform

## 📌 Project Overview

This project implements a production-style **end-to-end data engineering pipeline** that processes real-time sales data and transforms it into actionable business insights through an interactive dashboard.

It simulates how modern data platforms operate in real-world companies by integrating streaming, processing, storage, transformation, and visualization layers.

---

## 🧠 Architecture

```id="arch1"
Python → Kafka → Spark → Storage → dbt → Airflow → Tableau
```

---

## ⚙️ Tech Stack

| Category        | Tools                               |
| --------------- | ----------------------------------- |
| Programming     | Python, SQL                         |
| Streaming       | Apache Kafka                        |
| Processing      | Apache Spark (Structured Streaming) |
| Orchestration   | Apache Airflow                      |
| Transformation  | dbt                                 |
| Storage         | AWS S3 / Redshift / RDS             |
| Visualization   | Tableau                             |
| DevOps          | Docker                              |
| Version Control | Git, GitHub                         |

---

## 🔄 Data Pipeline Workflow

### 1️⃣ Data Generation

* Simulated real-time sales events using Python
* Includes product, price, and timestamp data

---

### 2️⃣ Streaming Ingestion (Kafka)

* Kafka acts as the real-time data ingestion layer
* Events are pushed into Kafka topics

---

### 3️⃣ Stream Processing (Spark)

* Spark consumes data from Kafka
* Performs:

  * Data cleaning
  * Aggregation
  * Metric calculation

---

### 4️⃣ Storage Layer

* Processed data is stored in:

  * CSV files (local simulation)
  * AWS S3 / Redshift (production-ready setup)

---

### 5️⃣ Transformation Layer (dbt)

* Converts raw data into structured analytical models:

  * Sales summary
  * Product performance
  * Aggregated metrics

---

### 6️⃣ Orchestration (Airflow)

* Automates and schedules the pipeline
* Ensures correct execution order

---

### 7️⃣ Visualization (Tableau)

An interactive dashboard provides:

* 📊 Sales by Product
* 📈 Sales Trends Over Time
* 🥧 Product Contribution Analysis
* 📉 Sales Distribution
* 🔝 Top Performing Products

---
## 📂 Data Output

The streaming pipeline generates data continuously in micro-batches using Apache Spark Structured Streaming. As a result, the system produced over **2005 CSV files** in the output directory, each representing a processed batch of real-time events. These files collectively capture incremental sales data, including product details, pricing, and timestamps.

For downstream analysis and visualization, all generated files were programmatically merged into a single consolidated dataset (`final.csv`). This approach simulates real-world data lake behavior, where large-scale streaming systems store data in partitioned files before aggregation and consumption by analytics tools like Tableau.

## 📊 Dashboard Highlights

* **Total Sales KPI**
* **Average Price KPI**
* Product-wise performance insights
* Time-based trend analysis
* Interactive and user-friendly design

---

## 🐳 Setup Instructions

### 1. Start Kafka using Docker

```id="cmd1"
docker-compose up -d
```

---

### 2. Create Kafka Topic

```id="cmd2"
kafka-topics --create \
--topic sales-data \
--bootstrap-server localhost:9092 \
--partitions 1 \
--replication-factor 1
```

---

### 3. Run Producer (Generate Data)

```id="cmd3"
python producer.py
```

---

### 4. Run Spark Streaming Job

```id="cmd4"
spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
spark_stream.py
```

---

### 5. Generate Final Dataset

```id="cmd5"
echo "product,price,timestamp" > final.csv
cat output/part-*.csv >> final.csv
```

---

## 📁 Project Structure

```id="structure"
├── producer.py
├── spark_stream.py
├── docker-compose.yml
├── output/
├── checkpoint/
├── final.csv
└── dashboard.twb
```

---

## 📌 Key Features

* End-to-end data pipeline implementation
* Real-time streaming architecture
* Scalable and modular design
* Hands-on experience with industry tools
* Business-focused dashboard visualization

---

## 🚀 Future Enhancements

* Real-time alerting system (low stock / high demand)
* Cloud deployment (AWS / GCP)
* Integration with ML models for demand forecasting
* API layer for real-time data access

---

## 💡 Business Use Case

This system enables organizations to:

* Monitor sales performance in real time
* Identify top-selling products
* Analyze pricing trends
* Support data-driven decision-making

---

## 👩‍💻 Author

**Aishwarya B C**
Data Science Engineering 
3rd Year , DSCE

---
