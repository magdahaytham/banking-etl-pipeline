# 🏦 Banking ETL Pipeline

End-to-end ETL pipeline for banking transactions using **HDFS, Spark, Airflow, and Snowflake**.

![Architecture](architecture.png)

---

## 📌 Project Overview

This project simulates a real-world banking data pipeline that:

1. Generates synthetic transaction data
2. Processes it through a Medallion architecture (Bronze → Gold)
3. Loads it into Snowflake for analytics
4. Automates the entire workflow with Airflow

---

## 🏗️ Architecture

<img width="899" height="728" alt="Screenshot 2026-05-11 102711" src="https://github.com/user-attachments/assets/0dd5a59c-c39c-40af-8850-2d9009d11149" />


### Pipeline Stages:

| Stage | Component                    | Description                                        |
| ----- | ---------------------------- | -------------------------------------------------- |
| **1** | Simulator                    | Generates random 100-row batches (OLTP simulation) |
| **2** | Extract (`e_extract.py`)     | Moves data from local to HDFS Bronze layer         |
| **3** | Transform (`t_transform.py`) | Cleans data & builds Star Schema in HDFS Gold      |
| **4** | Load (`l_load.py`)           | Loads Star Schema into Snowflake                   |
| **5** | Orchestration                | Airflow DAG runs daily at midnight                 |

---

## ⭐ Star Schema

<img width="899" height="728" alt="Screenshot 2026-05-11 102711" src="https://github.com/user-attachments/assets/93ed9940-fe01-4044-ac72-27fa037e2986" />


| Table                     | Rows   | Description                       |
| ------------------------- | ------ | --------------------------------- |
| **FACT_TRANSACTIONS**     | 50,000 | Core transaction metrics          |
| **DIM_ACCOUNTS**          | 495    | Unique customer accounts          |
| **DIM_LOCATIONS**         | 43     | Transaction locations             |
| **DIM_DATES**             | 1,821  | Date hierarchy (year, month, day) |
| **DIM_TRANSACTION_TYPES** | 2      | Credit / Debit                    |

---

## 🛠️ Tech Stack

| Technology    | Purpose                                    |
| ------------- | ------------------------------------------ |
| **HDFS**      | Distributed storage (Bronze & Gold layers) |
| **YARN**      | Resource management                        |
| **Spark**     | Data processing (Extract, Transform, Load) |
| **Airflow**   | Workflow orchestration (Daily ETL)         |
| **Snowflake** | Cloud Data Warehouse                       |
| **Power BI**  | Dashboard & Analytics                      |
| **Docker**    | Containerized environment                  |

---

## 📂 Project Structure

project/
├── dags/
│ └── etl_pipeline_dag.py # Airflow DAG
├── notebooks/
│ └── simulator.ipynb # Jupyter notebook - data generator
├── spark_jobs/
│ ├── e_extract.py # Extract: Local → HDFS Bronze
│ ├── t_transform.py # Transform: Bronze → Gold (Star Schema)
│ └── l_load.py # Load: Gold → Snowflake
├── data/
│ └── bank_transactions_data_2_augmented_clean_2.csv
├── docker-compose.yml
└── README.md

---

## 🚀 How to Run

### Prerequisites

- Docker & Docker Compose
- Python 3.11+
- Git

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/banking-etl-pipeline.git
cd banking-etl-pipeline
```
