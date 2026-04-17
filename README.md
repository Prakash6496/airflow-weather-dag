# ✈️ Apache Airflow Weather ETL DAG

A production-style Apache Airflow DAG that orchestrates
a full weather ETL pipeline with 3 tasks.

## 🚀 Features
- Task 1: Fetch live weather from Open-Meteo API
- Task 2: Validate and clean data
- Task 3: Summarize — average temp, hottest city
- Scheduled to run daily
- Monitored via Airflow Web UI at localhost:8080

## 🛠️ Tech Stack
- Python 3.x
- Apache Airflow 3.x
- requests — API calls
- Open-Meteo API — free weather data

## ▶️ How to Run

### 1. Install Airflow (Ubuntu/WSL2)
pip install apache-airflow

### 2. Initialize database
airflow db migrate

### 3. Copy DAG to dags folder
cp weather_etl_dag.py ~/airflow/dags/

### 4. Start Airflow
airflow standalone

### 5. Open UI and trigger DAG
http://localhost:8080

## 📊 DAG Structure
fetch_weather → validate_and_log → summarize

## 🌆 Sample Output
Bengaluru: 25.1°C  | 💨 6.5 km/h
Mumbai:    29.8°C  | 💨 7.8 km/h
Delhi:     26.9°C  | 💨 2.3 km/h
Chennai:   28.0°C  | 💨 4.0 km/h
Hyderabad: 28.9°C  | 💨 1.8 km/h
Average temp: 27.7°C
Hottest city: Mumbai at 29.8°C

## 🔗 Data Source
Open-Meteo — Free weather API, no key required