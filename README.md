# 🌾 Smart Agriculture using Big Data: Mandi Arbitrage Engine

![Python](https://img.shields.io/badge/Python-3.x-blue.svg)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C.svg)
![Big Data](https://img.shields.io/badge/Big%20Data-Distributed%20Computing-brightgreen.svg)

## 📖 Overview
The **Mandi Arbitrage & Price Fluctuation Engine** is a distributed Big Data pipeline designed to solve the problem of agricultural information asymmetry. 

While traditional agricultural tech focuses on maximizing crop *yield*, this engine focuses on maximizing **net profit**. By ingesting hundreds of thousands of daily wholesale market records, the system calculates price gaps across different regional markets. It then applies a custom **Logistics Engine** to deduct estimated transportation costs, mathematically proving the absolute most profitable market for a farmer to sell their harvest.

## 🎯 The Problem
Farmers often sell their harvest at the closest local Mandi (market) out of convenience, missing out on massive localized price spikes in neighboring districts. However, simply chasing the highest gross price can result in a net loss due to the diesel and transportation costs required to get there. 

**Our Solution:** A PySpark engine that calculates the *True Net Profit* (Gross Price - Logistics Cost) to guide real-world agricultural routing.

## 🛠️ Tech Stack & Architecture
* **Core Engine:** Apache Spark (PySpark)
* **Language:** Python 3
* **Data Architecture:** Localized Data Lake (Distributed CSV ingestion)
* **Data Source:** Open Government Data Platform India / Agmarknet (Vidarbha Region Cotton Data)

## ✨ Key Features
1. **Distributed Ingestion:** Automatically reads and stitches together fragmented regional CSV datasets simultaneously.
2. **Data Standardization:** Cleans government schema variations and handles null values dynamically.
3. **The Logistics Engine:** Utilizes Spark's conditional logic (`when`, `otherwise`) to map highway distances between a farmer's home district and target markets, applying a dynamic transportation penalty per kilometer.
4. **Actionable Financial Intelligence:** Outputs a ranked list of the most profitable specific dates and markets based purely on net capital gain.

## 🚀 Installation & Setup (macOS)

### 1. Prerequisites
Since Apache Spark runs on the JVM, you must have **Java 17** installed.

```bash
# Install Java 17 via Homebrew
brew install openjdk@17

# Install Apache Spark
brew install apache-spark

# Install PySpark
pip3 install pyspark

mandi_arbitrage_project/
│
├── data/                  # Place all regional .csv datasets here
│   ├── Nagpur.csv
│   ├── Akola.csv
│   └── ...
│
├── src/
│   └── arbitrage_engine.py # Main PySpark Pipeline
│
└── README.md
