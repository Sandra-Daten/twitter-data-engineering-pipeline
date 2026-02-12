# Data Engineering Project – Collecting and Analysing Twitter Data

This file provides an overview of the project goals, architectural logic, and execution roadmap.
Detailed documentation for each phase of the project is maintained in separate phase-specific README files:

* phase_i/README.md
* phase_ii/README.md
* phase_iii/README.md
* phase_iv/README.md
* phase_v/README.md

## Overview

This project implements an end-to-end **data engineering pipeline** for collecting, processing, and visualizing Twitter data using **batch** and **streaming** architectures.

The system covers the full data lifecycle:
API access → ingestion → processing → storage → visualization.

---

## Architecture Summary

- **Environment:** Docker & Docker Compose
- **Ingestion:** Apache NiFi  
- **Streaming:** Apache Kafka  
- **Processing:**  
  - Batch – Apache Spark (PySpark)  
  - Streaming – Spark Structured Streaming  
- **Storage:** HDFS, PostgreSQL 
- **Visualization:** Metabase  
- **JDBC Driver:** PostgreSQL JDBC Driver 42.3.9 (used for Spark → PostgreSQL sink via JDBC)  

Batch and streaming pipelines are clearly separated while sharing common ingestion and storage layers.

---

## Project Phases

The project is structured into five independent phases:

1. **Phase I – Twitter API Access**  
   Authentication and API validation.

2. **Phase II – Data Collection**  
   NiFi-based ingestion, Avro conversion, HDFS and Kafka fan-out.

3. **Phase III – Batch Processing**  
   PySpark batch jobs reading from HDFS and writing to PostgreSQL.

4. **Phase IV – Streaming Processing**  
   Kafka + Spark Structured Streaming with simulated data to validate real-time pipelines.

5. **Phase V – Data Visualization**  
   Batch and streaming dashboards built in Metabase using SQL views.

Each phase is documented in its own README file.

---

## Dashboards

Two dashboards are implemented in Metabase:

### Batch Dashboard
- Tweets per day  
- Top 10 used words  
- Biden vs Trump mentions  

### Streaming Dashboard
- Tweets per day  
- Tweets per day per TV network  
- Tweets about Ukraine per TV network  
- Media type distribution (photo / video / gif) per network  

---

## Data Limitations

Due to **Twitter API free tier restrictions** and **simulated streaming data**, not all engagement metrics were available.

Specifically:
- Batch data contains only tweet-level information.
- Streaming data does not include retweet, reply, like, or quote counts.
- Media records are not directly linked to individual tweets.

These limitations are explicitly documented and reflected in the dashboard design.

---

EOF
