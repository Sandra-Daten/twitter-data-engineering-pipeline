# Phase III – Batch Data Processing with PySpark

## Overview
Phase III focuses on batch inspection, transformation, and validation of data stored in HDFS using Apache Spark (PySpark).

The goal of this phase is to verify data availability, schema correctness, and feasibility of batch transformations defined in the project specification.

---

## High-Level Architecture

```
HDFS (Avro files)
 └── Spark batch job (cleanData.py)
     └── tweets_df
         └── PostgreSQL (tweets table)
```
---

## Input Data

- Source: **HDFS**
- Format: **Avro**

- Location:
```
hdfs://namenode:8020/phase_ii/raw
```

Each Avro file contains embedded schema and represents raw Twitter data collected during Phase II.

---

## Spark Batch Processing

### Spark Job
**Script:** `cleanData.py`
The Spark job performs schema inspection and tweet normalization.

## cleanData.py - Main Processing Steps

- SparkSession initialization
- Reading Avro data from HDFS
- Schema inspection and validation
- Filtering non-empty `data` arrays
- Exploding `data[]` into individual tweet records
- Creating normalized `tweets_df`
- Writing batch results to PostgreSQL 

### Not Implemented (Intentional)
- `users_df`
- `media_df`
- joins between tweets, users, and media

These datasets are not available in the batch input used in Phase III and are implemented once streaming and expanded API responses are enabled in Phase IV.

Due to Twitter API v2 Essential access limitations and the scope of the Phase II ingestion pipeline, only tweet-level data is available. User and media entities are not included in the API response and therefore are not modeled in Phase III. As a result, batch processing focuses exclusively on the normalized `tweets_df`.

---

## Running the Spark Job

```bash
/spark/bin/spark-submit \
  --packages org.apache.spark:spark-avro_2.12:3.0.1 \
  /opt/spark-apps/cleanData.py
```

---

## Outcome

Batch processing successfully read Avro data from HDFS and validated the schema.
Due to Twitter API v2 Essential access limitations only tweet-level data are collected and written to PostgreSQL during Phase III.

* Note: Legacy batch tables (users, media) remain from earlier batch normalization attempts and are not used in the final streaming architecture.

---

## Supporting Screenshots
Screenshots illustrating key steps and results for this phase are provided in the `screenshots/` directory as part of the project documentation.

---

EOF

