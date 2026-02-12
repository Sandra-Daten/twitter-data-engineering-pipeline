# Phase II – Data Collection and Ingestion with Apache NiFi

## Overview
Phase II implements a **data ingestion pipeline using Apache NiFi** for collecting Twitter data and distributing it to batch storage, while Kafka is introduced as an architectural component rather than a true streaming system in this phase.

The pipeline ingests tweets from selected Twitter accounts, performs schema-based transformation and batching, and delivers the processed data to **HDFS** and **Kafka**. This phase represents the completion of ingestion and preprocessing, enabling downstream batch analytics.

## Docker Infrastructure (Task 1)

Phase II is executed within a local Docker Compose–based Data Engineering environment, provided as part of the task specification.

The environment includes the following components:

- **Apache NiFi** – data ingestion and flow orchestration
- **HDFS** (1 NameNode, 2 DataNodes) – batch data storage
- **Kafka + Zookeeper** – messaging backbone (introduced in this phase as an architectural component)
- **Spark (Master + Worker)** – batch and streaming data processing (used in later phases)
- **PostgreSQL** – analytical relational database
- **Metabase** – data visualization (used in Phase V)
- **Hue** – HDFS exploration and inspection

All services are orchestrated using **Docker Compose** and connected via a shared Docker network.
This infrastructure serves as the execution environment for the NiFi ingestion pipeline
implemented in Phase II.


---

## High-Level Data Flow (Task 2)

→ GenerateFlowFile
→ InvokeHTTP
(!) EvaluateJsonPath - explained in Pagination Handling section
(!) RouteOnAttribute - explained in Pagination Handling section
→ UpdateAttribute
→ ConvertRecord
→ MergeContent
→ UpdateAttribute
→ PutHDFS
→ PublishKafka_2.0

---

## Processor Roles

### GenerateFlowFile
**Role:** Source  
Triggers the pipeline execution at a fixed interval by generating an initial FlowFile.

### InvokeHTTP
**Role:** Data acquisition (REST API)
InvokeHTTP is used to request data from the Twitter API v2 **Recent Search** endpoint.

Due to Twitter API Essential tier limitations, data retrieval is restricted to recent tweets only and does not support real-time streaming.

---

## Pagination Handling (Design Adjustment)
The original task specification includes pagination logic using the next_token attribute, typically implemented with EvaluateJsonPath and RouteOnAttribute processors.

In practice, under Twitter API Essential tier limitations, pagination resulted in:

- empty API responses,
- overwritten batch files,
- inconsistent downstream results.

To ensure stable and deterministic batch ingestion, pagination was intentionally disabled.
As a result, EvaluateJsonPath and RouteOnAttribute processors were removed from the final pipeline.
Each InvokeHTTP response is processed independently and stored downstream.

---

### UpdateAttribute
**Role:** Metadata enrichment  
Adds and updates FlowFile attributes required for schema handling and downstream processing.

### ConvertRecord
**Role:** Format conversion  
Converts JSON records into **Avro** format using an inferred schema, ensuring consistent, schema-based data.

### MergeContent
**Role:** Batching  
Aggregates multiple Avro FlowFiles into larger batches based on size and count thresholds, optimizing downstream storage and transfer.

### UpdateAttribute (final)
**Role:** Final preparation  
Generates unique, timestamp-based filenames for merged FlowFiles.

## Sink Processors

### PutHDFS
Writes merged Avro files to **HDFS**, serving as the batch storage layer for Phase III processing.

---

### PublishKafka_2.0
Publishes the same processed data to a **Kafka topic**.

In Phase II, Kafka is used as:
- a distribution and buffering layer,
- preparation for downstream processing.

Real-time streaming semantics are introduced explicitly in Phase IV.

---

## Data Distribution Pattern

The pipeline implements a **fan-out pattern**, where a single ingestion flow feeds multiple downstream systems:

- **HDFS** → batch analytics and historical storage  
- **Kafka** → an architectural component rather than a true streaming source in this phase  

This design reflects a common production-grade data engineering architecture.

---

## Outcome

At the end of Phase II:
- Twitter data is reliably ingested and validated
- Data is stored in HDFS in Avro format for batch processing
- Data is published to Kafka as part of the overall pipeline architecture, while real-time streaming pipelines are implemented explicitly in Phase IV.

---

## Supporting Screenshots
Screenshots illustrating key steps and results for this phase are provided in the `screenshots/` directory as part of the project documentation.

---

EOF
