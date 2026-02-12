# Phase IV – Streaming Data Processing (Kafka + Spark Structured Streaming)

## Overview

Phase IV focuses on **streaming data processing semantics** using **Apache Kafka** and **Spark Structured Streaming**.

The goal of this phase is to validate:

* streaming ingestion behavior
* parallel stream separation
* structured streaming processing logic
* delivery to multiple sinks (Kafka, HDFS, PostgreSQL)

Due to limitations of the Twitter API Free (Essential) tier, this phase emphasizes **streaming architecture and processing correctness**, rather than live ingestion from the external API.

---

## High-Level Architecture

```
NiFi (stream simulation)
 └── Kafka topics
     ├── DataStream
     ├── UserStream
     └── MediaStream
         └── Spark Structured Streaming
             ├── PostgreSQL
             ├── HDFS
             └── Kafka (processed topics)
```

---

## Streaming Ingestion (NiFi) (Task 1)

### Stream Design

pache NiFi is used to **simulate a streaming source**.

A Twitter API v2–compatible JSON message is generated and emitted at a controlled rate.  
Each message is split into logical entities and published to **three independent Kafka topics**:

- `DataStream` – tweet-level data  
- `UserStream` – TV network metadata  
- `MediaStream` – media type information  

Rate limiting is applied after each split to preserve streaming-like behavior.

---

### Design Note – Streaming Simulation

The task specification assumes real-time ingestion via the Twitter Streaming API.

However, with Twitter API Free (Essential) tier access:
- streaming endpoints are not available
- `InvokeHTTP` consistently returned empty or incomplete payloads
- reliable real-time ingestion could not be validated

To enable deterministic end-to-end testing of the streaming pipeline, **NiFi GenerateFlowFile** was used instead of `InvokeHTTP`.

This approach allows:
- controlled message emission,
- repeatable test scenarios,
- full validation of Kafka topics, Spark Structured Streaming jobs, HDFS sinks, and PostgreSQL outputs.

Although the data is synthetic, the **streaming semantics and architecture fully match a production streaming pipeline**.

---

### Example of Simulated Streaming Message

The following JSON structure represents a simulated Twitter API v2 message emitted via NiFi
using the `GenerateFlowFile` processor and published to Kafka topics. 

* A total of 35 distinct test messages in this format were generated using NiFi and published to Kafka topics to simulate a continuous streaming workload.

```json
{
  "data": [
    {
      "id": "t_001",
      "text": "Breaking news from ABC about Ukraine",
      "created_at": "2026-01-16T10:30:00Z",
      "author_id": "100"
    }
  ],
  "includes": {
    "users": [
      {
        "id": "100",
        "name": "ABC News",
        "username": "ABC",
        "created_at": "2010-01-01T00:00:00Z",
        "followers_count": 18750000
      }
    ],
    "media": [
      {
        "media_key": "m_001",
        "type": "photo"
      }
    ]
  },
  "meta": {
    "result_count": 1
  }
}
```

This structure mirrors the Twitter API v2 response format and allows:
- extraction of tweet-level data (data[]),
- separation of user/network metadata (includes.users[]),
- separation of media information (includes.media[]),
- deterministic splitting into Kafka topics:
  * DataStream
  * UserStream
  * MediaStream

---

## Spark Structured Streaming

Three independent Spark Structured Streaming jobs subscribe to corresponding Kafka topics:

* `DataStream`
* `UserStream`
* `MediaStream`

Each streaming job:

* defines an explicit schema
* parses JSON messages
* performs stream-specific transformations
* operates independently from other streams

Kafka topics were populated with synthetic messages matching the Twitter API v2 schema (see *Streaming Simulation* section).

---

## Streaming Outputs (Task 2)

Three Python scripts are created to subscribe to corresponding Kafka topics:
* datastream_processor.py
* mediastream_processor.py
* userstream_processor.py

### Kafka (Processed Streams)

Each streaming job publishes processed records to downstream Kafka topics, enabling further real-time consumption if required.

### HDFS

Streaming data is written to HDFS in append mode with checkpointing enabled to ensure fault tolerance.

### PostgreSQL

Streaming data is written to PostgreSQL using `foreachBatch`, enabling micro-batch inserts while preserving structured streaming semantics.

---

## Data Quality and Schema Enforcement

Strict schema enforcement is applied in all streaming jobs.

- Records missing required fields (e.g. `created_at`) are filtered out
- Explicit type casting is applied before writing to PostgreSQL
- Basic deduplication logic is used to prevent repeated user records

As a result:
- PostgreSQL contains only validated analytical data
- Kafka and HDFS may contain earlier experimental messages with reduced schemas
- downstream analytics rely exclusively on clean, validated records

---

## Fault Tolerance and Checkpointing

Spark Structured Streaming checkpoints are configured for:

- Kafka offsets
- processing state
- exactly-once semantics at sink level

This allows safe recovery in case of failure or job restart.

---

## Checkpoint Isolation Strategy

During development, new checkpoint locations and output paths (e.g. `_v2` suffixes) were intentionally introduced to:
- avoid reprocessing historical offsets
- prevent schema conflicts
- isolate experimental runs from validated data

Each sink (Kafka, HDFS, PostgreSQL) maintains an independent checkpoint to ensure isolation and fault tolerance.

---

## Test Data Strategy

During Phase IV development, Kafka topics already contained historical and experimental messages from earlier phases.

To ensure controlled validation:
- a single valid message structure was generated repeatedly,
- **35 distinct test messages** representing realistic news events were manually injected,
- all messages were published to the same Kafka topics.

The Spark Structured Streaming jobs were validated primarily against this controlled dataset, while historical messages were preserved to maintain environment integrity.

---

## Outcome

At the end of Phase IV:

* streaming ingestion behavior is fully validated
* Kafka topics receive structured streaming messages
* Spark Structured Streaming jobs process data continuously
* PostgreSQL and HDFS receive streaming outputs
* a clear separation between batch (Phase III) and streaming (Phase IV) processing is maintained

---

## Supporting Screenshots
Screenshots illustrating key steps and results for this phase are provided in the `screenshots/` directory as part of the project documentation.

* Note: The Kafka outputs presented in the screenshots (phase_iv_datastream_kafka_output.png, phase_iv_mediastream_kafka_output.png, phase_iv_userstream_kafka_output.png) contain previously generated test data used to validate the streaming pipeline.

---

EOF