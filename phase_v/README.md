## Phase V – Presenting the Data (Metabase)

# Overview

Phase V focuses on **data presentation and analytical visualization** using **Metabase**.

The goal of this phase is to create clear and interpretable **batch and streaming dashboards** based on data previously collected and processed in earlier phases of the project.

This phase does not introduce new ingestion or transformation logic. Instead, it relies on curated tables and views stored in **PostgreSQL**, exposing insights through interactive dashboards.

Due to limitations of the Twitter API free tier and the use of partially simulated streaming data, not all metrics defined in the task specification were available. These limitations are explicitly documented and reflected in dashboard design.

---

# Data Sources

Metabase is connected to a PostgreSQL database containing the following datasets:

# Batch tables

- `tweets`
  Batch-processed tweet data collected via NiFi and processed using Spark batch jobs (Phase III).

# Streaming tables

- `tweets_stream`
  Simulated streaming tweets processed via Kafka and Spark Structured Streaming.

- `users_stream`
Dimension table containing TV network metadata (ABC, CNN, FOX, NBC, CBS).

- `media_stream`
Streaming media records containing media type information (photo, video, gif).

All dashboards are built on top of SQL views defined in PostgreSQL, which encapsulate aggregation and filtering logic.

---

## Dashboards in Metabase

Two dashboards were created in a personal Metabase collection:

### Batch Dashboard 

The batch dashboard provides content-level insights derived from historical tweet data:

- **Tweets per day**  
  Daily tweet volume based on batch ingestion.

- **Top 10 used words**  
  Most frequently occurring meaningful words in tweet text.

- **Biden vs Trump mentions**  
  Comparison of how often major political figures are mentioned in batch tweets.

* Note: Batch visualizations are limited to tweet text and timestamps, as user and media data were not available during batch ingestion.


### Streaming Dashboard 

The streaming dashboard focuses on near-real-time analytics derived from simulated streaming data:

- **Tweets per day**  
  Overall daily tweet volume from streaming data.

- **Tweets per day per TV network**  
  Distribution of tweet activity across networks on specific days.

- **Tweets about Ukraine per TV network**  
  Topic-based analysis showing network coverage of Ukraine-related news.

- **Photo / video / gif count per TV network**  
  Distribution of media types per network.

---

## Data Limitations

### Batch data limitations
- Only tweet-level data was available in batch ingestion
- User and media entities were not included in batch API responses
- Batch analytics are therefore limited to text- and time-based insights

# Streaming data limitations

### Streaming data limitations
- Streaming data is **simulated**, due to Twitter API Free tier restrictions
- Tweets, users, and media were sent as separate messages
- There is no direct relational link between tweets and media records
- Engagement metrics (retweets, replies, likes, quotes) are not present in streaming messages

For media analysis, stream-level media records are replicated per network for visualization purposes. This approach is explicitly documented to ensure transparency.

* Note: A CROSS JOIN was intentionally used to associate media records with TV networks, as no natural join key was available in the dataset.

# Unsupported Requirement

The following requirement could not be implemented:

- **Sum of retweet, reply, like and quote per network**

* Reason:
Engagement metrics are not included in the available batch or streaming datasets due to Twitter API access limitations and simulated input data.

This limitation is caused by input data constraints, not by processing or visualization logic.

## Outcome

Phase V successfully demonstrates:

- separation between batch and streaming analytics,
- practical use of Metabase dashboards,
- transparent handling of incomplete datasets,
- realistic analytical insights derived from available data

---

## Supporting Screenshots
Screenshots illustrating key steps and results for this phase are provided in the `screenshots/` directory as part of the project documentation.

---

EOF

