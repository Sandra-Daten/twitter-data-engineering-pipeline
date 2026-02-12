# ============================================================
# PHASE IV – DATA STREAM PROCESSING
# Kafka topic: DataStream
# ============================================================


# ------------------------------------------------------------
# BLOK 1 — Kreiranje SparkSession-a
# (pokretanje Spark streaming aplikacije)
# ------------------------------------------------------------

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PhaseIV-DataStream") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# ------------------------------------------------------------
# BLOK 2 — Čitanje podataka iz Kafka topika (DataStream)
# (streaming input)
# ------------------------------------------------------------

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "DataStream") \
    .option("startingOffsets", "earliest") \
    .load()


# ------------------------------------------------------------
# BLOK 3 — Definicija šeme za DataStream poruke
# (struktura JSON-a koji dolazi iz Kafka-e)
# ------------------------------------------------------------

from pyspark.sql.types import StructType, StructField, StringType

data_schema = StructType([
    StructField("id", StringType()),
    StructField("text", StringType()),
    StructField("created_at", StringType()),
    StructField("author_id", StringType())
])


# ------------------------------------------------------------
# BLOK 4 — Parsiranje Kafka value kolone (JSON → kolone)
# (pretvaranje binary JSON-a u DataFrame sa kolonama)
# ------------------------------------------------------------

from pyspark.sql.functions import from_json, col

parsed_df = kafka_df \
    .selectExpr("CAST(value AS STRING) AS value") \
    .select(from_json(col("value"), data_schema).alias("data")) \
    .select("data.*")


# ------------------------------------------------------------
# BLOK 5 — Cleaning, normalizacija i deduplikacija tweet podataka
# (osnovno čišćenje podataka)
# ------------------------------------------------------------

from pyspark.sql.functions import trim

clean_df = parsed_df \
    .dropna(subset=["id"]) \
    .withColumn("text", trim(col("text"))) \
    .filter(col("text") != "") 
    # .dropDuplicates(["id"])


# ------------------------------------------------------------
# BLOK 6 — Upis očišćenih podataka u HDFS
# (trajna pohrana podataka)
# ------------------------------------------------------------

clean_df.writeStream \
    .format("json") \
    .outputMode("append") \
    .option("path", "hdfs://namenode:8020/phase_iv/datastream_v2") \
    .option("checkpointLocation", "/tmp/phase_iv/datastream_hdfs_v2") \
    .start()


# ------------------------------------------------------------
# BLOK 7 — Upis u PostgreSQL pomoću foreachBatch
# (fakt tabela – tweets)
# ------------------------------------------------------------

def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/twitter-db") \
        .option("dbtable", "tweets_stream") \
        .option("user", "twitter_user") \
        .option("password", "twitter_pass") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

clean_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/phase_iv/datastream_postgres") \
    .start()


# ------------------------------------------------------------
# BLOK 8 — Upis očišćenih podataka nazad u Kafka
# (processed topic)
# ------------------------------------------------------------

from pyspark.sql.functions import to_json, struct

clean_df \
    .selectExpr(
        "CAST(id AS STRING) AS key",
        "to_json(struct(*)) AS value"
    ) \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "DataStreamProcessed") \
    .option("checkpointLocation", "/tmp/phase_iv/datastream_kafka") \
    .outputMode("append") \
    .start()


# ------------------------------------------------------------
# BLOK 9 — Održavanje Spark streaming aplikacije u radu
# ------------------------------------------------------------

spark.streams.awaitAnyTermination()
