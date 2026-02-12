# ============================================================
# PHASE IV – MEDIA STREAM PROCESSING
# Kafka topic: MediaStream
# ============================================================


# ------------------------------------------------------------
# BLOK 1 — Kreiranje SparkSession-a
# (pokretanje Spark streaming aplikacije)
# ------------------------------------------------------------

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PhaseIV-MediaStream") \
    .getOrCreate()

spark.conf.set("spark.sql.shuffle.partitions", "4")

spark.sparkContext.setLogLevel("WARN")


# ------------------------------------------------------------
# BLOK 2 — Čitanje podataka iz Kafka topika (MediaStream)
# (streaming input)
# ------------------------------------------------------------

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "MediaStream") \
    .option("startingOffsets", "earliest") \
    .load()


# ------------------------------------------------------------
# BLOK 3 — Definicija šeme za MediaStream poruke
# (struktura JSON-a koji dolazi iz Kafka-e)
# ------------------------------------------------------------

from pyspark.sql.types import StructType, StructField, StringType

media_schema = StructType([
    StructField("media_key", StringType()),
    StructField("type", StringType())
])


# ------------------------------------------------------------
# BLOK 4 — Parsiranje Kafka value kolone (JSON → kolone)
# (pretvaranje binary JSON-a u DataFrame sa kolonama)
# ------------------------------------------------------------

from pyspark.sql.functions import from_json, col

parsed_df = kafka_df \
    .selectExpr("CAST(value AS STRING) AS value") \
    .select(from_json(col("value"), media_schema).alias("data")) \
    .select("data.*")


# ------------------------------------------------------------
# BLOK 5 — Cleaning i deduplikacija Media podataka
# (osnovno čišćenje podataka)
# ------------------------------------------------------------

clean_df = parsed_df \
    .dropna(subset=["media_key"]) \
    .dropDuplicates(["media_key"])


# ------------------------------------------------------------
# BLOK 6 — Upis očišćenih podataka u HDFS
# (trajna pohrana podataka)
# ------------------------------------------------------------

clean_df.writeStream \
    .format("json") \
    .outputMode("append") \
    .option("path", "hdfs://namenode:8020/phase_iv/mediastream_v2") \
    .option("checkpointLocation", "/tmp/phase_iv/mediastream_hdfs_v2") \
    .start()


# ------------------------------------------------------------
# BLOK 7 — Upis u PostgreSQL pomoću foreachBatch
# (relaciona baza – dimenziona tabela media)
# ------------------------------------------------------------

def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/twitter-db") \
        .option("dbtable", "media_stream") \
        .option("user", "twitter_user") \
        .option("password", "twitter_pass") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

clean_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/phase_iv/mediastream_postgres") \
    .start()


# ------------------------------------------------------------
# BLOK 8 — Upis očišćenih podataka nazad u Kafka
# (processed topic)
# ------------------------------------------------------------

from pyspark.sql.functions import to_json, struct

clean_df \
    .selectExpr(
        "CAST(media_key AS STRING) AS key",
        "to_json(struct(*)) AS value"
    ) \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "MediaStreamProcessed") \
    .option("checkpointLocation", "/tmp/phase_iv/mediastream_kafka") \
    .outputMode("append") \
    .start()


# ------------------------------------------------------------
# BLOK 9 — Održavanje Spark streaming aplikacije u radu
# ------------------------------------------------------------

spark.streams.awaitAnyTermination()
