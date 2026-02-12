# ============================================================
# PHASE IV – USER STREAM PROCESSING
# Kafka topic: UserStream
# ============================================================


# ------------------------------------------------------------
# BLOK 1 — Kreiranje SparkSession-a
# (pokretanje Spark streaming aplikacije)
# ------------------------------------------------------------

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PhaseIV-UserStream") \
    .getOrCreate()

spark.conf.set("spark.sql.shuffle.partitions", "4")

spark.sparkContext.setLogLevel("WARN")


# ------------------------------------------------------------
# BLOK 2 — Čitanje podataka iz Kafka topika (UserStream)
# (streaming input)
# ------------------------------------------------------------

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "UserStream") \
    .option("startingOffsets", "earliest") \
    .load()


# ------------------------------------------------------------
# BLOK 3 — Definicija šeme za UserStream poruke
# (struktura JSON-a koji dolazi iz Kafka-e)
# ------------------------------------------------------------

from pyspark.sql.types import StructType, StructField, StringType, LongType

user_schema = StructType([
    StructField("id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("username", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("followers_count", LongType(), True)
])


# ------------------------------------------------------------
# BLOK 4 — Parsiranje Kafka value kolone (JSON → kolone)
# (pretvaranje binary JSON-a u DataFrame sa kolonama)
# ------------------------------------------------------------

from pyspark.sql.functions import from_json, col

parsed_df = kafka_df \
    .selectExpr("CAST(value AS STRING) AS value") \
    .select(from_json(col("value"), user_schema).alias("data")) \
    .select("data.*")

parsed_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .start()


# # ------------------------------------------------------------
# # BLOK 5 — Cleaning i deduplikacija User podataka
# # (osnovno čišćenje podataka)
# # ------------------------------------------------------------

# # clean_df = parsed_df \
# #     .dropna(subset=["id"]) \
# #     .dropDuplicates(["id"])

# clean_df = parsed_df \
#     .dropna(subset=["id", "created_at", "followers_count"]) \
#     .dropDuplicates(["id"])


# ------------------------------------------------------------
# BLOK 5 — FILTER + CLEAN
# (odbacujemo sve poruke bez created_at)
# ------------------------------------------------------------

clean_df = parsed_df \
    .filter(col("created_at").isNotNull()) \
    .dropDuplicates(["id"])


#  Moraš eksplicitno konvertovati created_at u timestamp pre upisa u Postgres.

from pyspark.sql.functions import to_timestamp

clean_df = clean_df.withColumn(
    "created_at",
    to_timestamp("created_at")
)


# ------------------------------------------------------------
# BLOK 6 — Upis očišćenih podataka u HDFS
# (trajna pohrana podataka)
# ------------------------------------------------------------

clean_df.writeStream \
    .format("json") \
    .outputMode("append") \
    .option("path", "hdfs://namenode:8020/phase_iv/userstream_v2") \
    .option("checkpointLocation", "/tmp/phase_iv/userstream_hdfs_v2") \
    .start()


# ------------------------------------------------------------
# BLOK 7 — Upis u PostgreSQL pomoću foreachBatch
# (relaciona baza – dimenziona tabela users)
# ------------------------------------------------------------

def write_to_postgres(batch_df, batch_id):
    print("=== ENTERED write_to_postgres ===")
    print(f"Batch ID: {batch_id}")
    print(f"Batch count: {batch_df.count()}")

    batch_df.show(truncate=False)

    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/twitter-db") \
        .option("dbtable", "users_stream") \
        .option("user", "twitter_user") \
        .option("password", "twitter_pass") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

clean_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/phase_iv/userstream_postgres") \
    .trigger(processingTime="10 seconds") \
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
    .option("topic", "UserStreamProcessed") \
    .option("checkpointLocation", "/tmp/phase_iv/userstream_kafka") \
    .outputMode("append") \
    .start()


# ------------------------------------------------------------
# BLOK 9 — Održavanje Spark streaming aplikacije u radu
# ------------------------------------------------------------

spark.streams.awaitAnyTermination()
