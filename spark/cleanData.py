from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, size

HDFS_INPUT = "hdfs://namenode:8020/phase_ii/raw"

def main():
    spark = (
        SparkSession.builder
        .appName("PhaseIII-B-TwitterBatchClean")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("\n========== READ RAW AVRO ==========")
    raw_df = spark.read.format("avro").load(HDFS_INPUT)

    print("\n========== RAW SCHEMA ==========")
    raw_df.printSchema()

    print("\n========== READ DATA SIZE ==========")
    from pyspark.sql.functions import expr

    raw_df.selectExpr("size(data) as data_size") \
        .groupBy("data_size") \
        .count() \
        .show()

    print("\n========== COUNTS: RAW ==========")
    raw_count = raw_df.count()
    print(f"raw_df.count() = {raw_count}")

    raw_nonempty_df = (
        raw_df
        .where(col("data").isNotNull())
        .where(size(col("data")) > 0)
    )

    print("\n========== COUNTS: RAW NON-EMPTY ==========")
    print(f"raw_nonempty_df.count() = {raw_nonempty_df.count()}")

    print("\n========== CREATE TWEETS DF ==========")
    tweets_df = (
        raw_nonempty_df
        .select(explode(col("data")).alias("tweet"))
        .select(
            col("tweet.id").alias("tweet_id"),
            col("tweet.text").alias("text"),
            col("tweet.created_at").alias("created_at")
        )
        .where(col("tweet_id").isNotNull())
    )

    print("\n========== TWEETS SCHEMA ==========")
    tweets_df.printSchema()

    print("\n========== COUNTS: TWEETS ==========")
    print(f"tweets_df.count() = {tweets_df.count()}")

    print("\n========== SAMPLE TWEETS ==========")
    tweets_df.show(10, truncate=False)

    print("\n========== WRITE TWEETS TO POSTGRES ==========")

    tweets_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/twitter-db") \
        .option("dbtable", "tweets") \
        .option("user", "twitter_user") \
        .option("password", "twitter_pass") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()


    print("✅ Tweets successfully written to Postgres")


    spark.stop()

if __name__ == "__main__":
    main()
