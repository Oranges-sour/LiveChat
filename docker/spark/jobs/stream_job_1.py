from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, length
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder.appName("kafka-hello-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("room_id", StringType(), True),
        StructField("producer_id", IntegerType(), True),
        StructField("text", StringType(), True),
    ]
)

kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "twitch_chat_raw")
    .option("startingOffsets", "latest")
    .load()
)

parsed = (
    kafka_df.select(
        col("key").cast("string").alias("k"),
        col("partition").alias("p"),
        col("offset").alias("o"),
        from_json(col("value").cast("string"), schema).alias("j"),
    )
    .select("k", "p", "o", "j.*")
    .withColumn("text_len", length(col("text")))
)


q = (
    parsed.writeStream.format("console")
    .option("truncate", "false")
    .outputMode("append")
    .start()
)

q.awaitTermination()
