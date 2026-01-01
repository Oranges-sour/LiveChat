import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    from_json,
    from_unixtime,
    regexp_replace,
    to_timestamp,
    window,
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

spark = SparkSession.builder.appName("kafka-hello-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [stream_job_1] %(message)s",
)
logger = logging.getLogger("stream_job_1")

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
    .option("subscribe", "twitchchat_events")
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
)

event_time_clean = regexp_replace(col("event_time"), "Z$", "+00:00")
event_time_ms_trim = regexp_replace(
    event_time_clean, r"(\.\d{3})\d+([+-].*)$", r"\1\2"
)
event_ts = coalesce(
    to_timestamp(event_time_ms_trim, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
    to_timestamp(event_time_clean, "yyyy-MM-dd'T'HH:mm:ssXXX"),
    to_timestamp(from_unixtime((col("event_time").cast(LongType()) / 1000))),
)

windowed = (
    parsed.withColumn("event_ts", event_ts)
    .filter(col("event_ts").isNotNull() & col("room_id").isNotNull())
    .withWatermark("event_ts", "20 minutes")
    .groupBy(window(col("event_ts"), "10 minutes"), col("room_id"))
    .count()
    .withColumnRenamed("count", "msg_cnt_10m")
)


def write_to_mysql(batch_df, _):
    logger.info("foreachBatch start")
    if batch_df.rdd.isEmpty():
        logger.info("foreachBatch empty batch")
        return
    batch_cnt = batch_df.count()
    logger.info("foreachBatch rows=%d", batch_cnt)
    (
        batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("room_id"),
            col("msg_cnt_10m"),
        )
        .write.format("jdbc")
        .mode("append")
        .option(
            "url",
            "jdbc:mysql://{host}:{port}/{db}?useSSL=false&serverTimezone=UTC&characterEncoding=utf8".format(
                host=os.getenv("MYSQL_HOST", "host.docker.internal"),
                port=os.getenv("MYSQL_PORT", "3306"),
                db=os.getenv("MYSQL_DB", "twitch_dashboard"),
            ),
        )
        .option("dbtable", os.getenv("MYSQL_TABLE", "room_msg_cnt_10m"))
        .option("user", os.getenv("MYSQL_USER", "root"))
        .option("password", os.getenv("MYSQL_PASSWORD", ""))
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .save()
    )
    logger.info("foreachBatch write done")


q = (
    windowed.writeStream.foreachBatch(write_to_mysql)
    .outputMode("append")
    .option(
        "checkpointLocation",
        os.getenv("CHECKPOINT_LOCATION", "/tmp/spark_room_msg_cnt_10m_chk"),
    )
    .start()
)

q.awaitTermination()
