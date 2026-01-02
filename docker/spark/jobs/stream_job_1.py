import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    from_json,
    from_unixtime,
    regexp_replace,
    sum as spark_sum,
    to_timestamp,
    when,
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
        StructField("event_time", LongType(), True),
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

parsed = kafka_df.select(
    col("key").cast("string").alias("k"),
    col("partition").alias("p"),
    col("offset").alias("o"),
    from_json(col("value").cast("string"), schema).alias("j"),
).select("k", "p", "o", "j.*")

event_ts = to_timestamp(from_unixtime(col("event_time") / 1000))

parsed_with_event = parsed.withColumn("event_ts", event_ts)

def log_batch_stats(batch_df, batch_id):
    stats = (
        batch_df.select(
            spark_sum(when(col("event_ts").isNull(), 1).otherwise(0)).alias("event_ts_null"),
            spark_sum(when(col("room_id").isNull(), 1).otherwise(0)).alias("room_id_null"),
        )
        .collect()
    )
    total = batch_df.count()
    event_ts_null = stats[0]["event_ts_null"] if stats else 0
    room_id_null = stats[0]["room_id_null"] if stats else 0
    event_ts_null = int(event_ts_null or 0)
    room_id_null = int(room_id_null or 0)
    logger.info(
        "batch_id=%s total=%d event_ts_null=%d room_id_null=%d",
        batch_id,
        total,
        event_ts_null,
        room_id_null,
    )

windowed = (
    parsed_with_event
    .filter(col("event_ts").isNotNull() & col("room_id").isNotNull())
    .withWatermark("event_ts", os.getenv("WATERMARK_DELAY", "10 seconds"))
    .groupBy(window(col("event_ts"), "1 minutes"), col("room_id"))
    .count()
    .withColumnRenamed("count", "msg_cnt_10m")
)


def write_to_mysql(batch_df, _):
    logger.info("foreachBatch start")
    batch_cnt = batch_df.count()
    if batch_cnt == 0:
        logger.info("foreachBatch empty batch")
        return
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
        .option("user", os.getenv("MYSQL_USER", "dashboard"))
        .option("password", os.getenv("MYSQL_PASSWORD", "123456!"))
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .save()
    )
    logger.info("foreachBatch write done")


q = (
    windowed.writeStream.foreachBatch(write_to_mysql)
    # Use append so each window is written once when watermark closes it.
    .outputMode("append")
    .trigger(processingTime=os.getenv("TRIGGER_INTERVAL", "2 seconds"))
    .option(
        "checkpointLocation",
        os.getenv("CHECKPOINT_LOCATION", "/tmp/spark_room_msg_cnt_10m_chk"),
    )
    .start()
)

debug_q = (
    parsed_with_event.writeStream.foreachBatch(log_batch_stats)
    .outputMode("append")
    .trigger(processingTime=os.getenv("TRIGGER_INTERVAL", "1 seconds"))
    .option(
        "checkpointLocation",
        os.getenv("DEBUG_CHECKPOINT_LOCATION", "/tmp/spark_room_msg_cnt_10m_dbg_chk"),
    )
    .start()
)

q.awaitTermination()
