import logging
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    from_json,
    from_unixtime,
    max as spark_max,
    regexp_replace,
    sum as spark_sum,
    to_timestamp,
    when,
    window,
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

EVENT_TIME_BASE_MS = 1767225600000  # 2026-01-01T00:00:00Z in milliseconds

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
    .option("startingOffsets", "earliest")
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
            spark_max(col("event_time")).alias("event_time_max"),
        )
        .collect()
    )
    total = batch_df.count()
    event_ts_null = stats[0]["event_ts_null"] if stats else 0
    room_id_null = stats[0]["room_id_null"] if stats else 0
    event_time_max = stats[0]["event_time_max"] if stats else None
    event_ts_null = int(event_ts_null or 0)
    room_id_null = int(room_id_null or 0)
    if event_time_max is not None:
        event_time_ms = EVENT_TIME_BASE_MS + int(event_time_max)
        event_time_iso = datetime.fromtimestamp(
            event_time_ms / 1000, tz=timezone.utc
        ).isoformat()
    else:
        event_time_iso = "n/a"
    logger.info(
        "batch_id=%s total=%d event_ts_null=%d room_id_null=%d current_event_time=%s",
        batch_id,
        total,
        event_ts_null,
        room_id_null,
        event_time_iso,
    )

windowed = (
    parsed_with_event
    .filter(col("event_ts").isNotNull() & col("room_id").isNotNull())
    .withWatermark("event_ts", os.getenv("WATERMARK_DELAY", "10 seconds"))
    .groupBy(window(col("event_ts"), "10 minutes"), col("room_id"))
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
        .option("user", os.getenv("MYSQL_USER", "root"))
        .option("password", os.getenv("MYSQL_PASSWORD", ""))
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
        os.getenv(
            "CHECKPOINT_LOCATION",
            "/opt/spark-apps/checkpoints/job1/spark_room_msg_cnt_10m_chk",
        ),
    )
    .start()
)

debug_q = (
    parsed_with_event.writeStream.foreachBatch(log_batch_stats)
    .outputMode("append")
    .trigger(processingTime=os.getenv("TRIGGER_INTERVAL", "1 seconds"))
    .option(
        "checkpointLocation",
        os.getenv(
            "DEBUG_CHECKPOINT_LOCATION",
            "/opt/spark-apps/checkpoints/job1/spark_room_msg_cnt_10m_dbg_chk",
        ),
    )
    .start()
)

q.awaitTermination()
