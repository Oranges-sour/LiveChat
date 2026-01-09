import logging
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

print(sys.version)  # 版本信息
print(sys.prefix)  # 环境前缀（虚拟环境/conda 很有用）
print(sys.base_prefix)  # 基础 Python 前缀（用来判断是否在 venv）
print(sys.executable)
print(sys.path)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "twitchchat_events")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "20 seconds")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "3 seconds")

MYSQL_HOST = os.getenv("MYSQL_HOST", "host.docker.internal")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DB = os.getenv("MYSQL_DB", "twitch_dashboard")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
MYSQL_TABLE = os.getenv("MYSQL_TABLE", "room_msg_cnt_10m")

CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION",
    "/opt/spark-apps/checkpoints/job1/spark_room_msg_cnt_10m_chk",
)

jdbc_url = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}?useUnicode=true&characterEncoding=utf8&useSSL=false"

# Kafka value is JSON.
json_schema = "event_time BIGINT, room_id STRING, text STRING"

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [stream_job_1] %(message)s",
)
logger = logging.getLogger("stream_job_1")


spark = SparkSession.builder.appName("kafka-hello-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
# 获得kafka链接
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", STARTING_OFFSETS)
    .load()
)
# 数据预处理
df = (
    raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("j"))
    .select("j.*")
    .withColumn("event_ts", F.to_timestamp(F.from_unixtime(F.col("event_time") / 1000)))
    .withColumn("room_id", F.col("room_id").cast("string"))
    .withColumn("text", F.col("text").cast("string"))
    .filter(F.col("event_ts").isNotNull() & F.col("room_id").isNotNull())
)
# 按窗口统计消息数量
windowed = (
    df.withWatermark("event_ts", WATERMARK_DELAY)
    .groupBy(F.window(F.col("event_ts"), "10 minutes"), F.col("room_id"))
    .count()
    .withColumnRenamed("count", "msg_cnt_10m")
)

# 写入sql 
def write_to_mysql(batch_df, _):
    batch_cnt = batch_df.count()
    if batch_cnt == 0:
        logger.info("foreachBatch empty batch")
        return
    max_window_end = batch_df.selectExpr("max(window.end) as max_window_end").collect()
    max_window_end_value = (
        max_window_end[0]["max_window_end"] if max_window_end else None
    )
    current_event_time = (
        max_window_end_value.isoformat() if max_window_end_value else "n/a"
    )
    logger.info("foreachBatch rows=%d", batch_cnt)
    logger.info("foreachBatch current_event_time=%s", current_event_time)
    (
        batch_df.select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("room_id"),
            F.col("msg_cnt_10m"),
        )
        .write.format("jdbc")
        .mode("append")
        .option("url", jdbc_url)
        .option("dbtable", MYSQL_TABLE)
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .save()
    )
    logger.info("foreachBatch write done")

# 运行任务
q = (
    windowed.writeStream.foreachBatch(write_to_mysql)
    .outputMode("append")
    .trigger(processingTime=TRIGGER_INTERVAL)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .start()
)

spark.streams.awaitAnyTermination()
