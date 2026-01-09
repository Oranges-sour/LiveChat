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
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "5 seconds")

ES_HOST = os.getenv("ES_HOST", "elasticsearch")
ES_PORT = os.getenv("ES_PORT", "9200")
ES_INDEX = os.getenv("ES_INDEX", "twitch_chat_evidence")

CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION",
    "/opt/spark-apps/checkpoints/job3/es_twitch_chat_evidence",
)

# Kafka value is JSON.
json_schema = (
    "event_time BIGINT, room_id STRING, user_id STRING, msg_id BIGINT, text STRING"
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [stream_job_3] %(message)s",
)
logger = logging.getLogger("stream_job_3")

spark = SparkSession.builder.appName("twitch-es-streaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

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
    .withColumn(
        "event_time",
        F.to_timestamp(F.from_unixtime(F.col("event_time") / F.lit(1000.0))),
    )
    .withColumn("room_id", F.col("room_id").cast("string"))
    .withColumn("user_id", F.col("user_id").cast("string"))
    .withColumn("msg_id", F.col("msg_id").cast("long"))
    .withColumn("text", F.col("text").cast("string"))
    .filter(F.col("event_time").isNotNull() & F.col("room_id").isNotNull())
)

# 轻量去重/规整：避免同一批内重复消息
cleaned = df.withWatermark("event_time", WATERMARK_DELAY).dropDuplicates(
    ["room_id", "user_id", "msg_id", "event_time"]
)

# 写入Elastic searcxh
def write_to_es(batch_df, _):
    batch_cnt = batch_df.count()
    if batch_cnt == 0:
        logger.info("foreachBatch empty batch")
        return
    max_event_time = batch_df.selectExpr("max(event_time) as max_event_time").collect()
    max_event_time_value = (
        max_event_time[0]["max_event_time"] if max_event_time else None
    )
    current_event_time = (
        max_event_time_value.isoformat() if max_event_time_value else "n/a"
    )
    logger.info("foreachBatch rows=%d", batch_cnt)
    logger.info("foreachBatch current_event_time=%s", current_event_time)
    (
        batch_df.write.format("org.elasticsearch.spark.sql")
        .option("es.nodes", ES_HOST)
        .option("es.port", ES_PORT)
        .option("es.resource", ES_INDEX)
        .option("es.nodes.wan.only", "false")
        .mode("append")
        .save()
    )
    logger.info("foreachBatch write done")

# 运行任务
q = (
    cleaned.writeStream.foreachBatch(write_to_es)
    .outputMode("append")
    .trigger(processingTime=TRIGGER_INTERVAL)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .start()
)

spark.streams.awaitAnyTermination()
