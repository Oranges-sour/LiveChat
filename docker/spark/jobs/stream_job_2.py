# stream_toxicity_job.py
import logging
import os
import pandas as pd
from typing import Iterator
import joblib
import sys

print(sys.version)  # 版本信息
print(sys.prefix)  # 环境前缀（虚拟环境/conda 很有用）
print(sys.base_prefix)  # 基础 Python 前缀（用来判断是否在 venv）
print(sys.executable)
print(sys.path)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# =========================
# 配置
# =========================
KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP", "kafka:19092"
)  # 容器内用 kafka:19092 :contentReference[oaicite:2]{index=2}
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "twitchchat_events")

MODEL_PATH = os.getenv("MODEL_PATH", "/opt/models/toxicity.joblib")

MYSQL_HOST = os.getenv(
    "MYSQL_HOST", "host.docker.internal"
)  # 容器访问宿主机 MySQL :contentReference[oaicite:3]{index=3}
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DB = os.getenv("MYSQL_DB", "twitch_dashboard")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASS = os.getenv("MYSQL_PASS", "")

# 你要写入的表（示例：每10分钟每房间 toxic_ratio + msg_cnt）
OUT_TABLE = os.getenv("OUT_TABLE", "room_toxic_10m")
OUT_TOPN_TABLE = os.getenv("OUT_TOPN_TABLE", "room_toxic_topn_10m")
TOPN = int(os.getenv("TOPN", "10"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [stream_job_2] %(message)s",
)
logger = logging.getLogger("stream_job_2")


# =========================
# 模型加载（每个 Python worker 初始化时加载一次）
# =========================
MODEL_OBJ = joblib.load(MODEL_PATH)


# =========================
# pandas UDF：批量推理
# 输入：text 列（string）
# 输出：toxicity_score（double）
# =========================
@F.pandas_udf(DoubleType())
def toxicity_score_udf(text_col: pd.Series) -> pd.Series:
    pipe = MODEL_OBJ["pipeline"]
    iso = MODEL_OBJ.get("isotonic", None)

    # 清洗：避免 None
    x = text_col.fillna("").astype(str).values

    p = pipe.predict_proba(x)[:, 1]
    p = pd.Series(p).clip(0.0, 1.0)

    if iso is not None:
        p = pd.Series(iso.predict(p.values)).clip(0.0, 1.0)

    return p


def main():
    spark = SparkSession.builder.appName("twitch-toxicity-streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1) 读 Kafka
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # 假设你 Kafka value 是 JSON，至少包含：event_time, room_id, text
    # 你按你现有 producer 的 schema 改这里即可
    json_schema = (
        "event_time BIGINT, room_id STRING, user_id STRING, msg_id BIGINT, text STRING"
    )

    df = (
        raw.select(F.from_json(F.col("value").cast("string"), json_schema).alias("j"))
        .select("j.*")
        .withColumn(
            "event_time",
            F.to_timestamp(F.from_unixtime(F.col("event_time") / F.lit(1000.0))),
        )
        .withColumn("room_id", F.col("room_id").cast("string"))
        .withColumn("msg_id", F.col("msg_id").cast("long"))
        .withColumn("text", F.col("text").cast("string"))
        .filter(F.col("event_time").isNotNull() & F.col("room_id").isNotNull())
    )

    # 2) 在线推理：toxicity_score + label
    scored = df.withColumn(
        "toxicity_score", toxicity_score_udf(F.col("text"))
    ).withColumn("toxic_label", (F.col("toxicity_score") >= F.lit(0.5)).cast("int"))

    # 3) 10分钟窗口聚合（每房间：msg_cnt、toxic_cnt、toxic_ratio）
    agg10m = (
        scored.withWatermark("event_time", "10 seconds")
        .groupBy(F.window("event_time", "10 minutes").alias("w"), F.col("room_id"))
        .agg(
            F.count(F.lit(1)).alias("msg_cnt_10m"),
            F.sum(F.col("toxic_label")).alias("toxic_cnt_10m"),
            F.avg(F.col("toxicity_score")).alias("toxicity_avg_10m"),
        )
        .withColumn(
            "toxic_ratio_10m",
            (F.col("toxic_cnt_10m") / F.col("msg_cnt_10m")).cast("double"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "room_id",
            "msg_cnt_10m",
            "toxic_cnt_10m",
            "toxic_ratio_10m",
            "toxicity_avg_10m",
        )
    )

    # 4) 10分钟窗口 topN 毒性文本
    topn10m = (
        scored.withWatermark("event_time", "10 seconds")
        .filter(F.col("toxic_label") == F.lit(1))
        .groupBy(F.window("event_time", "10 minutes").alias("w"), F.col("room_id"))
        .agg(
            F.slice(
                F.sort_array(
                    F.collect_list(
                        F.struct(
                            F.col("toxicity_score").alias("toxicity_score"),
                            F.col("event_time").alias("event_time"),
                            F.col("user_id").alias("user_id"),
                            F.col("msg_id").alias("msg_id"),
                            F.col("text").alias("text"),
                        )
                    ),
                    False,
                ),
                1,
                TOPN,
            ).alias("topn")
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "room_id",
            F.posexplode("topn").alias("pos", "item"),
        )
        .select(
            "window_start",
            "window_end",
            "room_id",
            (F.col("pos") + F.lit(1)).cast("int").alias("rank_in_window"),
            F.col("item.event_time").alias("event_time"),
            F.col("item.user_id").alias("user_id"),
            F.col("item.msg_id").alias("msg_id"),
            F.col("item.toxicity_score").alias("toxicity_score"),
            F.col("item.text").alias("text"),
        )
    )

    # 5) foreachBatch 写 MySQL
    jdbc_url = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}?useUnicode=true&characterEncoding=utf8&useSSL=false"

    def write_to_mysql(batch_df, batch_id: int):
        batch_cnt = batch_df.count()
        if batch_cnt == 0:
            logger.info("foreachBatch empty batch")
            return
        max_window_end = batch_df.selectExpr("max(window_end) as max_window_end").collect()
        max_window_end_value = max_window_end[0]["max_window_end"] if max_window_end else None
        current_event_time = (
            max_window_end_value.isoformat() if max_window_end_value else "n/a"
        )
        logger.info("foreachBatch rows=%d", batch_cnt)
        logger.info("foreachBatch current_event_time=%s", current_event_time)
        (
            batch_df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", OUT_TABLE)
            .option("user", MYSQL_USER)
            .option("password", MYSQL_PASS)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .mode("append")
            .save()
        )

    def write_topn_to_mysql(batch_df, batch_id: int):
        batch_cnt = batch_df.count()
        if batch_cnt == 0:
            logger.info("foreachBatch(topn) empty batch")
            return
        max_window_end = batch_df.selectExpr("max(window_end) as max_window_end").collect()
        max_window_end_value = max_window_end[0]["max_window_end"] if max_window_end else None
        current_event_time = (
            max_window_end_value.isoformat() if max_window_end_value else "n/a"
        )
        logger.info("foreachBatch(topn) rows=%d", batch_cnt)
        logger.info("foreachBatch(topn) current_event_time=%s", current_event_time)
        (
            batch_df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", OUT_TOPN_TABLE)
            .option("user", MYSQL_USER)
            .option("password", MYSQL_PASS)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .mode("append")
            .save()
        )

    q_agg = (
        agg10m.writeStream.outputMode(
            "append"
        )  # append 仅在窗口关闭后输出一次，避免重复写入
        .foreachBatch(write_to_mysql)
        .option("checkpointLocation", "/opt/spark-apps/checkpoints/job2/toxicity_10m")
        .trigger(processingTime="5 seconds")
        .start()
    )

    q_topn = (
        topn10m.writeStream.outputMode("append")
        .foreachBatch(write_topn_to_mysql)
        .option(
            "checkpointLocation", "/opt/spark-apps/checkpoints/job2/toxicity_topn_10m"
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
