# Databricks notebook source

import dlt
from pyspark.sql.functions import col, current_timestamp, to_date

env = spark.conf.get("env", 'staging')
trigger_interval = spark.conf.get("trigger_interval", '180 seconds')
start_offset = spark.conf.get("start_offset", "earliest")

# 声明表
dlt.create_streaming_table(
    name="raw_kafka_event",
    comment="raw events from Kafka topic",
    table_properties={
        "quality": "bronze",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "pipelines.reset.allowed": "true" if env == 'staging' else "false",
        "pipelines.autoOptimize.zOrderCols": "dlt_raw_time"
    },
    spark_conf={"pipelines.trigger.interval": f'{trigger_interval}'},
    partition_cols=["dlt_raw_date"]
)

# 声明写入方法
def raw_kafka_event(topic: str):
    return (
        spark.readStream.format("kafka")
        .option("subscribe", topic)
        .option("kafka.bootstrap.servers", spark.conf.get("aws_msk_broker_list"))
        .option("startingOffsets", start_offset)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "1000000")
        .load()
        .select(
            col("key").cast("string").alias("key"),
            col("value").cast("string").alias("value"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
            current_timestamp().alias("dlt_raw_time"),
            to_date(current_timestamp()).alias("dlt_raw_date"),
        )
    )

# 分流写入表
# 工作室：麦趣工作室
# 项目名称：last-swarm
# 负责人：宪伟
@dlt.append_flow(target = "raw_kafka_event", name = "raw_kafka_event_last_swarm")
def raw_kafka_event_last_swarm():
    return raw_kafka_event(topic = "ta_last-swarm")