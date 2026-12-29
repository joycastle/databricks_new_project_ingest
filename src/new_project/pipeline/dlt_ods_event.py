# Databricks notebook source

import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

catalog_name = spark.conf.get("catalog")
dlt_schema_name = spark.conf.get("target")
dlt_schema_path = f"{catalog_name}.{dlt_schema_name}."

# 埋点最顶层结构的部分参数
top_level_schema = StructType([
    StructField("segmentation", StringType(), True),
    StructField("app_key", StringType(), True),
    StructField("event_id", StringType(), True),
    StructField("event_name", StringType(), True),
    StructField("log_time", StringType(), True),
    StructField("timezone", LongType(), True),
    StructField("event_time", StringType(), True),
])

# 构建基础字段列表
base_column = [
    col("value.*"),
    col("topic"),
    col("kafka_timestamp"),
    col("dlt_raw_time"),
    current_timestamp().alias("dlt_ods_time"),
]

# 最终输出字段
select_column = [
    col("*"),
    expr("segmentation:['super_prop']").alias("super_prop"),
    expr("segmentation:['user_prop']").alias("user_prop"),
    expr("segmentation:['event_prop']").alias("event_prop"),
    to_date("dlt_ods_time").alias("dlt_ods_date"),
]


@dlt.table(
    name = "dlt_ods_event",
    table_properties = {
        "quality": "bronze",
        "pipelines.reset.allowed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
    partition_cols = ["dlt_ods_date"],
)
def dlt_ods_event() :
    reader = spark.readStream.format("delta").option("skipChangeCommits", "true")
    df = reader.table(f"{dlt_schema_path}raw_kafka_event")

    df = df.withColumn("value", from_json(col("value").cast("string"), top_level_schema))

    df = df.select(*base_column)
    df = df.select(*select_column)

    return df

dlt_ods_event()