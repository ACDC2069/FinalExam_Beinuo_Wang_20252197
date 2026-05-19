import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, date_format, window, expr, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType

def main():
    # =========================================================================
    # 1. 核心环境补丁 (专门针对 Windows + venv 环境的优化)
    # =========================================================================
    os.environ['SPARK_LOCAL_IP'] = '127.0.0.1' 
    os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 pyspark-shell'
    
    # 【新增补丁】：自动寻找并挂载 Hadoop 补丁，从此告别手动设置环境变量
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    hadoop_home = os.path.join(project_root, "hadoop")
    if os.path.exists(hadoop_home):
        os.environ['HADOOP_HOME'] = hadoop_home
        os.environ['PATH'] = os.path.join(hadoop_home, "bin") + os.pathsep + os.environ.get('PATH', '')

    # =========================================================================
    # 2. SparkSession 初始化
    # =========================================================================
    spark = SparkSession.builder \
        .appName("AeroSenseStreamingPipeline") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")
    print("Spark 引擎启动成功！正在监听 Kafka 数据流...")

    schema = StructType([
        StructField("sensor", StringType(), True), StructField("value", DoubleType(), True),
        StructField("unit", StringType(), True), StructField("timestamp", LongType(), True),
        StructField("source", StringType(), True), StructField("anomaly", BooleanType(), True)
    ])

    kafka_brokers = "localhost:9092,localhost:9094,localhost:9096"

    kafka_stream = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", kafka_brokers) \
        .option("subscribe", "sensor-events") \
        .option("startingOffsets", "earliest").load()

    parsed_stream = kafka_stream \
        .selectExpr("CAST(value AS STRING) as json_str", "timestamp as ingest_time") \
        .select(from_json(col("json_str"), schema).alias("data"), col("ingest_time")) \
        .select("data.*", "ingest_time").filter(col("sensor").isNotNull())

    validated_stream = parsed_stream.filter(
        ((col("sensor") == "temperature") & (col("value").between(-50.0, 100.0))) |
        ((col("sensor") == "humidity") & (col("value").between(0.0, 100.0))) |
        ((col("sensor") == "pressure") & (col("value").between(800.0, 1200.0)))
    ).withColumn("event_time", (col("timestamp") / 1000).cast("timestamp"))

    enriched_stream = validated_stream.withColumn(
        "is_anomaly",
        when((col("sensor") == "temperature") & (col("value") > 35.0), True)
        .when((col("sensor") == "humidity") & (col("value") > 90.0), True)
        .when((col("sensor") == "pressure") & ((col("value") < 990.0) | (col("value") > 1030.0)), True)
        .otherwise(False)
    )

    # 【Zone 1: Raw】
    raw_zone = enriched_stream \
        .withColumn("year", date_format(col("ingest_time"), "yyyy")) \
        .withColumn("month", date_format(col("ingest_time"), "MM")) \
        .withColumn("day", date_format(col("ingest_time"), "dd")) \
        .withColumn("hour", date_format(col("ingest_time"), "HH"))
        
    query_raw = raw_zone.writeStream.format("json").partitionBy("year", "month", "day", "hour") \
        .option("path", "/tmp/datalake/raw/source=kafka/topic=sensor-events") \
        .option("checkpointLocation", "/tmp/checkpoints/raw").outputMode("append").start()

    # 【Zone 2: Curated】 
    curated_zone = enriched_stream \
        .withColumnRenamed("sensor", "sensor_type") \
        .withColumn("year", date_format(col("event_time"), "yyyy")) \
        .withColumn("month", date_format(col("event_time"), "MM")) \
        .withColumn("day", date_format(col("event_time"), "dd")) \
        .drop("ingest_time", "anomaly") 

    query_curated = curated_zone.writeStream.format("parquet").option("compression", "snappy") \
        .partitionBy("sensor_type", "year", "month", "day") \
        .option("path", "/tmp/datalake/curated/domain=iot") \
        .option("checkpointLocation", "/tmp/checkpoints/curated").outputMode("append").start()

    # 【Zone 3: Consumption】
    aggregated_stream = enriched_stream \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(window(col("event_time"), "5 minutes"), col("sensor").alias("sensor_type")) \
        .agg(
            expr("avg(value) as mean_val"), expr("min(value) as min_val"), expr("max(value) as max_val"),
            expr("count(value) as obs_count"), expr("sum(cast(is_anomaly as int)) as anomaly_count")
        ) \
        .withColumn("year", date_format(col("window.start"), "yyyy")) \
        .withColumn("month", date_format(col("window.start"), "MM"))

    query_consumption = aggregated_stream.writeStream.format("parquet") \
        .partitionBy("sensor_type", "year", "month") \
        .option("path", "/tmp/datalake/consumption/use_case=sensor_averages") \
        .option("checkpointLocation", "/tmp/checkpoints/consumption").outputMode("append").start()

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()