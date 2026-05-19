import os, time
from pyspark.sql import SparkSession

def main():
    os.environ['SPARK_LOCAL_IP'] = '127.0.0.1' 
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    hadoop_home = os.path.join(project_root, "hadoop")
    if os.path.exists(hadoop_home):
        os.environ['HADOOP_HOME'] = hadoop_home
        os.environ['PATH'] = os.path.join(hadoop_home, "bin") + os.pathsep + os.environ.get('PATH', '')

    spark = SparkSession.builder.appName("AeroSenseDataLakeAnalytics").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    output_dir = "outputs/analytics"
    os.makedirs(output_dir, exist_ok=True)

    # 动态适配 Windows 盘符
    drive = os.path.splitdrive(os.getcwd())[0]
    curated_path = f"{drive}/tmp/datalake/curated/domain=iot".replace('\\', '/')
    
    print(f"Loading data from {curated_path}...")
    df_curated = spark.read.option("basePath", curated_path).parquet(curated_path)
    df_curated.createOrReplaceTempView("curated")

    print("\n" + "="*50 + "\nQ1: Top 5 hours with the highest number of anomalies\n" + "="*50)
    q1 = spark.sql("""
        SELECT year, month, day, date_format(event_time, 'HH') as hour, count(*) as total_anomalies
        FROM curated WHERE is_anomaly = true GROUP BY year, month, day, hour ORDER BY total_anomalies DESC LIMIT 5
    """)
    q1.show()
    q1.coalesce(1).write.mode("overwrite").csv(f"{output_dir}/q1_top_hours", header=True)

    print("\n" + "="*50 + "\nQ2: Global stats for each sensor type\n" + "="*50)
    q2 = spark.sql("""
        SELECT sensor_type, round(avg(value), 2) as mean, round(min(value), 2) as min, 
               round(max(value), 2) as max, round(stddev(value), 2) as stddev, 
               round((sum(cast(is_anomaly as int)) / count(*)) * 100, 2) as anomaly_rate_pct
        FROM curated GROUP BY sensor_type
    """)
    q2.show()
    q2.coalesce(1).write.mode("overwrite").csv(f"{output_dir}/q2_global_stats", header=True)

    print("\n" + "="*50 + "\nQ3: Daily evolution of temperature sensor\n" + "="*50)
    q3 = spark.sql("""
        SELECT year, month, day, round(avg(value), 2) as daily_mean, sum(cast(is_anomaly as int)) as daily_anomalies
        FROM curated WHERE sensor_type = 'temperature' GROUP BY year, month, day ORDER BY year, month, day
    """)
    q3.show()
    q3.coalesce(1).write.mode("overwrite").csv(f"{output_dir}/q3_temp_evolution", header=True)

    print("\n" + "="*50 + "\nQ4: Partition Pruning Demonstration\n" + "="*50)
    t0 = time.time()
    spark.sql("SELECT count(*) FROM curated WHERE date_format(event_time, 'yyyy-MM') = '2026-05'").collect()
    t_no_prune = time.time() - t0

    t1 = time.time()
    spark.sql("SELECT count(*) FROM curated WHERE year = '2026' AND month = '05'").collect()
    t_prune = time.time() - t1
    
    speedup = t_no_prune / t_prune if t_prune > 0 else t_no_prune
    print(f"Time WITHOUT pruning (Full Scan): {t_no_prune:.4f} seconds")
    print(f"Time WITH pruning (Directory Hit): {t_prune:.4f} seconds")
    print(f"Speedup Factor: {speedup:.2f}x")

    spark.stop()

if __name__ == "__main__":
    main()