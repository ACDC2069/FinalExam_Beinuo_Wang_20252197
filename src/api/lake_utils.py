import os
import glob
import pandas as pd

def get_base_drive():
    return os.path.splitdrive(os.getcwd())[0]

def fetch_daily_stats(sensor, days):
    drive = get_base_drive()
    path = f"{drive}/tmp/datalake/consumption/use_case=sensor_averages/sensor_type={sensor}/**/*.parquet"
    files = glob.glob(path, recursive=True)
    res = []
    for f in files:
        try:
            df = pd.read_parquet(f)
            for _, row in df.iterrows():
                res.append({"avg": float(row["mean_val"]), "count": int(row["obs_count"])})
        except Exception: pass
    return res[:days]

def fetch_recent_anomalies(sensor, limit):
    drive = get_base_drive()
    files = glob.glob(f"{drive}/tmp/datalake/curated/domain=iot/**/*.parquet", recursive=True)
    res = []
    for f in files:
        try:
            df = pd.read_parquet(f)
            df_anom = df[df["is_anomaly"] == True]
            if sensor: 
                # 必须过滤 sensor_type 而不是 sensor
                df_anom = df_anom[df_anom["sensor_type"] == sensor]
            for _, row in df_anom.iterrows():
                # 返回时依然以 sensor 为键，符合前端期望
                res.append({"sensor": row["sensor_type"], "value": float(row["value"])})
        except Exception: pass
    return res[:limit]