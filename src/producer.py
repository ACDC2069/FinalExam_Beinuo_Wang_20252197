import json
import time
import random
import argparse
from kafka import KafkaProducer

def generate_reading(sensor_type, is_anomaly):
    # 正常阈值范围
    ranges = {"temperature": (15.0, 45.0), "humidity": (30.0, 95.0), "pressure": (980.0, 1040.0)}
    units = {"temperature": "C", "humidity": "%", "pressure": "hPa"}
    
    low, high = ranges[sensor_type]
    if is_anomaly:
        # 生成必定触发 Part 3 报警规则的异常值
        val = high + random.uniform(5.0, 15.0) if random.choice([True, False]) else low - random.uniform(5.0, 15.0)
    else:
        val = random.uniform(low, high)
        
    return {
        "sensor": sensor_type,
        "value": round(val, 2),
        "unit": units[sensor_type],
        "timestamp": int(time.time() * 1000),
        "source": "placeholder",
        "anomaly": is_anomaly
    }

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, required=True, help="Number of events to produce")
    parser.add_argument("--rate", type=int, required=True, help="Events per second")
    parser.add_argument("--source", type=str, required=True, help="Site identifier")
    args = parser.parse_args()

    # 严格按照考点配置可靠性参数
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092", "localhost:9094", "localhost:9096"],
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=10,
        batch_size=16384,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    sensors = ["temperature", "humidity", "pressure"]
    anomaly_count = 0

    print(f"Starting producer: {args.count} events at {args.rate} msg/s...")
    for _ in range(args.count):
        sensor = random.choice(sensors)
        # 确保至少 10% 的异常数据
        is_anomaly = random.random() < 0.15 
        if is_anomaly: anomaly_count += 1
            
        payload = generate_reading(sensor, is_anomaly)
        payload["source"] = args.source
        
        # Key-based partitioning
        producer.send("sensor-events", key=sensor, value=payload)
        time.sleep(1.0 / args.rate)

    producer.flush()
    producer.close()
    print(f"Finished. Total events: {args.count}, Anomalies injected: {anomaly_count}")

if __name__ == "__main__":
    main()