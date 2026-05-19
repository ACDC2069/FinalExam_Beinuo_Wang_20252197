import json
import time
from kafka import KafkaProducer, KafkaConsumer

KAFKA_BROKERS = ["localhost:9092", "localhost:9094", "localhost:9096"]
TOPIC = "sensor-events"

def publish_reading(payload):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        request_timeout_ms=5000
    )
    payload["timestamp"] = int(time.time() * 1000)
    payload["unit"] = payload.get("unit", "N/A")
    payload["source"] = payload.get("source", "API-Gateway")
    
    future = producer.send(TOPIC, value=payload)
    metadata = future.get(timeout=5)
    producer.close()
    return {"topic": metadata.topic, "partition": metadata.partition, "offset": metadata.offset}

def fetch_latest_reading(sensor_type):
    # 【核心修复】：改为 earliest 确保能读取到已经存在于队列中的历史数据
    # 同时将超时缩短到 1000ms，提升接口响应速度
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKERS,
        auto_offset_reset='earliest',  
        enable_auto_commit=False,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=1000  
    )
    
    latest_msg = None
    try:
        for message in consumer:
            if message.value.get("sensor") == sensor_type:
                # 【核心修复】：去掉 break，持续覆盖变量，直到迭代到最后一条（也就是最新的一条）
                latest_msg = message.value  
    except Exception:
        pass
    finally:
        consumer.close()
    return latest_msg