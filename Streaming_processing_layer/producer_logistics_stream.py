import csv
import json
import time
import logging
from datetime import datetime
from kafka import KafkaProducer

logging.getLogger("kafka").setLevel(logging.WARNING)
CSV_PATH = "/home/hend/docker-hadoop-spark-jupyter/data/smart_logistics.csv"
TOPIC = "logistics_stream"
BOOTSTRAP_SERVERS = ["localhost:29092"]  
SLEEP_SEC = 0.2
MAX_MESSAGES = 200  

def safe_float(x):
    try:
        return float(x)
    except Exception:
        return None

def safe_int(x):
    try:
        return int(float(x))
    except Exception:
        return None

def parse_timestamp(x):
    if x is None:
        return datetime.utcnow().isoformat()
    x = str(x).strip()
    if x == "":
        return datetime.utcnow().isoformat()
    return x

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        acks="all",
        retries=3,
    )

    sent = 0
    with open(CSV_PATH, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            event = {
                "Timestamp": parse_timestamp(row.get("Timestamp")),
                "Asset_ID": row.get("Asset_ID"),
                "Latitude": safe_float(row.get("Latitude")),
                "Longitude": safe_float(row.get("Longitude")),
                "Waiting_Time": safe_float(row.get("Waiting_Time")),
                "Traffic_Status": row.get("Traffic_Status"),
                "Shipment_Status": row.get("Shipment_Status"),
                "Logistics_Delay": safe_int(row.get("Logistics_Delay")),
                "Logistics_Delay_Reason": row.get("Logistics_Delay_Reason"),
                "Asset_Utilization": safe_float(row.get("Asset_Utilization")),
            }
            key = event.get("Asset_ID")
            producer.send(TOPIC, key=key, value=event)
            sent += 1
            print("Sent message {0} Asset_ID={1} Waiting_Time={2}".format(sent, event.get("Asset_ID"), event.get("Waiting_Time")))
            if sent % 50 == 0:
                producer.flush()
            if sent >= MAX_MESSAGES:
                break
            time.sleep(SLEEP_SEC)

    producer.flush()
    producer.close()
    print("Done. Total messages sent: {0}".format(sent))

if __name__ == "__main__":
    main()
