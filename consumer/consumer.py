from kafka import KafkaConsumer
from pymongo import MongoClient
import json
import os
import time

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://root:rootpassword@mongodb:27017/")

print(f"✅ Connecting to Kafka: {KAFKA_BROKER}")
print(f"✅ Connecting to MongoDB: {MONGO_URI}")

# Kafka Consumer
consumer = KafkaConsumer(
    'job_offers',
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='job_consumer_group'
)

# MongoDB
client = MongoClient(MONGO_URI)
db = client['job_db']
collection = db['job_offers']

print("🚀 Consumer started, waiting for messages...")

count = 0
for message in consumer:
    try:
        job = message.value
        
        # Vérifier si existe déjà (dédoublonnage par URL)
        if not collection.find_one({"url": job.get("url")}):
            collection.insert_one(job)
            count += 1
            print(f"✅ Inserted: {job.get('title')} @ {job.get('company')} (Total: {count})")
        else:
            print(f"⚠️ Duplicate: {job.get('url')}")
            
    except Exception as e:
        print(f"❌ Error: {e}")

