from kafka import KafkaProducer
from scraper_simple import SimpleRemotiveScraper
import json
import time
import os

KAFKA_TOPIC = "job_offers"
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCRAPING_INTERVAL = 30  # en secondes

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    max_request_size=5242880  # 5MB
)

print(f"✅ Connected to Kafka: {KAFKA_BROKER}")

def scrape_and_send():
    scraper = SimpleRemotiveScraper()
    
    try:
        queries = [
            ("data engineer", "Remote"),
            ("data scientist", "Remote"),
            ("machine learning engineer", "Remote"),
            ("backend developer", "Remote")
        ]
        
        total_sent = 0
        
        for query, location in queries:
            print(f"\n🔍 Scraping: {query} in {location}")
            jobs = scraper.search_jobs(query=query, location=location, num_pages=1)
            
            for job in jobs:
                try:
                    producer.send(KAFKA_TOPIC, job)
                    total_sent += 1
                    print(f"🚀 Sent to Kafka: {job['title']} @ {job['company']}")
                except Exception as e:
                    print(f"❌ Error sending to Kafka: {e}")
            
            time.sleep(5)  # pause entre les queries
        
        producer.flush()
        print(f"\n✅ Total jobs sent to Kafka: {total_sent}")
        
    except Exception as e:
        print(f"❌ Scraping error: {e}")

def main():
    print("🚀 Starting Remotive job scraper and Kafka producer...")
    
    while True:
        try:
            scrape_and_send()
            print(f"\n⏳ Waiting {SCRAPING_INTERVAL}s before next scraping...")
            time.sleep(SCRAPING_INTERVAL)
        except KeyboardInterrupt:
            print("\n⛔ Stopping producer...")
            break
        except Exception as e:
            print(f"❌ Error in main loop: {e}")
            time.sleep(60)

if __name__ == "__main__":
    main()
