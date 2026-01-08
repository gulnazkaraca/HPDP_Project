import csv
import json
import time
import random
from kafka import KafkaProducer

CSV_PATH = "../data/Tweets.csv"
KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "tweets_topic"

try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"Kafka Producer başarıyla bağlandı: {KAFKA_BROKER}")
except Exception as e:
    print(f"Kafka bağlantı hatası: {e}")
    exit(1)

try:
    with open(CSV_PATH, newline='', encoding="utf-8") as csvfile:
        reader = csv.DictReader(csvfile)

        print("Veri gönderimi başlıyor...")
        for row in reader:
            message = {
                "tweet_id": row["tweet_id"],
                "airline_sentiment": row["airline_sentiment"],
                "airline": row["airline"],
                "retweet_count": int(row["retweet_count"]) if row["retweet_count"] else 0,
                "text": row["text"],
                "tweet_created": row["tweet_created"]
            }

            producer.send(TOPIC_NAME, message)
            print(f"Sent: {message['airline']} | {message['airline_sentiment']}")

            # Simülasyon hızı
            time.sleep(random.uniform(0.1, 0.3))

    producer.flush()
    producer.close()
    print("Tüm veriler gönderildi.")

except FileNotFoundError:
    print(f"Hata: CSV dosyası bulunamadı: {CSV_PATH}")
except Exception as e:
    print(f"Beklenmeyen bir hata oluştu: {e}")
