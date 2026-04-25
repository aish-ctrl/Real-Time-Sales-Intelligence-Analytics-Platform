from kafka import KafkaProducer
import json
import time
import random

# connect to Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = ["Laptop", "Phone", "Shoes", "Watch", "Headphones"]

while True:
    data = {
        "product": random.choice(products),
        "price": random.randint(1000, 80000)
    }

    producer.send("sales-data", data)
    print("Sent:", data)

    time.sleep(2)