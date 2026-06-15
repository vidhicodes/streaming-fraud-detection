from kafka import KafkaProducer
from faker import Faker
import random
import json
import time

producer = KafkaProducer(bootstrap_servers = 'localhost:9092', value_serializer = lambda v: v.encode('utf-8'))

fake = Faker()

countries_cities = {
    "India": ["Hyderabad", "Pune", "Mumbai", "Bengaluru"],
    "USA": ["New York", "Chicago", "Dallas"],
    "UK": ["London", "Manchester"],
    "Singapore": ["Singapore"]
}

while True:
    
    country = random.choice(list(countries_cities.keys()))
    city = random.choice(countries_cities[country])

    transaction = {
    "transaction_id": fake.uuid4(),
    "user_id": random.randint(1, 1000),
    "amount": random.randint(100, 100000),
    "merchant": random.choice(["Amazon","Flipkart","Swiggy","Zomato","Myntra"]),
    "payment_method": random.choice(["UPI","Credit Card","Debit Card","Net Banking","Wallet"]),
    "country": country,
    "city": city,
    "device_type": random.choice(["Mobile","Desktop","Tablet"]),
    "timestamp": str(fake.date_time())
    }
    
    print(transaction)

    transaction_string = json.dumps(transaction)
    producer.send("transactions_topic", value = transaction_string)
    producer.flush()
    time.sleep(1)

