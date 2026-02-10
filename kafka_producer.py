import os
import json
import time
import csv
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer

# Set up Kafka producer
producer = KafkaProducer(
    bootstrap_servers='host.docker.internal:9092',  # Use 'kafka:9092' if running inside Docker
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Path to the input CSV file
csv_file = './data/trip_fare/trip_fare_1.csv'

# Limit the number of records to send
ROW_LIMIT = 300

row_count = 0
with open(csv_file, 'r', encoding='utf-8') as file:
    reader = csv.DictReader(file)

    for raw_row in reader:
        if row_count >= ROW_LIMIT:
            break

        # Clean keys and values (remove extra spaces)
        cleaned_row = {k.strip(): v.strip() for k, v in raw_row.items()}

        # Use current UTC time as the pickup_datetime
        now = datetime.utcnow()
        cleaned_row["pickup_datetime"] = now.strftime("%Y-%m-%d %H:%M:%S")

        # Generate dropoff_datetime based on trip_time_in_secs (if exists), default 300 seconds
        try:
            trip_time = int(raw_row.get("trip_time_in_secs", "300"))
            dropoff = now + timedelta(seconds=trip_time)
        except:
            dropoff = now + timedelta(seconds=300)

        cleaned_row["dropoff_datetime"] = dropoff.strftime("%Y-%m-%d %H:%M:%S")

        # Send the message to Kafka topic
        producer.send('trips_raw', value=cleaned_row)
        print(f"Sent to Kafka: {cleaned_row}")
        row_count += 1

        # Wait for a random delay between 1 and 5 seconds to simulate real-time streaming
        delay = random.randint(1, 5)
        time.sleep(delay)

print(f" Done sending {row_count} rows.")
