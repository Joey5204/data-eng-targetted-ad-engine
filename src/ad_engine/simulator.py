import time
import json
import pandas as pd
import os
from kafka import KafkaProducer

KAFKA_TOPIC = 'click_stream'
KAFKA_SERVER = 'localhost:9092'
CSV_FILENAME = '2019-Oct.csv'

current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(os.path.dirname(current_dir))
csv_file_path = os.path.join(project_root, 'dataset', CSV_FILENAME)

CHUNK_SIZE = 1000

def get_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )

def simulate_stream():
    print(f"Looking for dataset at: {csv_file_path}")

    if not os.path.exists(csv_file_path):
        print("File not found.")
        return

    producer = get_producer()
    print(f"Starting stream to topic: {KAFKA_TOPIC}...")

    try:
        for chunk in pd.read_csv(csv_file_path, chunksize=CHUNK_SIZE):

            # Convert DataFrame chunk to list of dictionaries
            events = chunk.to_dict(orient='records')

            for event in events:
                # Filter out NaN values
                clean_event = {k: v for k, v in event.items() if pd.notna(v)}

                # Send to Kafka
                producer.send(KAFKA_TOPIC, value=clean_event)
                print(f"Sent: {clean_event.get('event_type')} | Prod ID: {clean_event.get('product_id')}")

                # Simulate delay
                time.sleep(0.01)

            producer.flush() # Force send the batch

    except KeyboardInterrupt:
        print("\nStream stopped by user.")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.close()

if __name__ == '__main__':
    simulate_stream()