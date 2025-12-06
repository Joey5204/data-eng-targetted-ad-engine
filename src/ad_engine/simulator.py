import json
import logging
import os
import time

import pandas as pd
from kafka import KafkaProducer

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Defaults for standalone execution
DEFAULT_TOPIC = 'click_stream'
DEFAULT_SERVER = 'localhost:9092'
DEFAULT_CSV_NAME = '2019-Oct.csv'

def get_producer(server):
    """Creates a Kafka Producer instance."""
    return KafkaProducer(
        bootstrap_servers=[server],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )

def simulate_stream(topic, server, csv_path, delay_s, stop_event=None):
    """
    Reads CSV and streams events to Kafka with a specified delay.
    Arguments:
        topic (str): Kafka topic
        server (str): Kafka bootstrap server
        csv_path (str): Full path to the CSV file
        delay_s (float): Delay in seconds between messages
        stop_event (threading.Event): Optional event to signal stopping
    """
    logger.info(f"Looking for dataset at: {csv_path}")

    if not os.path.exists(csv_path):
        logger.error(f"File not found: {csv_path}")
        return

    producer = get_producer(server)
    logger.info(f"Starting Standard stream to topic: {topic} on {server}...")

    try:
        chunk_size = 1000
        for chunk in pd.read_csv(csv_path, chunksize=chunk_size):
            # Check for stop signal before processing chunk
            if stop_event and stop_event.is_set():
                break

            # Convert DataFrame chunk to list of dictionaries
            events = chunk.to_dict(orient='records')

            for event in events:
                # Check for stop signal inside the loop for responsiveness
                if stop_event and stop_event.is_set():
                    break
                
                # Filter out NaN values
                clean_event = {k: v for k, v in event.items() if pd.notna(v)}

                # Send to Kafka
                producer.send(topic, value=clean_event)
                
                # Optional: Print only if running standalone or debugging
                # logger.debug(f"Sent: {clean_event.get('event_type')}")

                # Simulate delay
                if delay_s > 0:
                    time.sleep(delay_s)

            producer.flush() # Force send the batch

    except KeyboardInterrupt:
        logger.info("\nStream stopped by user.")
    except Exception as e:
        logger.error(f"Error in Standard Simulator: {e}")
    finally:
        producer.close()
        logger.info("Standard Simulator: Producer closed.")

if __name__ == '__main__':
    # Standalone execution setup (Preserving original behavior)
    current_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(os.path.dirname(current_dir))
    csv_file_path = os.path.join(project_root, 'dataset', DEFAULT_CSV_NAME)
    
    # Run with default settings
    simulate_stream(DEFAULT_TOPIC, DEFAULT_SERVER, csv_file_path, 0.01)