import multiprocessing
import os
import time

import orjson
import polars as pl
from confluent_kafka import Producer

KAFKA_TOPIC = 'click_stream'
KAFKA_SERVER = 'localhost:9092'
CSV_FILENAME = '2019-Oct.csv'

current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(os.path.dirname(current_dir))
csv_file_path = os.path.join(project_root, 'dataset', CSV_FILENAME)

# Global producer instance for the current worker process
producer = None

# --- Kafka Configuration and Worker Setup ---

def get_producer_config():
    """ Centralized configuration. """
    return {
        'bootstrap.servers': KAFKA_SERVER,
        'compression.type': 'lz4'
    }

def delivery_report(err, msg):
    """ Called for each message delivery. """
    if err is not None:
        # Note: This callback overhead is paid for every message, but important for error tracking.
        print(f'Message delivery failed: {err}')

def init_worker(config):
    """ Initializer for the Pool: Creates a new Producer in each worker process. """
    global producer
    producer = Producer(config)

# --- Worker Function (Executed in Parallel) ---

def process_records(records):
    """
    Worker function executed in parallel:
    1. Uses the pre-initialized global producer.
    2. Serializes and sends records as fast as possible.
    """
    global producer

    if producer is None:
        raise RuntimeError("Kafka producer is not initialized in worker process.")

    count = 0
    _produce = producer.produce
    
    for record in records:
        while True:
            try:
                _produce(KAFKA_TOPIC, value=orjson.dumps(record), on_delivery=delivery_report)
                break
            except BufferError:
                # Queue is full, wait for some messages to be sent
                producer.poll(0.1)
        
        count += 1
        if count % 10000 == 0:
            producer.poll(0)

    producer.flush()  # Ensure all records in this batch are sent
    return count

# --- Main Simulation Loop ---

def simulate_stream():
    print(f"Looking for dataset at: {csv_file_path}")

    if not os.path.exists(csv_file_path):
        print("File not found.")
        return

    print(f"Reading CSV with Polars...")

    batched_reader = pl.read_csv_batched(csv_file_path)
    
    num_workers = max(1, multiprocessing.cpu_count() - 1)
    producer_config = get_producer_config()
    print(f"Starting parallel stream with {num_workers} workers to topic: {KAFKA_TOPIC}...")

    start_time = time.time()
    total_sent = 0
    async_results = []
    chunk_id = 0

    pool = None
    try:
        # Use a Process Pool to manage the workers
        with multiprocessing.Pool(
            processes=num_workers, 
            initializer=init_worker, 
            initargs=(producer_config,) # Pass config to the initializer
        ) as p:
            pool = p
            
            while True:
                batch = batched_reader.next_batches(1)
                if not batch:
                    break
                
                chunk_id += 1
                
                # Polars converts the batch to a list of Python dicts in the main thread.
                records = batch[0].to_dicts()
                
                # Submit the chunk to a worker for parallel processing
                res = pool.apply_async(process_records, (records,))
                async_results.append((chunk_id, res))

                # Periodically check and retrieve completed results to free memory
                # (The records list is held until the result is retrieved)
                active_results = []
                for cid, r in async_results:
                    if r.ready():
                        sent = r.get() # Retrieve the count of messages sent
                        total_sent += sent
                        print(f"Chunk {cid:,} ({sent:,} records) done. Total sent: {total_sent:,}")
                    else:
                        active_results.append((cid, r))
                async_results = active_results

            # After reading all batches, wait for all submitted tasks to complete
            for cid, r in async_results:
                sent = r.get()
                total_sent += sent
                print(f"Chunk {cid:,} ({sent:,} records) done. Total sent: {total_sent:,}")

    except KeyboardInterrupt:
        print("Stream stopped by user. Terminating workers...")
        if pool is not None:
            pool.terminate()
        return
    
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        if pool is not None:
            pool.terminate()
        return
            
    total_elapsed = time.time() - start_time
    rate = (total_sent / total_elapsed) if total_elapsed > 0 else 0

    print("Stream completed.")
    print(f"Total records sent: {total_sent:,} | Time taken: {total_elapsed:,.3f} seconds | Stream rate: {rate:,.0f} events/sec")

if __name__ == '__main__':
    simulate_stream()