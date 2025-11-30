import multiprocessing
import os
import time
import orjson
import polars as pl
import logging
from confluent_kafka import Producer

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global producer instance for the worker processes
# This must remain at the module level to be accessible by worker processes
producer = None

# --- Kafka Configuration and Worker Setup ---

def get_producer_config(server):
    """ Centralized configuration. """
    return {
        'bootstrap.servers': server,
        'compression.type': 'gzip'
    }

def delivery_report(err, msg):
    """ Called for each message delivery. """
    if err is not None:
        logger.error(f'Message delivery failed: {err}')

def init_worker(config):
    """ Initializer for the Pool: Creates a new Producer in each worker process. """
    global producer
    producer = Producer(config)

# --- Worker Function (Executed in Parallel) ---

def process_records(args):
    """
    Worker function executed in parallel.
    Args:
        args: tuple containing (topic, records_list)
    """
    topic, records = args
    global producer

    if producer is None:
        raise RuntimeError("Kafka producer is not initialized in worker process.")

    count = 0
    _produce = producer.produce
    
    for record in records:
        # Retry logic for full queue
        while True:
            try:
                # orjson dumps returns bytes, which is what we want for Kafka
                val = orjson.dumps(record)
                _produce(topic, value=val, on_delivery=delivery_report)
                break
            except BufferError:
                producer.poll(0.1)
        
        count += 1
        # Poll occasionally to handle delivery callbacks
        if count % 1000 == 0:
            producer.poll(0)

    producer.flush() 
    return count

# --- Main Callable Function ---

def run_parallel_stream(csv_path, topic, server, progress_callback=None, stop_event=None):
    """
    Main entry point to run the high-throughput stream.
    
    Args:
        csv_path (str): Path to the source CSV.
        topic (str): Kafka topic name.
        server (str): Kafka bootstrap server.
        progress_callback (func): Optional function to call with status strings.
        stop_event (threading.Event): Optional event to signal stopping.
    """
    if not os.path.exists(csv_path):
        if progress_callback: progress_callback(f"Error: File not found at {csv_path}")
        return

    if progress_callback: progress_callback("Initializing Polars reader...")
    
    # Use Polars for fast reading
    batched_reader = pl.read_csv_batched(csv_path)
    
    # Determine worker count
    num_workers = max(1, multiprocessing.cpu_count() - 1)
    producer_config = get_producer_config(server)
    
    if progress_callback: progress_callback(f"Starting {num_workers} worker processes...")

    start_time = time.time()
    total_sent = 0
    async_results = []
    chunk_id = 0

    pool = None
    try:
        # Start the multiprocessing pool
        with multiprocessing.Pool(
            processes=num_workers, 
            initializer=init_worker, 
            initargs=(producer_config,)
        ) as p:
            pool = p
            
            while True:
                # Check for stop signal from UI
                if stop_event and stop_event.is_set():
                    if progress_callback: progress_callback("Stop signal received. Halting...")
                    break

                # Read next batch
                batch = batched_reader.next_batches(1)
                if not batch:
                    break
                
                chunk_id += 1
                
                # Convert to dicts for serialization
                records = batch[0].to_dicts()
                
                # Submit to worker
                # We pass topic and records as a tuple
                res = pool.apply_async(process_records, ((topic, records),))
                async_results.append((chunk_id, res))

                # Monitor results to update progress and free memory
                active_results = []
                for cid, r in async_results:
                    if r.ready():
                        sent = r.get()
                        total_sent += sent
                        # Update UI if callback provided
                        if progress_callback and chunk_id % 5 == 0:
                            elapsed = time.time() - start_time
                            rate = int(total_sent / elapsed) if elapsed > 0 else 0
                            progress_callback(f"Turbo Mode: Sent {total_sent:,} events @ {rate:,} evt/s")
                    else:
                        active_results.append((cid, r))
                async_results = active_results

            # Final cleanup of remaining tasks
            for cid, r in async_results:
                if stop_event and stop_event.is_set(): break
                sent = r.get()
                total_sent += sent
            
    except Exception as e:
        if progress_callback: progress_callback(f"Error in stream: {e}")
        if pool: pool.terminate()
        return

    total_elapsed = time.time() - start_time
    if progress_callback: 
        progress_callback(f"Stream Completed! Total: {total_sent:,} in {total_elapsed:.2f}s")