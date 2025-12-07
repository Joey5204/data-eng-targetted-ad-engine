import json
import os
import subprocess
import time

from kafka import KafkaConsumer
import streamlit as st
import simulator

# Constants
DEFAULT_KAFKA_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092')
DEFAULT_TOPIC = 'click_stream'
SPARK_CONTAINER_NAME = "docker-spark-master-1"
SPARK_SUBMITTER_CONTAINER = "docker-spark-job-submitter-1"

# Database Constants
DB_HOST = os.getenv('DB_HOST', 'localhost')
DB_USER = os.getenv('DB_USER', 'adstream')
DB_PASS = os.getenv('DB_PASS', 'postgresdb')
DB_NAME = os.getenv('DB_NAME', 'adstreamingdb')

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(CURRENT_DIR)) 
DEFAULT_CSV_PATH = os.path.join(PROJECT_ROOT, 'dataset', '2019-Oct.csv')

def status_updater(msg):
    """Callback to update status from background threads."""
    print(f"[Streamlit Log] {msg}")

def check_spark_container_available():
    """Checks if the Spark container is running before loading the app."""
    try:
        res = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", SPARK_CONTAINER_NAME],
            capture_output=True, text=True
        )
        return res.returncode == 0 and res.stdout.strip() == "true"
    except Exception:
        return False

def truncate_user_profiles_table():
    """Truncate the user_profiles table in PostgreSQL."""
    try:
        from sqlalchemy import create_engine, text
        engine = create_engine(f'postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}/{DB_NAME}')
        
        with engine.connect() as conn:
            conn.execute(text("TRUNCATE TABLE user_profiles;"))
            conn.commit()
        
        engine.dispose()
        print("[DB] user_profiles table truncated successfully")
        return True
    except Exception as e:
        print(f"[DB] Error truncating table: {e}")
        return False

def initialize_session_state():
    """Initialize all session state variables."""
    if 'simulation_running' not in st.session_state:
        st.session_state.simulation_running = False
    if 'spark_running' not in st.session_state:
        st.session_state.spark_running = False
    if 'stop_event' not in st.session_state:
        st.session_state.stop_event = None
    if 'dashboard_messages' not in st.session_state:
        st.session_state.dashboard_messages = []
    if 'dashboard_running' not in st.session_state:
        st.session_state.dashboard_running = False
    if 'dashboard_stop_event' not in st.session_state:
        st.session_state.dashboard_stop_event = None
    if 'message_queue' not in st.session_state:
        st.session_state.message_queue = None
    if 'total_events_received' not in st.session_state:
        st.session_state.total_events_received = 0

def run_standard_simulation(server, topic, csv_path, speed, stop_event):
    """Wrapper to call the imported simulator.simulate_stream logic."""
    try:
        simulator.simulate_stream(
            topic=topic,
            server=server,
            csv_path=csv_path,
            delay_s=speed,
            stop_event=stop_event
        )
    except Exception as e:
        print(f"Standard Sim Wrapper Error: {e}")

def run_dashboard_consumer(server, topic, stop_event, message_queue):
    """Background consumer that continuously fetches messages and puts them in a queue."""
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=[server],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=500
        )
        
        while not stop_event.is_set():
            try:
                for message in consumer:
                    message_queue.put(message.value)
                    
                    if stop_event.is_set():
                        break
            except StopIteration:
                time.sleep(0.1)
                continue
        
        consumer.close()
        
    except Exception as e:
        print(f"Dashboard Consumer Error: {e}")
