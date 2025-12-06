import json
import os
import threading
import time
from datetime import datetime
from queue import Queue

import pandas as pd
import streamlit as st
from kafka import KafkaConsumer

# Import the necessary modules we made
import simulator
import subprocess

# --- Configuration ---
st.set_page_config(page_title="Targeted Ads Streaming Engine", layout="wide", page_icon="⚡")

# Constants
DEFAULT_KAFKA_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092')
DEFAULT_TOPIC = 'click_stream'
SPARK_CONTAINER_NAME = "docker-spark-master-1"

# Database Constants
DB_HOST = os.getenv('DB_HOST', 'localhost')
DB_USER = os.getenv('DB_USER', 'adstream')
DB_PASS = os.getenv('DB_PASS', 'postgresdb')
DB_NAME = os.getenv('DB_NAME', 'adstreamingdb')

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(os.path.dirname(CURRENT_DIR)) 
DEFAULT_CSV_PATH = os.path.join(PROJECT_ROOT, 'dataset', '2019-Oct.csv')

# --- Helper Functions ---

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

# --- System Health Check ---
if not check_spark_container_available():
    st.error(f"🚨 CRITICAL ERROR: Spark container `{SPARK_CONTAINER_NAME}` is not running.")
    st.markdown("Please start your Docker containers using `docker-compose up -d` before running this dashboard.")
    st.stop()

def initialize_session_state():
    """Initialize all session state variables."""
    if 'simulation_running' not in st.session_state:
        st.session_state.simulation_running = False
    if 'spark_running' not in st.session_state:
        st.session_state.spark_running = False
    if 'stop_event' not in st.session_state:
        st.session_state.stop_event = None  # Will be created when needed
    if 'dashboard_messages' not in st.session_state:
        st.session_state.dashboard_messages = []
    if 'dashboard_running' not in st.session_state:
        st.session_state.dashboard_running = False
    if 'dashboard_stop_event' not in st.session_state:
        st.session_state.dashboard_stop_event = None  # Will be created when needed
    if 'message_queue' not in st.session_state:
        st.session_state.message_queue = None  # Will be created when needed
    if 'total_events_received' not in st.session_state:
        st.session_state.total_events_received = 0

# Initialize session state
initialize_session_state()

# --- Thread Management ---
def run_standard_simulation(server, topic, csv_path, speed, stop_event):
    """
    Wrapper to call the imported simulator.simulate_stream logic.
    """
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
    finally:
        pass

def run_dashboard_consumer(server, topic, stop_event, message_queue):
    """
    Background consumer that continuously fetches messages and puts them in a queue.
    """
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

# --- UI Layout ---

st.title("⚡ Real-Time Ad Streaming Engine")
st.markdown("Control your streaming pipeline and visualize Kafka events in real-time.")

# Sidebar
st.sidebar.header("🔌 Connection Settings")
kafka_server = st.sidebar.text_input("Kafka Server", value=DEFAULT_KAFKA_SERVER)
kafka_topic = st.sidebar.text_input("Kafka Topic", value=DEFAULT_TOPIC)
csv_path = st.sidebar.text_input("CSV Path", value=DEFAULT_CSV_PATH)

# Tabs
tab1, tab2, tab3 = st.tabs(["🎛️ Control Room", "📊 Live Dashboard", "💾 Database & Spark"])

# --- TAB 1: CONTROLLER ---
with tab1:
    st.header("Stream Control")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.info(f"Target Topic: `{kafka_topic}`")
        
        # Speed Control
        speed = st.slider("Delay (seconds)", 0.0, 1.0, 0.05)

        # Start/Stop Logic
        if st.button("Start Streaming"):
            if not st.session_state.simulation_running:
                st.session_state.simulation_running = True
                
                # Create stop event only when starting
                if st.session_state.stop_event is None:
                    st.session_state.stop_event = threading.Event()
                st.session_state.stop_event.clear()
                
                t = threading.Thread(
                    target=run_standard_simulation, 
                    args=(kafka_server, kafka_topic, csv_path, speed, st.session_state.stop_event),
                    daemon=True
                )
                t.start()
                st.toast("Simulation Started!")
                
                st.rerun()

        if st.button("Stop Streaming"):
            if st.session_state.simulation_running:
                if st.session_state.stop_event is not None:
                    st.session_state.stop_event.set()
                st.session_state.simulation_running = False
                st.warning("Stopping signal sent...")
                st.rerun()

    with col2:
        st.metric("Engine Status", "Running 🟢" if st.session_state.simulation_running else "Stopped 🔴")
        if st.session_state.simulation_running:
            st.write("Check terminal for logs.")

# --- TAB 2: DASHBOARD ---
with tab2:
    st.header("Live Consumer Dashboard")
    st.caption("Real-time visualization of Kafka events with auto-refresh")
    
    st.info("ℹ️ **Note:** The dashboard stores a maximum of 10,000 events to optimize performance. Older events are automatically removed as new ones arrive, but total event count is tracked separately.")

    # Initialize message queue on first use
    if st.session_state.message_queue is None:
        st.session_state.message_queue = Queue()

    # Process messages from the queue
    messages_added = 0
    while not st.session_state.message_queue.empty():
        try:
            msg = st.session_state.message_queue.get_nowait()
            st.session_state.dashboard_messages.append(msg)
            st.session_state.total_events_received += 1
            messages_added += 1
            # Keep only last 10,000 messages to prevent memory issues
            if len(st.session_state.dashboard_messages) > 10000:
                st.session_state.dashboard_messages = st.session_state.dashboard_messages[-10000:]
        except:
            break

    # Control buttons
    ctrl_col1, ctrl_col2, ctrl_col3 = st.columns([1, 1, 2])
    
    with ctrl_col1:
        if st.button("▶️ Start Live Feed" if not st.session_state.dashboard_running else "⏸️ Pause Live Feed"):
            if not st.session_state.dashboard_running:
                st.session_state.dashboard_running = True
                
                # Create stop event only when starting
                if st.session_state.dashboard_stop_event is None:
                    st.session_state.dashboard_stop_event = threading.Event()
                st.session_state.dashboard_stop_event.clear()
                
                # Start consumer thread
                consumer_thread = threading.Thread(
                    target=run_dashboard_consumer,
                    args=(kafka_server, kafka_topic, st.session_state.dashboard_stop_event, st.session_state.message_queue),
                    daemon=True
                )
                consumer_thread.start()
                st.rerun()
            else:
                if st.session_state.dashboard_stop_event is not None:
                    st.session_state.dashboard_stop_event.set()
                st.session_state.dashboard_running = False
                st.rerun()
    
    with ctrl_col2:
        if st.button("🗑️ Clear Data"):
            st.session_state.dashboard_messages = []
            # Clear the queue too
            if st.session_state.message_queue is not None:
                while not st.session_state.message_queue.empty():
                    try:
                        st.session_state.message_queue.get_nowait()
                    except:
                        break
            st.rerun()
    
    with ctrl_col3:
        auto_refresh = st.toggle("Auto-refresh (1s)", value=st.session_state.dashboard_running)
    
    st.divider()
    
    # Display status
    status_col1, status_col2, status_col3, status_col4 = st.columns(4)
    with status_col1:
        st.metric("Feed Status", "🟢 Live" if st.session_state.dashboard_running else "🔴 Paused")
    with status_col2:
        st.metric("Total Events Received", st.session_state.total_events_received)
    with status_col3:
        st.metric("Events in Memory", len(st.session_state.dashboard_messages))
    with status_col4:
        if messages_added > 0:
            st.metric("New Messages", f"+{messages_added}", delta=messages_added)
        else:
            st.metric("New Messages", "0")
    
    # Display data if available
    if len(st.session_state.dashboard_messages) > 0:
        df = pd.DataFrame(st.session_state.dashboard_messages)
        
        # Summary Metrics
        st.subheader("📊 Summary Statistics")
        m1, m2, m3, m4, m5, m6 = st.columns(6)
        m1.metric("Total Events (Memory)", len(df))
        m2.metric("Unique Users", df['user_id'].nunique() if 'user_id' in df.columns else 0)
        
        # Calculate average prices for purchased vs non-purchased
        if 'event_type' in df.columns and 'price' in df.columns:
            purchase_df = df[df['event_type'] == 'purchase']
            non_purchase_df = df[df['event_type'] != 'purchase']
            
            avg_purchase_price = purchase_df['price'].mean() if len(purchase_df) > 0 else 0
            avg_non_purchase_price = non_purchase_df['price'].mean() if len(non_purchase_df) > 0 else 0
            total_revenue = purchase_df['price'].sum() if len(purchase_df) > 0 else 0
            
            m3.metric("Avg Price (Purchased)", f"${avg_purchase_price:.2f}")
            m4.metric("Avg Price (Non-Purchased)", f"${avg_non_purchase_price:.2f}")
            m5.metric("Total Purchases", len(purchase_df))
            m6.metric("Total Revenue", f"${total_revenue:.2f}")
        else:
            m3.metric("Avg Price (Purchased)", "$0")
            m4.metric("Avg Price (Non-Purchased)", "$0")
            m5.metric("Total Purchases", "0")
            m6.metric("Total Revenue", "$0")
        
        st.divider()
        
        # Charts
        chart_col1, chart_col2 = st.columns(2)
        
        with chart_col1:
            st.subheader("Event Types Distribution")
            if 'event_type' in df.columns:
                event_counts = df['event_type'].value_counts()
                st.bar_chart(event_counts)
        
        with chart_col2:
            st.subheader("Top 10 Brands")
            if 'brand' in df.columns:
                brand_counts = df['brand'].value_counts().head(10)
                st.bar_chart(brand_counts)
        
        # Additional charts
        chart_col3, chart_col4 = st.columns(2)
        
        with chart_col3:
            st.subheader("Category Breakdown")
            if 'category_code' in df.columns:
                # Get top level categories
                df_copy = df.copy()
                df_copy['main_category'] = df_copy['category_code'].fillna('unknown').apply(
                    lambda x: str(x).split('.')[0] if '.' in str(x) else str(x)
                )
                category_counts = df_copy['main_category'].value_counts().head(8)
                st.bar_chart(category_counts)
        
        with chart_col4:
            st.subheader("Price Distribution")
            if 'price' in df.columns:
                st.bar_chart(df['price'].value_counts().head(20))
        
        st.divider()
        
        # Recent events table
        with st.expander("📋 Recent Events (Last 50)", expanded=False):
            recent_df = df.tail(50).sort_index(ascending=False)
            st.dataframe(recent_df, width='stretch', height=400)
        
        # Download option
        csv = df.to_csv(index=False)
        st.download_button(
            label="📥 Download All Data as CSV",
            data=csv,
            file_name=f"kafka_events_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
            mime="text/csv"
        )
        
    else:
        st.info("""
        👆 Click **"Start Live Feed"** to begin collecting events in real-time.
        
        The dashboard will automatically update every second while running.
        Make sure the simulator is running in Tab 1!
        """)
    
    # Auto-refresh logic
    if auto_refresh and st.session_state.dashboard_running:
        time.sleep(1)
        st.rerun()

# --- TAB 3: SPARK ---
with tab3:
    st.header("Spark & Postgres Pipeline")
    st.markdown("""
    This tab provides information about the Spark Structured Streaming processor and PostgreSQL integration.
    The processor consumes from Kafka, transforms the data, and writes to PostgreSQL.
    """)
    
    # Architecture Overview
    st.subheader("📐 Architecture Overview")
    col1, col2, col3 = st.columns(3)
    with col1:
        st.info("**1. Kafka Topic**\n\n`click_stream`\n\nRaw clickstream events")
    with col2:
        st.success("**2. Spark Processor**\n\n`spark_processor.py`\n\nStream processing & aggregation")
    with col3:
        st.warning("**3. PostgreSQL**\n\n`user_profiles` table\n\nProcessed user profiles")
    
    st.divider()
    
    # Spark Execution Instructions
    st.subheader("🔥 Spark Job Execution")
    
    st.success(f"✅ Spark Container `{SPARK_CONTAINER_NAME}` is active and ready.")

    st.markdown("To start the streaming processor, run this command in your terminal:")
    st.code(f"""
docker exec -it -u 0 {SPARK_CONTAINER_NAME} /opt/spark/bin/spark-submit \\
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 \\
  /opt/spark/work-dir/ad_engine/spark_processor.py
""", language="bash")

    st.divider()
    
    # PostgreSQL Query Interface
    st.subheader("🗄️ PostgreSQL Query Interface")
    st.caption("Query the processed user profiles directly from the database")
    
    with st.expander("Database Connection Settings"):
        db_col1, db_col2 = st.columns(2)
        with db_col1:
            db_host = st.text_input("DB Host", DB_HOST, key="db_host")
            db_name = st.text_input("DB Name", DB_NAME, key="db_name")
        with db_col2:
            db_user = st.text_input("User", DB_USER, key="db_user")
            db_pass = st.text_input("Password", DB_PASS, type="password", key="db_pass")
    
    # Predefined Queries
    query_type = st.selectbox(
        "Select Query:",
        [
            "Recent User Profiles (20)",
            "Top Spenders",
            "Most Active Users",
            "Category Distribution",
            "Custom Query"
        ]
    )
    
    queries = {
        "Recent User Profiles (20)": "SELECT * FROM user_profiles ORDER BY latest_event_time DESC LIMIT 20;",
        "Top Spenders": "SELECT user_id, favorite_category, total_spend FROM user_profiles ORDER BY total_spend DESC LIMIT 10;",
        "Most Active Users": "SELECT user_id, COUNT(*) as event_count FROM user_profiles GROUP BY user_id ORDER BY event_count DESC LIMIT 10;",
        "Category Distribution": "SELECT favorite_category, COUNT(*) as user_count FROM user_profiles GROUP BY favorite_category ORDER BY user_count DESC;"
    }
    
    if query_type == "Custom Query":
        custom_query = st.text_area("Enter SQL Query:", "SELECT * FROM user_profiles LIMIT 10;")
        query_to_run = custom_query
    else:
        query_to_run = queries[query_type]
        st.code(query_to_run, language="sql")
    
    if st.button("Execute Query 🔍"):
        try:
            from sqlalchemy import create_engine
            engine = create_engine(f'postgresql+psycopg2://{db_user}:{db_pass}@{db_host}/{db_name}')
            
            with st.spinner("Querying database..."):
                db_df = pd.read_sql_query(sql=query_to_run, con=engine)
                
            if len(db_df) > 0:
                st.success(f"✅ Retrieved {len(db_df)} rows")
                
                # Display metrics if applicable
                if 'total_spend' in db_df.columns:
                    metric_cols = st.columns(3)
                    metric_cols[0].metric("Total Records", len(db_df))
                    metric_cols[1].metric("Avg Spend", f"${db_df['total_spend'].mean():.2f}")
                    metric_cols[2].metric("Max Spend", f"${db_df['total_spend'].max():.2f}")
                
                # Display data
                st.dataframe(db_df, width='stretch')
                
                # Download option
                csv = db_df.to_csv(index=False)
                st.download_button(
                    label="📥 Download as CSV",
                    data=csv,
                    file_name=f"query_results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
                    mime="text/csv"
                )
            else:
                st.warning("Query returned no results. Make sure Spark processor has written data to the database.")
            
            engine.dispose()
            
        except Exception as e:
            st.error("❌ Database connection failed")
            with st.expander("Error Details"):
                st.code(str(e))
            st.info("""
            **Troubleshooting:**
            - Ensure PostgreSQL container is running: `docker-compose ps`
            - Check if database and table exist
            - Verify credentials match docker-compose.yml
            - Make sure Spark processor has created the table
            """)
    
    st.divider()
    
    # Troubleshooting Guide
    with st.expander("🔧 Troubleshooting Guide"):
        st.markdown("""
        ### Common Issues & Solutions
        
        **1. Spark job not starting**
        - Verify Spark master is running: `docker-compose ps`
        - Check Spark logs: `docker logs spark-master`
        - Ensure all required JARs are available
        
        **2. No data in PostgreSQL**
        - Confirm simulator is running and producing data
        - Check Kafka topic has messages: Use Tab 2 Dashboard
        - Verify Spark job is running without errors
        - Check database credentials in spark_processor.py
        
        **3. Connection timeouts**
        - Verify network connectivity between containers
        - Check docker-compose network settings
        - Ensure ports are not blocked by firewall
        
        **4. Table not found errors**
        - Spark processor creates tables on first run
        - Manually create table if needed:
        ```sql
        CREATE TABLE user_profiles (
            user_id BIGINT PRIMARY KEY,
            latest_event_time TIMESTAMP,
            favorite_category VARCHAR(255),
            total_spend DECIMAL(10,2),
            brand VARCHAR(100)
        );
        ```
        """)