import streamlit as st
import threading
import sys
import os

# Add parent directory to path to import shared
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import shared

st.set_page_config(page_title="Control Room", layout="wide", page_icon="🎛️")

st.header("Stream Control")

# Update configuration from developer options if set
kafka_server = st.session_state.get('dev_kafka_server', shared.DEFAULT_KAFKA_SERVER)
kafka_topic = st.session_state.get('dev_kafka_topic', shared.DEFAULT_TOPIC)
csv_path = st.session_state.get('dev_csv_path', shared.DEFAULT_CSV_PATH)

st.info(f"Target Topic: `{kafka_topic}`")

# Speed Control
speed = st.slider("Delay (seconds)", 0.01, 1.0, 0.01, key="simulation_speed")

# Start/Stop Logic with Status on same row
control_col1, control_col2, control_col3 = st.columns([1, 1, 1])

with control_col1:
    if not st.session_state.simulation_running:
        if st.button("Start Streaming"):
            st.session_state.simulation_running = True
            
            # Truncate user_profiles table before starting
            st.info("Truncating user_profiles table...")
            shared.truncate_user_profiles_table()
            
            # Clear dashboard state for fresh start
            st.session_state.dashboard_messages = []
            st.session_state.total_events_received = 0
            if st.session_state.message_queue is not None:
                while not st.session_state.message_queue.empty():
                    try:
                        st.session_state.message_queue.get_nowait()
                    except:
                        break
            
            # Create events
            if st.session_state.stop_event is None:
                st.session_state.stop_event = threading.Event()
            st.session_state.stop_event.clear()
            
            t = threading.Thread(
                target=shared.run_standard_simulation, 
                args=(kafka_server, kafka_topic, csv_path, speed, st.session_state.stop_event),
                daemon=True
            )
            t.start()
            st.toast("Simulation Started!")
            
            st.rerun()
    else:
        if st.button("Stop Streaming"):
            st.session_state.simulation_running = False
            
            # Signal threads to stop
            if st.session_state.stop_event:
                st.session_state.stop_event.set()
            
            st.warning("Stopping signal sent...")
            st.rerun()

with control_col2:
    status_text = "Running 🟢" if st.session_state.simulation_running else "Stopped 🔴"
    st.metric("Engine Status", status_text)

with control_col3:
    if st.session_state.simulation_running:
        st.info("Check terminal for logs")
