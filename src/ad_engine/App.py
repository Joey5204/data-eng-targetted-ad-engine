import streamlit as st
import shared

# --- Configuration ---
st.set_page_config(page_title="Targeted Ads Streaming Engine", layout="wide", page_icon="⚡")

# --- System Health Check ---
if not shared.check_spark_container_available():
    st.error(f"🚨 CRITICAL ERROR: Spark container `{shared.SPARK_CONTAINER_NAME}` is not running.")
    st.markdown("Please start your Docker containers using `docker-compose up -d` before running this dashboard.")
    st.stop()

# Initialize session state
shared.initialize_session_state()

# --- Landing Page Content ---
st.title("⚡ Real-Time Ad Targeting Engine")
st.markdown("""
Welcome to the Real-Time Ad Targeting Engine application!

Use the sidebar to navigate between different modules:

- **🎛️ Control Room**: Start/Stop the data simulation and control stream speed.
- **📊 Live Dashboard**: Visualize the incoming click stream data in real-time.
- **💾 User Profile Query**: Inspect the processed user profiles stored in the database.
- **⚙️ Developer Options**: Configure system settings and connections.
""")

st.info("👈 Select a page from the sidebar to get started.")
