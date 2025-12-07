import streamlit as st
import sys
import os

# Add parent directory to path to import shared
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import shared

st.set_page_config(page_title="Developer Options", layout="wide", page_icon="⚙️")

st.warning("⚠️ **Developer Options** - Advanced settings for configuration and system management. Use with caution!")

st.divider()

st.header("🔌 Connection Settings")

col1, col2 = st.columns(2)

with col1:
    st.subheader("Kafka Configuration")
    kafka_server = st.text_input("Kafka Server", value=shared.DEFAULT_KAFKA_SERVER, key="dev_kafka_server")
    kafka_topic = st.text_input("Kafka Topic", value=shared.DEFAULT_TOPIC, key="dev_kafka_topic")
    csv_path = st.text_input("CSV Path", value=shared.DEFAULT_CSV_PATH, key="dev_csv_path")

with col2:
    st.subheader("PostgreSQL Configuration")
    db_host = st.text_input("DB Host", shared.DB_HOST, key="dev_db_host")
    db_name = st.text_input("DB Name", shared.DB_NAME, key="dev_db_name")
    db_user = st.text_input("DB User", shared.DB_USER, key="dev_db_user")
    db_pass = st.text_input("DB Password", shared.DB_PASS, type="password", key="dev_db_pass")
