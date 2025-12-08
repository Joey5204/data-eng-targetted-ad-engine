import streamlit as st
import threading
import pandas as pd
import altair as alt
from queue import Queue
import sys
import os

# Add parent directory to path to import shared
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import shared

st.set_page_config(page_title="Live Dashboard", layout="wide", page_icon="📊")

# Initialize session state to ensure keys exist
shared.initialize_session_state()

st.header("Live User Event Dashboard")
st.caption("Real-time visualization of user events with auto-refresh")

st.info("ℹ️ **Note:** The dashboard stores a maximum of 10,000 events to optimize for performance. Older events are automatically removed as new ones arrive.")

# Initialize message queue on first use
if st.session_state.message_queue is None:
    st.session_state.message_queue = Queue()

# Live Feed Controls
feed_col1, feed_col2 = st.columns(2)

with feed_col1:
    if not st.session_state.dashboard_running:
        if st.button("▶️ Start Live Feed"):
            if st.session_state.message_queue is None:
                st.session_state.message_queue = Queue()
            if st.session_state.dashboard_stop_event is None:
                st.session_state.dashboard_stop_event = threading.Event()
            st.session_state.dashboard_stop_event.clear()
            
            consumer_thread = threading.Thread(
                target=shared.run_dashboard_consumer,
                args=(shared.DEFAULT_KAFKA_SERVER, shared.DEFAULT_TOPIC, st.session_state.dashboard_stop_event, st.session_state.message_queue),
                daemon=True
            )
            consumer_thread.start()
            st.session_state.dashboard_running = True
            st.toast("Live Feed Started!")
            st.rerun()
    else:
        if st.button("⏹️ Stop Live Feed"):
            if st.session_state.dashboard_stop_event:
                st.session_state.dashboard_stop_event.set()
            st.session_state.dashboard_running = False
            st.warning("Live Feed Stopped")
            st.rerun()

with feed_col2:
    if st.button("🗑️ Clear Data"):
        st.session_state.dashboard_messages = []
        st.session_state.total_events_received = 0
        # Clear the queue too
        if st.session_state.message_queue is not None:
            while not st.session_state.message_queue.empty():
                try:
                    st.session_state.message_queue.get_nowait()
                except:
                    break
        st.rerun()

# Define the main dashboard content as a fragment to enable auto-refresh
# Increased refresh interval to 2s to reduce visual flashing
@st.fragment(run_every=2)
def render_dashboard_content():
    # Process messages from the queue inside the fragment so it updates
    messages_added = 0
    if st.session_state.dashboard_running:
        while not st.session_state.message_queue.empty():
            try:
                msg = st.session_state.message_queue.get_nowait()
                st.session_state.dashboard_messages.append(msg)
                st.session_state.total_events_received += 1
                messages_added += 1
                # Keep only last 10,000 messages
                if len(st.session_state.dashboard_messages) > 10000:
                    st.session_state.dashboard_messages = st.session_state.dashboard_messages[-10000:]
            except:
                break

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
        
        # Charts using Altair for better sorting control
        chart_col1, chart_col2 = st.columns(2)
        
        with chart_col1:
            st.subheader("Event Types Distribution")
            if 'event_type' in df.columns:
                chart_data = df['event_type'].value_counts().reset_index()
                chart_data.columns = ['event_type', 'count']
                
                c = alt.Chart(chart_data).mark_bar().encode(
                    x=alt.X('count', title='Count'),
                    y=alt.Y('event_type', sort='-x', title='Event Type'),
                    tooltip=['event_type', 'count']
                ).properties(height=300)
                st.altair_chart(c, use_container_width=True)
        
        with chart_col2:
            st.subheader("Top 10 Brands")
            if 'brand' in df.columns:
                chart_data = df['brand'].value_counts().head(10).reset_index()
                chart_data.columns = ['brand', 'count']
                
                c = alt.Chart(chart_data).mark_bar().encode(
                    x=alt.X('count', title='Count'),
                    y=alt.Y('brand', sort='-x', title='Brand'),
                    tooltip=['brand', 'count']
                ).properties(height=300)
                st.altair_chart(c, use_container_width=True)
        
        # Additional charts
        chart_col3, chart_col4 = st.columns(2)
        
        with chart_col3:
            st.subheader("Category Breakdown")
            if 'category_code' in df.columns:
                df_copy = df.copy()
                df_copy['main_category'] = df_copy['category_code'].fillna('unknown').apply(
                    lambda x: str(x).split('.')[0] if '.' in str(x) else str(x)
                )
                
                # Top 9 + Others logic
                counts = df_copy['main_category'].value_counts()
                top_9 = counts.head(9)
                other_count = counts.iloc[9:].sum()
                
                chart_data = top_9.reset_index()
                chart_data.columns = ['category', 'count']
                
                if other_count > 0:
                    new_row = pd.DataFrame({'category': ['Other'], 'count': [other_count]})
                    chart_data = pd.concat([chart_data, new_row], ignore_index=True)
                
                # Calculate percentage
                total_cat = chart_data['count'].sum()
                chart_data['percentage'] = chart_data['count'] / total_cat if total_cat > 0 else 0
                
                c = alt.Chart(chart_data).mark_arc(innerRadius=50).encode(
                    theta=alt.Theta(field="count", type="quantitative"),
                    color=alt.Color(field="category", type="nominal", sort='descending', title="Category"),
                    tooltip=['category', 'count', alt.Tooltip('percentage', format='.1%')]
                ).properties(height=300)
                st.altair_chart(c, use_container_width=True)
        
        with chart_col4:
            st.subheader("Price Distribution")
            if 'price' in df.columns:
                # Define bins and labels
                bins = [0, 50, 100, 500, 1000, float('inf')]
                labels = ['$0 - $50', '$50 - $100', '$100 - $500', '$500 - $1000', '$1000+']
                
                # Create a copy and ensure numeric
                price_df = df[['price']].copy()
                price_df['price'] = pd.to_numeric(price_df['price'], errors='coerce')
                
                # Bin the prices
                price_df['range'] = pd.cut(price_df['price'], bins=bins, labels=labels, right=False)
                
                # Count occurrences and ensure all labels exist (even if count is 0)
                range_counts = price_df['range'].value_counts().reindex(labels, fill_value=0).reset_index()
                range_counts.columns = ['price_range', 'count']
                
                # Calculate percentage
                total_price = range_counts['count'].sum()
                range_counts['percentage'] = range_counts['count'] / total_price if total_price > 0 else 0
                
                c = alt.Chart(range_counts).mark_arc(innerRadius=50).encode(
                    theta=alt.Theta(field="count", type="quantitative"),
                    color=alt.Color(field="price_range", type="nominal", sort=labels, title="Price Range"),
                    tooltip=['price_range', 'count', alt.Tooltip('percentage', format='.1%')]
                ).properties(height=300)
                st.altair_chart(c, use_container_width=True)
        
        st.divider()
        
        # Recent events table
        with st.expander("📋 Recent Events (Last 50)", expanded=False):
            recent_df = df.tail(50).sort_index(ascending=False)
            st.dataframe(recent_df, width='stretch', height=400)
        
        st.info("ℹ️ To download processed data, please visit the **User Profile Query** page.")
        
    else:
        st.info("""
        👆 Go to **"Control Room"** and click **"Start Streaming"** to begin collecting events in real-time.
        
        The live feed will automatically activate when you start the stream and display events here.
        """)

# Render the dashboard content
render_dashboard_content()
