import streamlit as st
import pandas as pd
from datetime import datetime
import sys
import os

# Add parent directory to path to import shared
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import shared

st.set_page_config(page_title="User Profile Query", layout="wide", page_icon="💾")

st.header("🗄️ PostgreSQL Query Interface")
st.caption("Query the processed user profiles directly from the database")

# Get DB credentials from session state (set in Developer Options)
db_host = st.session_state.get('dev_db_host', shared.DB_HOST)
db_name = st.session_state.get('dev_db_name', shared.DB_NAME)
db_user = st.session_state.get('dev_db_user', shared.DB_USER)
db_pass = st.session_state.get('dev_db_pass', shared.DB_PASS)

# Single User Search
search_user_id = st.text_input("Search User Profile:", placeholder="Enter user ID here to search")
search_btn = st.button("Search")

if search_btn and search_user_id:
    try:
        from sqlalchemy import create_engine, text
        engine = create_engine(f'postgresql+psycopg2://{db_user}:{db_pass}@{db_host}/{db_name}')
        
        with st.spinner(f"Searching for {search_user_id}..."):
            # Use parameterized query for security
            query = text("SELECT * FROM user_profiles WHERE user_id = :uid")
            db_df = pd.read_sql_query(sql=query, con=engine, params={"uid": search_user_id})
            
        if len(db_df) > 0:
            st.success("User found!")
            st.dataframe(db_df)
        else:
            st.warning(f"User ID '{search_user_id}' not found.")
            
        engine.dispose()
    except Exception as e:
        st.error("❌ Search failed")
        st.code(str(e))

st.divider()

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
