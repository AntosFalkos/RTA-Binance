import os
import time
import pandas as pd
import streamlit as st
import plotly.graph_objects as go
from sqlalchemy import create_engine

# 1. UI Configuration & Streamlit overrides
st.set_page_config(page_title="Crypto Streaming Dashboard", layout="wide", initial_sidebar_state="collapsed")

st.markdown("""
    <style>
    #MainMenu {visibility: hidden;}
    footer {visibility: hidden;}
    header {visibility: hidden;}
    .block-container {padding-top: 1rem; padding-bottom: 0rem;}
    </style>
    """, unsafe_allow_html=True)

st.title("Real-Time BTC/USDT Market Data")

# 2. Environment Variables Initialization
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "crypto_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
DB_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

# 3. Connection Pool Caching
@st.cache_resource
def get_database_engine():
    return create_engine(DB_URL)

engine = get_database_engine()

# 4. Data Extraction & Preprocessing
def fetch_data():
    # Fetch an extended window to ensure sufficient data points prior to deduplication
    query = "SELECT * FROM btc_metrics ORDER BY window_start DESC LIMIT 200"
    try:
        df = pd.read_sql(query, engine)
        if not df.empty:
            df = df.sort_values(by="window_start")
            
            # Resolve Spark Structured Streaming 'update' mode state duplication
            # Retain only the most recent aggregation state per tumbling window
            df = df.drop_duplicates(subset=['window_start'], keep='last')
            
            # Limit scope to the trailing 60 unique temporal windows
            df = df.tail(60)
        return df
    except Exception as e:
        st.error(f"Database connection exception: {e}")
        return pd.DataFrame()

df = fetch_data()

# 5. Dashboard Rendering Pipeline
if not df.empty:
    
    # KPI Calculations
    latest_data = df.iloc[-1]
    prev_data = df.iloc[-2] if len(df) > 1 else latest_data
    
    current_price = latest_data['avg_price']
    price_change = current_price - prev_data['avg_price']
    current_vol = latest_data['total_volume']
    
    # Top-level Metrics
    col1, col2, col3 = st.columns(3)
    with col1:
        st.metric("Latest Avg Price", f"${current_price:,.2f}", f"{price_change:,.2f} USD")
    with col2:
        st.metric("Window Volume", f"{current_vol:,.2f} BTC")
    with col3:
        st.metric("Last Update", latest_data['window_start'].strftime("%H:%M:%S"))
        
    st.markdown("---")
    
    # Primary Visualizations
    col_chart1, col_chart2 = st.columns([7, 3])
    
    with col_chart1:
        # Price Action Chart with dynamic Y-axis scaling
        fig_price = go.Figure()
        fig_price.add_trace(go.Scatter(
            x=df['window_start'], 
            y=df['avg_price'],
            mode='lines+markers',
            line=dict(color='#00FFA3', width=3),
            name='Price'
        ))
        
        y_min = df['avg_price'].min() * 0.9995
        y_max = df['avg_price'].max() * 1.0005
        
        fig_price.update_layout(
            title="Price Trend (1-min distinct windows)",
            plot_bgcolor='rgba(0,0,0,0)',
            paper_bgcolor='rgba(0,0,0,0)',
            margin=dict(l=0, r=0, t=40, b=0),
            xaxis=dict(showgrid=False),
            yaxis=dict(
                showgrid=True, 
                gridcolor='rgba(255,255,255,0.1)', 
                tickformat="$,.2f",
                range=[y_min, y_max]
            )
        )
        st.plotly_chart(fig_price, use_container_width=True)
        
    with col_chart2:
        # Volume Distribution Histogram
        fig_vol = go.Figure()
        fig_vol.add_trace(go.Bar(
            x=df['window_start'], 
            y=df['total_volume'],
            marker_color='#FCD535',
            name='Volume'
        ))
        fig_vol.update_layout(
            title="Trading Volume Distribution",
            plot_bgcolor='rgba(0,0,0,0)',
            paper_bgcolor='rgba(0,0,0,0)',
            margin=dict(l=0, r=0, t=40, b=0),
            xaxis=dict(showgrid=False),
            yaxis=dict(showgrid=True, gridcolor='rgba(255,255,255,0.1)')
        )
        st.plotly_chart(fig_vol, use_container_width=True)
        
else:
    st.info("Awaiting initial data stream execution...")

# 6. Auto-Refresh Trigger
time.sleep(0.5)
st.rerun()