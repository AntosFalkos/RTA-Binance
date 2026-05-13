import streamlit as st
import pandas as pd
import time
import plotly.express as px
from sqlalchemy import create_engine

st.set_page_config(page_title="RTA Crypto Dashboard", layout="wide")
st.title("Live BTC/USDT Dashboard 🚀")

# 1. Łączymy się z bazą
db_url = 'postgresql://twoj_user:twoje_haslo@localhost:5432/crypto_db'
engine = create_engine(db_url)

# 2. Puste miejsce na wykresy
placeholder = st.empty()

while True:
    try:
        query = "SELECT * FROM btc_metrics ORDER BY window_start DESC LIMIT 60"
        df = pd.read_sql(query, engine)
        
        if not df.empty:
            df = df.sort_values(by="window_start") 
            
            with placeholder.container():
                col1, col2 = st.columns(2)
                
                with col1:
                    st.subheader("Średnia Cena BTC/USDT")
                    fig_price = px.line(df, x='window_start', y='avg_price', markers=True)
                    fig_price.update_xaxes(title_text='Czas')
                    fig_price.update_yaxes(title_text='Cena ($)')
                    
                    # KLUCZOWA ZMIANA: Doklejamy aktualny czas do klucza!
                    st.plotly_chart(fig_price, use_container_width=True, key=f"price_chart_{time.time()}")
                    
                with col2:
                    st.subheader("Wolumen Transakcji (Suma)")
                    fig_vol = px.bar(df, x='window_start', y='total_volume')
                    fig_vol.update_xaxes(title_text='Czas')
                    fig_vol.update_yaxes(title_text='Ilość BTC')
                    
                    # KLUCZOWA ZMIANA: Doklejamy aktualny czas do klucza!
                    st.plotly_chart(fig_vol, use_container_width=True, key=f"vol_chart_{time.time()}")
        else:
            st.warning("Baza danych jest pusta. Uruchom spark_processor.py!")
            
        time.sleep(2) 
        
    except Exception as e:
        st.error(f"Czekam na uruchomienie bazy lub tabelę... ({e})")
        time.sleep(3)