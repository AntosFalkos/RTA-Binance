import json
import websocket
from kafka import KafkaProducer

# 1. Konfiguracja połączenia z naszym "taśmociągiem" (Kafką)
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# 2. Co robimy, gdy przyjdzie nowa wiadomość z giełdy?
def on_message(ws, message):
    data = json.loads(message)
    # Binance wysyła dużo danych, my wyciągamy tylko to co nas interesuje:
    payload = {
        'price': float(data['p']),    # Cena transakcji
        'volume': float(data['q']),   # Ilość Bitcoinów
        'timestamp': data['E']        # Czas transakcji w milisekundach
    }
    
    # Wrzucamy paczkę na taśmociąg Kafki na "temat" (topic) o nazwie 'crypto_trades'
    producer.send('crypto_trades', value=payload)
    print(f"📦 Wysłano do Kafki: Cena={payload['price']}, Wolumen={payload['volume']}")

def on_error(ws, error):
    print(f"❌ Wystąpił błąd: {error}")

def on_close(ws, close_status_code, close_msg):
    print("🔌 Rozłączono z Binance")

# 3. Połączenie z darmowym strumieniem Binance dla pary BTC/USDT (Bitcoin do Dolara)
ws_url = "wss://stream.binance.com:9443/ws/btcusdt@trade"
ws = websocket.WebSocketApp(ws_url, 
                            on_message=on_message, 
                            on_error=on_error,
                            on_close=on_close)

print("🚀 Łączenie z giełdą Binance... Oczekiwanie na pierwsze transakcje...")
ws.run_forever()