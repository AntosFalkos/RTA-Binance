import os
import json
import time
import logging
import websocket
from kafka import KafkaProducer
from kafka.errors import KafkaError

# 1. Production-grade logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s'
)
logger = logging.getLogger(__name__)

# 2. Environment variables for flexible deployment (Docker vs Local)
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = "crypto_trades"

def create_kafka_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            retries=5  # Resiliency: Retry sending on transient network errors
        )
        return producer
    except Exception as e:
        logger.error(f"Failed to connect to Kafka Broker at {KAFKA_BROKER}: {e}")
        raise

producer = create_kafka_producer()

def on_message(ws, message):
    try:
        data = json.loads(message)
        # Extracting relevant fields: price, quantity, timestamp
        payload = {
            'price': float(data['p']),
            'volume': float(data['q']),
            'timestamp': data['E']
        }
        
        producer.send(TOPIC_NAME, value=payload)
        logger.info(f"Event published -> Price: {payload['price']}, Volume: {payload['volume']}")
    except Exception as e:
        logger.error(f"Error processing websocket message: {e}")

def on_error(ws, error):
        logger.error(f"WebSocket Error encountered: {error}")

def on_close(ws, close_status_code, close_msg):
    logger.warning("WebSocket connection to Binance closed.")

def on_open(ws):
    logger.info("Successfully connected to Binance WebSocket API.")

def run_pipeline():
    ws_url = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    
    # Fault Tolerance: Infinite loop for automatic reconnection
    while True:
        logger.info("Initializing WebSocket connection...")
        ws = websocket.WebSocketApp(
            ws_url,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close
        )
        
        ws.run_forever()
        
        # If the script reaches this point, the connection was dropped.
        logger.warning("Connection lost. Attempting to reconnect in 5 seconds...")
        time.sleep(5)

if __name__ == "__main__":
    try:
        run_pipeline()
    except KeyboardInterrupt:
        logger.info("Graceful shutdown initiated by user...")
    finally:
        producer.close()
        logger.info("Kafka producer closed successfully.")