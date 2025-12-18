import time
import json
import requests
from kafka import KafkaProducer

# Configuración (puedes cambiar por variables de entorno si quieres)
BOOTSTRAP = "kafka-1:9092"   # nombre del servicio en la red de Docker
TOPIC = "btc_eur"
SYMBOL = "BTCEUR"
POLL_SECONDS = 10            # cada cuántos segundos enviar

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    linger_ms=50
)

def fetch_24h_ticker(symbol: str):
    url = "https://api.binance.com/api/v3/ticker/24hr"
    params = {"symbol": symbol}
    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    return r.json()

def normalize_24h(d: dict):
    # Campos relevantes del 24hr ticker de Binance
    return {
        "symbol": d["symbol"],
        "price": float(d["lastPrice"]),
        "open": float(d["openPrice"]),
        "high": float(d["highPrice"]),
        "low": float(d["lowPrice"]),
        "volume": float(d["volume"]),
        "quote_volume": float(d["quoteVolume"]),
        "count": int(d["count"]),
        "ts": int(time.time() * 1000)  # timestamp en milisegundos (epoch ms)
    }

def main():
    while True:
        try:
            raw = fetch_24h_ticker(SYMBOL)
            msg = normalize_24h(raw)
            producer.send(TOPIC, msg)
            producer.flush()
            print("Sent:", msg)
            time.sleep(POLL_SECONDS)
        except Exception as e:
            print("Error:", e)
            time.sleep(5)

if __name__ == "__main__":
    main()