from kafka import KafkaProducer
import yfinance as yf
import json
import time
import datetime as dt

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

stock_symbol = "AAPL"

while True:
    try:
        data = yf.download(stock_symbol, period="1d", interval="1m", progress=False)
        
        if data.empty:
            print(f"No data received for {stock_symbol}. Skipping this cycle.")
            time.sleep(10)
            continue
        
        latest = data.tail(1).reset_index()
        
        price = float(latest['Close'].values[0])
        
        # Handle column name difference: 'Datetime' for intraday, 'Date' for daily
        timestamp_col = 'Datetime' if 'Datetime' in latest.columns else 'Date'
        timestamp = str(latest[timestamp_col].astype(str).values[0])

        message = {"symbol": stock_symbol, "price": price, "time": timestamp}
        producer.send("stock_prices", message)

        print(f"Sent: {message}")

    except Exception as e:
        print(f"Error: {e}")

    time.sleep(10)  # Wait before next fetch
