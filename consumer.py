from kafka import KafkaConsumer
import json
import pandas as pd
from statsmodels.tsa.seasonal import seasonal_decompose
from sklearn.linear_model import LinearRegression
import matplotlib.pyplot as plt
import numpy as np
import os
from datetime import datetime

# Kafka Consumer setup
consumer = KafkaConsumer(
    'stock_prices',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

prices = []

# Parameters
PERIOD = 2               # small for quick test
MIN_OBS = PERIOD * 2
PLOT_DIR = "plots"
os.makedirs(PLOT_DIR, exist_ok=True)

for message in consumer:
    data = message.value
    prices.append([data['time'], data['price']])

    if len(prices) >= MIN_OBS:
        df = pd.DataFrame(prices, columns=['Date', 'Close'])
        df['Date'] = pd.to_datetime(df['Date'])
        df = df.sort_values('Date')

        # Decomposition: Cyclic, Seasonal, Random
        try:
            result = seasonal_decompose(df['Close'], model='additive', period=PERIOD)
            
            # Save decomposition plot
            fig = result.plot()
            plot_filename = os.path.join(PLOT_DIR, f"decomposition_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png")
            fig.savefig(plot_filename)
            plt.close(fig)
            print(f"Saved decomposition plot to {plot_filename}")

        except ValueError as e:
            print(f"Skipping decomposition: {e}")
            continue

        # Prediction using Linear Regression
        df['Minutes'] = (df['Date'] - df['Date'].min()).dt.total_seconds() / 60
        X = df[['Minutes']]
        y = df['Close']

        model = LinearRegression()
        model.fit(X, y)

        future_minutes = np.array(range(int(df['Minutes'].max()) + 1,
                                        int(df['Minutes'].max()) + PERIOD + 1)).reshape(-1, 1)
        predictions = model.predict(future_minutes)

        # Map predictions to timestamps
        future_times = [df['Date'].max() + pd.Timedelta(minutes=int(m)) for m in range(1, PERIOD + 1)]
        pred_df = pd.DataFrame({"Time": future_times, "Predicted": predictions})

        # Find min and max predicted values with timestamps
        min_row = pred_df.loc[pred_df['Predicted'].idxmin()]
        max_row = pred_df.loc[pred_df['Predicted'].idxmax()]

        print(f"Predicted Low: {min_row['Predicted']:.2f} at {min_row['Time']}")
        print(f"Predicted High: {max_row['Predicted']:.2f} at {max_row['Time']}")
    else:
        print(f"Waiting for more data... ({len(prices)}/{MIN_OBS} points collected)")
