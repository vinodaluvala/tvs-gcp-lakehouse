import pandas as pd
import numpy as np

rows = 1000000

data = {
"customer_id": np.random.randint(1, 100000, rows),
"name": np.random.choice(["John","Mary","David","Ravi","Anita"],rows),
"email": np.random.choice(["good@email.com","bademail",""],rows),
"phone": np.random.randint(6000000000, 9999999999, rows, dtype=np.int64),
"city": np.random.choice(["Hyderabad","Chennai","Delhi",""],rows),
"updated_at": pd.date_range("2024-01-01", periods=rows, freq="s")
}

df = pd.DataFrame(data)
df.to_csv("customers_raw.csv",index=False)