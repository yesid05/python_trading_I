from decouple import config
from binance.client import Client

API_KEY = config("API_KEY")
API_SECRET = config("API_SECRET")
USD = "USDC"

client = Client(API_KEY, API_SECRET)

# Obtiene estadísticas de todos los pares
tickers = client.get_ticker()

# Filtrar solo pares contra USDC (opcional)
usd_pairs = [
    t for t in tickers
    if t["symbol"].endswith(USD)
]

# Ordenar por mayor porcentaje de subida
top_gainers = sorted(
    usd_pairs,
    key=lambda x: float(x["priceChangePercent"]),
    reverse=True
)

# Mostrar los 10 primeros
for coin in top_gainers[:10]:
    print(
        f"{coin['symbol']}: "
        f"{coin['priceChangePercent']}% | "
        f"Precio: {coin['lastPrice']}"
    )

#Ignorar pares 
stablecoins = {"USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI"}

top_gainers = []

for t in tickers:
    symbol = t["symbol"]

    if not symbol.endswith("USDT"):
        continue

    base = symbol[:-4]  # Quita "USDT"

    if base in stablecoins:
        continue

    top_gainers.append(t)

top_gainers.sort(
    key=lambda x: float(x["priceChangePercent"]),
    reverse=True
)