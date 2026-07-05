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
    t["symbol"]
    for t in tickers
    if t["symbol"].endswith("USDC")
]

resultados = []

for symbol in usd_pairs:

    try:
        # 12 velas de 5 minutos = 1 hora
        klines = client.get_klines(
            symbol=symbol,
            interval=Client.KLINE_INTERVAL_5MINUTE,
            limit=12
        )

        precio_inicial = float(klines[0][1])      # Open primera vela
        precio_actual = float(klines[-1][4])      # Close última vela

        cambio = ((precio_actual - precio_inicial) / precio_inicial) * 100

        volumen = sum(float(k[5]) for k in klines)

        resultados.append({
            "symbol": symbol,
            "change": cambio,
            "volume": volumen
        })

    except Exception as e:
        print("Error:", e.with_traceback())
        #pass

# Ordenar por mayor subida
resultados.sort(key=lambda x: x["change"], reverse=True)

for r in resultados[:20]:
    print(
        f"{r['symbol']:15}"
        f"{r['change']:7.2f}%   "
        f"Vol:{r['volume']:.0f}"
    )