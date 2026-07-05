import pandas as pd
from decouple import config
from binance.client import Client
from concurrent.futures import ThreadPoolExecutor, as_completed
from binance import ThreadedWebsocketManager

from datetime import datetime
import time

API_KEY = config("API_KEY")
API_SECRET = config("API_SECRET")
USD = "USDC"

client = Client(API_KEY, API_SECRET)

#Obtener la lista de simbolos
exchange_info = client.get_exchange_info()

symbols = []

#Lista de simbolos disponibles
for s in exchange_info["symbols"]:

    if s["status"] == "TRADING" and s["quoteAsset"] == USD:
        symbols.append(s["symbol"])

print(f"Total de pares disponibles: {len(symbols)}")
print(symbols[:20])


streams = [
    f"{symbol.lower()}@kline_5m"
    for symbol in symbols
]

print(f"Streams: {len(streams)}")

#Paso 1. Crear una función que analice un símbolo

def analizar_moneda(symbol):

    try:
        # 12 velas de 5 minutos = 1 hora
        klines = client.get_klines(
            symbol=symbol,
            interval=Client.KLINE_INTERVAL_5MINUTE,
            limit=12
        )

        columnas = [
        "open_time", "open", "high", "low", "close", "volume",
        "close_time", "quote_asset_volume", "num_trades",
        "taker_buy_base", "taker_buy_quote", "ignore"
        ]

        df = pd.DataFrame(klines, columns=columnas)

        # Convertir columnas numéricas
        columnas_numericas = ["open", "high", "low", "close", "volume"]
        df[columnas_numericas] = df[columnas_numericas].astype(float)

        precio_inicial = df.iloc[0]["open"]
        precio_actual = df.iloc[-1]["close"]

        cambio = ((precio_actual - precio_inicial) / precio_inicial) * 100

        volumen = df["volume"].sum()

        ultimo_close = df.iloc[-1]["close"]
        maximo_anterior = df.iloc[:-1]["high"].max()

        return {
            "symbol": symbol,
            "change": cambio,
            "volume": volumen,
            "breakout": ultimo_close > maximo_anterior
        }

    except Exception as e:
        print("Error:", e.with_traceback())
        return None
        #pass

def ejecutar_analisis():
    #Paso 2. Ejecutar muchas consultas en paralelo

    resultados = []

    with ThreadPoolExecutor(max_workers=20) as executor:

        futures = {
            executor.submit(analizar_moneda, symbol): symbol
            for symbol in symbols
        }

        for future in as_completed(futures):

            resultado = future.result()

            if resultado:
                resultados.append(resultado)
                
    #Paso 3. Filtrar oportunidades

    resultados.sort(key=lambda x: x["change"], reverse=True)

    for r in resultados[:20]:
        print(
            f"{r['symbol']:15}"
            f"{r['change']:7.2f}%   "
            f"Vol:{r['volume']:.0f} "
            f"{r['breakout']}"
        )
    
def procesar(msg):
    data = msg["data"]
    kline = data["k"]
    # La vela aún no ha cerrado
    if not kline["x"]:
        return
    symbol = data["s"]
    open_price = float(kline["o"])
    high = float(kline["h"])
    low = float(kline["l"])
    close = float(kline["c"])
    volume = float(kline["v"])
    print(
        f"{symbol} "
        f"O:{open_price} "
        f"H:{high} "
        f"L:{low} "
        f"C:{close} "
        f"V:{volume}"
    )
    # Ejecutar estrategia
    
    resultados = []
    
    resultados.append(analizar_moneda(symbol))
    
    resultados.sort(key=lambda x: x["change"], reverse=True)

    for r in resultados[:20]:
        print(
            f"{r['symbol']:15}"
            f"{r['change']:7.2f}%   "
            f"Vol:{r['volume']:.0f} "
            f"{r['breakout']}"
        )

twm = ThreadedWebsocketManager(
    api_key=API_KEY,
    api_secret=API_SECRET
)
twm.start()
twm.start_multiplex_socket(
    callback=procesar,
    streams=streams
)
twm.join()
    