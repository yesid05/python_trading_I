import pandas as pd
from decouple import config
from binance.client import Client
from concurrent.futures import ThreadPoolExecutor, as_completed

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
    
while True:

    ahora = datetime.now()

    segundos_restantes = (
        (5 - ahora.minute % 5) * 60
        - ahora.second
        - ahora.microsecond / 1_000_000
    )

    if segundos_restantes <= 0:
        segundos_restantes += 300

    time.sleep(segundos_restantes + 1)

    ejecutar_analisis()
    