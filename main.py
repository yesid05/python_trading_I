import pandas as pd
from decouple import config
from binance.client import Client
from concurrent.futures import ThreadPoolExecutor, as_completed
from binance import ThreadedWebsocketManager
from threading import Event
from threading import Lock
from ta.trend import MACD
from telegram import Bot
import requests

from datetime import datetime
import time

API_KEY = config("API_KEY")
API_SECRET = config("API_SECRET")

TOKEN_TELEGRAM = config("TOKEN_TELEGRAM")
CHAT_ID_TELEGRAM = config("CHAT_ID_TELEGRAM")

USD = "USDC"
TAKE_PROFIT_PCT = 0.01
MAX_POSICIONES = 1

usdc = 20
crypto = 0
posiciones = {}

hay_espacio = Event()
hay_espacio.set()

symbols_lock = Lock()

conn_key = None
symbolsSet = set()

client = Client(API_KEY, API_SECRET)

#Obtener la lista de simbolos
exchange_info = client.get_exchange_info()

def esperar_hasta_el_siguiente_5m():

    ahora = datetime.now()

    segundos_restantes = (
        (5 - ahora.minute % 5) * 60
        - ahora.second
        - ahora.microsecond / 1_000_000
    )

    if segundos_restantes <= 0:
        segundos_restantes += 300

    print(f"Esperando {segundos_restantes:.2f} segundos...")

    time.sleep(segundos_restantes + 1)
    
def obtener_top20_monedas():
        
    tickers = client.get_ticker()

    monedas = []

    for t in tickers:

        #Solo monedas usdc
        if not t["symbol"].endswith("USDC"):
            continue

        #Solo sobreviven las que negociaron más de un millón de USDC.
        if float(t["quoteVolume"]) < 1_000_000:
            continue
        
        #Así eliminas monedas prácticamente planas.
        #if float(t["priceChangePercent"]) < 3:
            #continue

        monedas.append({
            "symbol": t["symbol"],
            "change": float(t["priceChangePercent"]),
            "volume": float(t["quoteVolume"])
        })

    monedas.sort(
        key=lambda x: x["change"],
        reverse=True
    )
    
    return monedas[:20]

#Paso 1. Crear una función que analice un símbolo

def analizar_moneda(symbol):

    try:
        # 12 velas de 5 minutos = 1 hora
        klines = client.get_klines(
            symbol=symbol["symbol"],
            interval=Client.KLINE_INTERVAL_5MINUTE,
            limit=4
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
        
        # Ignorar la vela actual y quedarse con las últimas 3 cerradas
        ultimas_3 = klines[-4:-1]
        # Verificar si todas son verdes
        todas_verdes = all(float(k[4]) > float(k[1]) for k in ultimas_3)

        return {
            "symbol": symbol["symbol"],
            "change": symbol['change'],
            "volume": symbol['volume'],
            "green": todas_verdes
        }

    except Exception as e:
        print("Error:", e.with_traceback())
        enviar_mensaje_telegram("App detenida")
        return None
        #pass



def encontrar_oportunidades():
    #Paso 2. Ejecutar muchas consultas en paralelo

    resultados = []

    with ThreadPoolExecutor(max_workers=20) as executor:

        futures = {
            executor.submit(analizar_moneda, symbol): symbol
            for symbol in obtener_top20_monedas()
        }

        for future in as_completed(futures):

            resultado = future.result()

            if resultado:
                resultados.append(resultado)
                
    #Paso 3. Filtrar oportunidades

    resultados.sort(key=lambda x: x["change"], reverse=True)
    
    return resultados

def actualizar_simbolos(oportunidades): 
    
    global symbolsSet

    # Ya tengo 4 símbolos
    if len(symbolsSet) >= MAX_POSICIONES:
        return

    cambio = False
    
    with symbols_lock:
        
        if len(symbolsSet) >= MAX_POSICIONES:
            hay_espacio.clear() # Ya no hay espacio
            return

        for o in oportunidades:

            if not o["green"]:
                continue

            symbol = o["symbol"]

            if symbol not in symbolsSet:
                symbolsSet.add(symbol)
                cambio = True

            if len(symbolsSet) == MAX_POSICIONES:
                hay_espacio.clear() # Ya no hay espacio
                break

    if cambio:
        restart_socket()
    
    
    
def add_symbol(symbol):
    symbolsSet.add(symbol)
    restart_socket()

def remove_symbol(symbol):
    cambio = False

    with symbols_lock:
        if symbol in symbolsSet:
            symbolsSet.remove(symbol)
            cambio = True
            hay_espacio.set()

    if cambio:
        restart_socket()

def balance_usdc():
    return float(usdc)

def balance_crypto():
    return float(crypto)

def capital_por_operacion():
    return usdc / MAX_POSICIONES

def calcular_usdc_comprar(balance_cripto, precio):
    
    dinero_bruto_venta = balance_cripto * precio
    
    return float(dinero_bruto_venta - calcular_comision(dinero_bruto_venta))

def calcular_crypto_comprar(balance_usd, precio):
    
    dinero_para_comprar = balance_usd - calcular_comision(balance_usd)
    
    return float(dinero_para_comprar / precio)

def cantidad_comprar(precio_actual):
    
    return calcular_crypto_comprar(
            capital_por_operacion(),
            precio_actual
        )

def cantidad_vender(precio_actual):
    return calcular_usdc_comprar(
        balance_crypto(),
        precio_actual
    )

def calcular_comision(balance):
    return float(balance * 0.001)

def stop_loss(precio_actual):
    
    distancia_al_stop_loss = precio_actual * 0.003
    
    return precio_actual - distancia_al_stop_loss

def take_profit(precio_actual):
    return precio_actual / (1 - 0.001)**2

def comprar(symbol, precio):
    # Aquí verificas tu estrategia
    
    global crypto 
    crypto = cantidad_comprar(precio_actual=precio) 
    
    posiciones[symbol] = {
        "precio_compra": precio,
        "cantidad": crypto,
        #"capital_invertido": 5.0,
        "take_profit": take_profit(precio_actual=precio),
        "stop_loss": stop_loss(precio_actual=precio),
        "fecha_compra": datetime.now(),
        #"estado": "ABIERTA"
    }
    
    enviar_mensaje_telegram(
        f"===COMPRA REALIZADA=== \n "
        f"Precio de compra: {symbol} \n "
    )
    
    print(posiciones)
    

def vender(symbol, precio,perdida):
    
    venta_realizada = False
    
    if symbol in posiciones:

        posicion = posiciones[symbol]

        if precio >= posicion["take_profit"]:
            print("Vender por Take Profit")
            venta_realizada = True

        elif precio <= posicion["stop_loss"] and perdida:
            print("Vender por Stop Loss")
            venta_realizada = True
            
    if venta_realizada:
        global usdc
        usdc = cantidad_vender(precio_actual=precio)
        
        del posiciones[symbol]
        remove_symbol(symbol)
        
        enviar_mensaje_telegram(
            f"===VENTA REALIZADA=== \n "
            f"Balance: {usdc} \n "
        )
        
def restart_socket():
    
    global conn_key

    with symbols_lock:
        streams = [
            f"{s.lower()}@kline_5m"
            for s in symbolsSet
        ]

    if conn_key:
        twm.stop_socket(conn_key)

    if not streams:
        conn_key = None
        return

    conn_key = twm.start_multiplex_socket(
        callback=procesar,
        streams=streams
    )

def procesar(msg):
    
    try:
        data = msg["data"]
        kline = data["k"]
        symbol = data["s"]
        
        close = float(kline["c"])
        open_price = float(kline["o"])
        high = float(kline["h"])
        low = float(kline["l"])
        volume = float(kline["v"])
        print(
            f"{symbol} "
            f"O:{open_price} "
            f"H:{high} "
            f"L:{low} "
            f"C:{close} "
            f"V:{volume}"
        )
        print(f"USD {usdc}")
        print(f"Crypto {crypto}")
        print("=======================")
        
        # Si no tengo posición, evaluar compra
        if symbol not in posiciones:
            comprar(symbol, close)

        # Si ya tengo posición, evaluar venta
        else:
            vender(symbol, close,False)
            
        # La vela aún no ha cerrado    
        if not kline["x"]:
            return
        
        if symbol in posiciones:
            vender(symbol,close,False)
    except Exception as e:
        enviar_mensaje_telegram("App detenida")
    

twm = ThreadedWebsocketManager(
    api_key=API_KEY,
    api_secret=API_SECRET
)
twm.start()
    
def imprimir(oportunidades):
    for o in oportunidades:
        print(o)
        print("======================")

def enviar_mensaje_telegram(mensaje):
    
    url = f"https://api.telegram.org/bot{TOKEN_TELEGRAM}/sendMessage"

    

    requests.post(url, json={
        "chat_id": CHAT_ID_TELEGRAM,
        "text": mensaje
    })

while True:
    
    hay_espacio.wait()
    
    esperar_hasta_el_siguiente_5m()    

    oportunidades = encontrar_oportunidades()
    
    imprimir(oportunidades)
    
    actualizar_simbolos(oportunidades)