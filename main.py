import pandas as pd
from collections import deque
from queue import Queue
from decouple import config
from binance.client import Client
from concurrent.futures import ThreadPoolExecutor, as_completed
from binance import ThreadedWebsocketManager
from threading import Event
from threading import Lock
from threading import Thread
from telegram import Bot
import requests

import traceback

from datetime import datetime
import time

import math
from decimal import Decimal, ROUND_DOWN

API_KEY = config("API_KEY")
API_SECRET = config("API_SECRET")

TOKEN_TELEGRAM = config("TOKEN_TELEGRAM")
CHAT_ID_TELEGRAM = config("CHAT_ID_TELEGRAM")

INTERVAL = Client.KLINE_INTERVAL_5MINUTE
TIEMPO_MAXIMO_ENTRADA = 4*60   # 10minutos

USD = "USDC"
TAKE_PROFIT_PCT = 0.001
MAX_POSICIONES = 1

usdc = 20

velas_memoria = {}

symbols_lock = Lock()

conn_key = None

posiciones_abiertas = set()
symbols_socket = set()

posiciones = {}
ultima_vela_operada = {}

ultimo_refresh = 0
SIMBOLOS_HABILITADOS = set()
INFO_SIMBOLOS = {}

colaMsg = Queue()

client = Client(API_KEY, API_SECRET)
client.API_URL = "https://demo-api.binance.com/api"

def esperar_hasta_siguiente_intervalo(intervalo_minutos):
    ahora = datetime.now()

    segundos_restantes = (
        (intervalo_minutos - ahora.minute % intervalo_minutos) * 60
        - ahora.second
        - ahora.microsecond / 1_000_000
    )

    if segundos_restantes <= 0:
        segundos_restantes += intervalo_minutos * 60

    print(f"Esperando {segundos_restantes:.2f} segundos...")

    time.sleep(segundos_restantes + 1)

def actualizar_exchange_info():
    global ultimo_refresh
    global SIMBOLOS_HABILITADOS
    global INFO_SIMBOLOS

    if time.time() - ultimo_refresh < 86400:
        return

    info = client.get_exchange_info()

    simbolos = set()
    informacion = {}

    for s in info["symbols"]:

        if (
            s["status"] != "TRADING"
            or "MARKET" not in s["orderTypes"]
            or not s["symbol"].endswith("USDC")
        ):
            continue

        simbolos.add(s["symbol"])

        # Guardamos TODO el objeto
        informacion[s["symbol"]] = s

    SIMBOLOS_HABILITADOS = simbolos
    INFO_SIMBOLOS = informacion

    ultimo_refresh = time.time()

def cargar_velas_iniciales(symbols):
    for symbol in symbols:

        try:
            klines = client.get_klines(
                symbol=symbol,
                interval=INTERVAL,
                limit=4
            )

            klines.pop()
            
            velas = deque(maxlen=3)

            for k in klines:

                velas.append({
                    "open_time": k[0],
                    "open": float(k[1]),
                    "high": float(k[2]),
                    "low": float(k[3]),
                    "close": float(k[4]),
                    "volume": float(k[5])
                })
            with symbols_lock:
                velas_memoria[symbol] = velas
        except Exception as e:
            print(f"Error cargando {symbol}: {e}")
            continue

def actualizar_vela(symbol, kline):
    with symbols_lock:
        velas_memoria[symbol].append({
            "open_time": kline["t"],
            "open": float(kline["o"]),
            "high": float(kline["h"]),
            "low": float(kline["l"]),
            "close": float(kline["c"]),
            "volume": float(kline["v"])
        })
    
def obtener_top20_monedas():
        
    tickers = client.get_ticker()

    monedas = []

    for t in tickers:
        
        symbol = t["symbol"]
        
        if symbol not in SIMBOLOS_HABILITADOS:
            continue

        #Solo monedas usdc
        if not symbol.endswith("USDC"):
            continue

        #Solo sobreviven las que negociaron más de un millón de USDC.
        if float(t["quoteVolume"]) < 1_00_000:
            continue
        
        #Así eliminas monedas prácticamente planas.
        if float(t["priceChangePercent"]) < 3:
            continue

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

def actualizar_top20():

    global symbols_socket

    monedas = obtener_top20_monedas()

    imprimir(monedas)

    nuevo_top20 = {
        moneda["symbol"]
        for moneda in monedas
    }

    nuevos_symbols = nuevo_top20 | posiciones_abiertas
    
    agregados = nuevos_symbols - symbols_socket
    eliminados = symbols_socket - nuevos_symbols

    if agregados or eliminados:
        
        cargar_velas_iniciales(agregados)
        
        with symbols_lock:
            for symbol in eliminados:
                velas_memoria.pop(symbol, None)

            symbols_socket = nuevos_symbols

        restart_socket()

#Paso 1. Crear una función que analice un símbolo

def analizar_moneda(symbol,close,open_time,open_price, volume):

    try:
        
        if simbolo_esta_bloqueado(symbol,open_time):
            return False
        
        with symbols_lock:
            velas = velas_memoria.get(symbol)
            if velas is None:
                return False
            ultimas_3 = list(velas)


        # Necesitamos 3 velas cerradas
        if len(ultimas_3) < 3:
            return False
        
        # 1. Tres velas verdes
        tres_verdes = all(
            vela["close"] > vela["open"]
            for vela in ultimas_3
        )
        
        # Calcular el cambio de la vela
        cambios = [
            ((v["close"] - v["open"]) / v["open"]) * 100
            for v in ultimas_3
        ]
        
        velas_fuertes = all(c > 0.1 for c in cambios)

        #El máximo de las tres velas
        maximo = max(v["high"] for v in ultimas_3)
        
        # Tiempo transcurrido de la vela actual
        tiempo_transcurrido = (
            time.time() * 1000 - open_time
        ) / 1000  
        
         # Volumen promedio de las ultimas tres velas cerradas
        vol_promedio = (
            sum(v["volume"] for v in ultimas_3)
            / len(ultimas_3)
        )
        
        if tiempo_transcurrido > TIEMPO_MAXIMO_ENTRADA:
            
            # Tamaño de la vela
            cambio_actual = (
                (close - open_price)
                / open_price
            ) * 100 
            
           
            
            if tres_verdes and velas_fuertes:
                print("Tiempo máximo")
                print(f"Moneda {symbol}")
                print(f"Cambios % {cambios}")
                print(f"Máximo {close > maximo * 1.0015} Close {close} Máximo {maximo * 1.0015}")
                print(f"Cambio {cambio_actual < 0.5} {cambio_actual}")
                print(f"Volumen {volume > vol_promedio} Volumen {volume} Volumen promedio {vol_promedio}")
                imprimir(ultimas_3)
                print("=================")
            return tres_verdes and velas_fuertes and close > maximo * 1.0015 and cambio_actual < 0.5 and volume > vol_promedio
        else:
            if tres_verdes and velas_fuertes:
                print(f"Moneda {symbol}")
                print(f"Cambios % {cambios}")
                print(f"Máximo {close > maximo} Close {close} Máximo {maximo}")
                imprimir(ultimas_3)
                print("=================")
            return tres_verdes and velas_fuertes and close > maximo and volume > vol_promedio

    except Exception as e:
        print("Error:", e.with_traceback())
        enviar_mensaje_telegram("App detenida")
        return None
        #pass

def bloquear_simbolo_hasta_cierre(symbol, open_time):
    ultima_vela_operada[symbol] = open_time

def simbolo_esta_bloqueado(symbol, open_time):
    return ultima_vela_operada.get(symbol) == open_time

def liberar_simbolo_si_cerro(symbol, open_time):
    if ultima_vela_operada.get(symbol) == open_time:
        ultima_vela_operada.pop(symbol)

def actualizar_simbolos(symbol): 
    
    global posiciones_abiertas 
    
    with symbols_lock:
        
        if len(posiciones_abiertas ) >= MAX_POSICIONES:
            return       

        if symbol not in posiciones_abiertas :
            posiciones_abiertas.add(symbol) 

def remove_symbol(symbol):
    with symbols_lock:
        if symbol in  posiciones_abiertas:
            posiciones_abiertas.remove(symbol)


def capital_por_operacion():
    return usdc / MAX_POSICIONES

def calcular_comision(balance):
    return float(balance * 0.001)

def stop_loss(precio_actual):
    
    distancia_al_stop_loss = precio_actual * 0.003
    
    return precio_actual - distancia_al_stop_loss

def take_profit(
    capital_gastado,
    cantidad_vendible,
    comision_compra=0.001,
    comision_venta=0.001,
    ganancia=0.001
):
    
    costo_real = capital_gastado * (1 + comision_compra)

    objetivo = costo_real * (1 + ganancia)

    precio = objetivo / (
        cantidad_vendible * (1 - comision_venta)
    )

    return precio

def ajustar_quote_order_qty(symbol, cantidad):

    info = INFO_SIMBOLOS[symbol]

    precision = info["quoteAssetPrecision"]

    print(f"Precisión {precision}")
    
    formato = Decimal(
        "1." + "0"*precision
    )
    
    print(f"Formato {formato}")

    cantidad = Decimal(str(cantidad))

    cantidad = cantidad.quantize(
        formato,
        rounding=ROUND_DOWN
    )
    
    print(f"Cantidad {format(cantidad, 'f')}")

    return format(cantidad, "f")

def ajustar_cantidad_stepSize(symbol,cantidad):
    
    info = INFO_SIMBOLOS[symbol]

    lot_filter = next(
        f for f in info["filters"]
        if f["filterType"] in ["LOT_SIZE", "MARKET_LOT_SIZE"]
    )
    
    print(f"Filtro {lot_filter}")

    step = Decimal(lot_filter["stepSize"])
    min_qty = Decimal(lot_filter["minQty"])
    max_qty = Decimal(lot_filter["maxQty"])

    cantidad = Decimal(str(cantidad))

    # Ajustar al múltiplo permitido
    cantidad_ajustada = (
        cantidad // step
    ) * step

    # Normalizar decimales
    cantidad_ajustada = cantidad_ajustada.quantize(
        step,
        rounding=ROUND_DOWN
    )
    
    print(f"Ajsute {format(cantidad_ajustada, 'f')}")

    # Validar mínimo permitido
    if cantidad_ajustada < min_qty:
        raise ValueError(
            f"Cantidad {cantidad_ajustada} menor que minQty {min_qty}"
        )

    # Validar máximo permitido
    if cantidad_ajustada > max_qty:
        raise ValueError(
            f"Cantidad {cantidad_ajustada} mayor que maxQty {max_qty}"
        )


    return format(cantidad_ajustada, 'f')

def comprar(symbol):
    # Aquí verificas tu estrategia
    global usdc
    print(usdc)
    order = client.order_market_buy(
        symbol=symbol,
        quoteOrderQty=ajustar_quote_order_qty(symbol,usdc)
    )
    activo_base = symbol.replace("USDC", "")  # o usa exchangeInfo para obtenerlo
    
    precio = float(order["fills"][0]["price"])
    capital_invertido = float(order["cummulativeQuoteQty"])
    cantidad = float(order["executedQty"])
    comision = sum(
        float(fill["commission"])
        for fill in order["fills"]
        if fill["commissionAsset"] == activo_base
    )  
    cantidad_neta = (cantidad - comision)
    cantidad_vendible = ajustar_cantidad_stepSize(symbol,cantidad=cantidad_neta)
    usdc = usdc - capital_invertido
    #precio_real = capital_invertido / cantidad_neta
    
    posiciones[symbol] = {
        "precio_compra": precio,
        "cantidad": cantidad,
        "cantidad_neta": cantidad_neta,
        "cantidad_vendible": cantidad_vendible,
        "capital_invertido": capital_invertido,
        "capital_disponible": usdc,
        "take_profit": take_profit(capital_gastado=capital_invertido,cantidad_vendible=float(cantidad_vendible)),
        "stop_loss": stop_loss(precio_actual=precio),
        "fecha_compra": datetime.now(),
        #"estado": "ABIERTA"
    }
    
    enviar_mensaje_telegram(
        f"===COMPRA REALIZADA=== \n "
        f"Precio de compra: {symbol} \n "
    )
    
    print(order)
    print(posiciones)
    

def vender(symbol, precio,perdida):
    
    venta_realizada = False
    
    if symbol in posiciones:

        posicion = posiciones[symbol]

        if precio >= posicion["take_profit"]:
            
            precio_promedio = estimar_precio_promedio_venta(symbol, float(posicion['cantidad_vendible']))
            print(precio_promedio)
            
            if(precio_promedio['precio_promedio'] >= posicion["take_profit"] and precio_promedio['liquidez_completa']):
                print("Vender por Take Profit")
                venta_realizada = True

        elif precio <= posicion["stop_loss"] and perdida:
            print("Vender por Stop Loss")
            venta_realizada = True
            
    if venta_realizada:
        global usdc
        
        order = client.order_market_sell(
            symbol=symbol,
            quantity=posicion["cantidad_vendible"]
        )
        
        usdc_neto = (
            float(order["cummulativeQuoteQty"])
            - float(order["fills"][0]["commission"])
        )
        
        print(order)
        
        usdc = usdc + usdc_neto
        
        del posiciones[symbol]
        remove_symbol(symbol)
        
        enviar_mensaje_telegram(
            f"===VENTA REALIZADA=== \n "
            f"Balance: {usdc} \n "
        )

def estimar_precio_promedio_venta(symbol, cantidad):

    book = client.get_order_book(
        symbol=symbol,
        limit=100
    )

    cantidad_restante = float(cantidad)

    importe_total = 0.0

    for precio, volumen in book["bids"]:

        precio = float(precio)
        volumen = float(volumen)

        vendido = min(
            cantidad_restante,
            volumen
        )

        importe_total += vendido * precio

        cantidad_restante -= vendido

        if cantidad_restante <= 0:
            break

    cantidad_vendida = cantidad - cantidad_restante

    if cantidad_vendida == 0:
        return None

    precio_promedio = (
        importe_total
        /
        cantidad_vendida
    )

    return {
        "precio_promedio": precio_promedio,
        "importe_total": importe_total,
        "cantidad_vendida": cantidad_vendida,
        "cantidad_faltante": cantidad_restante,
        "liquidez_completa": cantidad_restante == 0
    }
        
def restart_socket():
    
    global conn_key

    with symbols_lock:
        
        symbols = symbols_socket.copy()
        streams = [
            f"{symbol.lower()}@kline_{INTERVAL}"
            for symbol in symbols
        ]

    if conn_key:
        twm.stop_socket(conn_key)

    if not streams:
        conn_key = None
        return

    conn_key = twm.start_multiplex_socket(
        callback=recibir_mensaje,
        streams=streams
    )

def recibir_mensaje(msg):
    colaMsg.put(msg)

def procesar(msg):
    
    try:
        data = msg["data"]
        kline = data["k"]
        symbol = data["s"]
        
        open_time = kline["t"]
        close = float(kline["c"])
        open_price = float(kline["o"])
        high = float(kline["h"])
        low = float(kline["l"])
        volume = float(kline["v"])
        
        if symbol in posiciones:
            print(
                f"{symbol} "
                f"O:{open_price} "
                f"H:{high} "
                f"L:{low} "
                f"C:{close} "
                f"V:{volume}"
            )
            print(posiciones[symbol])
        
        if len(posiciones) < MAX_POSICIONES:
            if analizar_moneda(symbol,close, open_time, open_price, volume):
                actualizar_simbolos(symbol)   
                comprar(symbol)
        if symbol in posiciones:
            vender(symbol,close,False)
            bloquear_simbolo_hasta_cierre(symbol,open_time)
         
        if not kline["x"]:
            return
        
        liberar_simbolo_si_cerro(symbol,open_time)
        actualizar_vela(symbol,kline)
        
                
        
    except Exception as e:
        print("Error:", e.with_traceback())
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
    
    try:

        requests.post(
            url,
            json={
                "chat_id": CHAT_ID_TELEGRAM,
                "text": mensaje
            },
            timeout=10
        )

    except Exception:

        pass
    
def procesar_cola():

    while True:
        
        msg = colaMsg.get()

        try:
            procesar(msg)

        except Exception as e:
            print(f"Error procesando mensaje: {e}")
            traceback.print_exc()

            enviar_mensaje_telegram(
                f"Error en procesar:\n{type(e).__name__}\n{e}"
            )

        finally:
            colaMsg.task_done()

Thread(
    target=procesar_cola,
    daemon=True
).start()

while True:
    
    try:

        esperar_hasta_siguiente_intervalo(5)

        actualizar_exchange_info()

        actualizar_top20()

    except Exception as e:

        print(e)

        enviar_mensaje_telegram(
            f"Error ciclo principal\n{e}"
        )

        time.sleep(10)