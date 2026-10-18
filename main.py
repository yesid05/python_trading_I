import pandas as pd
from collections import deque
from queue import Queue
from decouple import config
from binance.client import Client
from concurrent.futures import ThreadPoolExecutor, as_completed
from binance import ThreadedWebsocketManager
from binance.exceptions import BinanceAPIException, BinanceOrderException, BinanceRequestException
from threading import Event
from threading import Lock
from threading import Thread
from telegram import Bot
import requests

import traceback

from datetime import datetime, timedelta
import time

import math
from decimal import Decimal,InvalidOperation, ROUND_DOWN

import json
import os

API_KEY = config("API_KEY")
API_SECRET = config("API_SECRET")

TOKEN_TELEGRAM = config("TOKEN_TELEGRAM")
CHAT_ID_TELEGRAM = config("CHAT_ID_TELEGRAM")

INTERVAL = Client.KLINE_INTERVAL_5MINUTE
TIEMPO_MAXIMO_ENTRADA = 4*60   # 10minutos
TIEMPO_MAXIMO_POSICION = 24 * 60 * 60

USD = "USDC"
TAKE_PROFIT_PCT = 0.001
MAX_POSICIONES = 1

ATR_PERIODO = 16
ATR_VALORES_MEMORIA = 4
ATR_PENDIENTE_MINIMA = 0.01

VELAS_MEMORIA = ATR_PERIODO + ATR_VALORES_MEMORIA

ARCHIVO_POSICION = "posicion_actual.json"

# ===============================================INITUSDC===========
# CONTROL DE GANANCIA DIARIA
# ==========================================================

GANANCIA_DIARIA_OBJETIVO = 0.05       # 1%
HORA_INICIO_DIA = 19                  # 19:00 Colombia
ARCHIVO_RESULTADO_DIARIO = "resultado_diario.json"

from zoneinfo import ZoneInfo

ZONA_COLOMBIA = ZoneInfo("America/Bogota")

RVOL = 1.20

resultado_diario = {}


usdc = 20

velas_memoria = {}
atr_memoria = {}
pendiente_atr_memoria = {}

symbols_lock = Lock()
socket_lock = Lock()

conn_key = None

posiciones_abiertas = set()
symbols_socket = set()

posiciones = {}
ultima_vela_operada = {}

ultimo_refresh = 0
SIMBOLOS_HABILITADOS = set()
INFO_SIMBOLOS = {}

ultimo_mensaje_ws = time.time()

colaMsg = Queue()

client = Client(API_KEY, API_SECRET)
client.API_URL = "https://demo-api.binance.com/api"

def obtener_dia_trading():
    """
    Devuelve el día de trading actual.

    El día comienza a las 19:00 hora de Colombia.

    Ejemplo:

    26/08 18:59 -> día de trading 25/08
    26/08 19:00 -> día de trading 26/08
    """

    ahora = datetime.now(ZONA_COLOMBIA)

    if ahora.hour < HORA_INICIO_DIA:
        ahora = ahora - timedelta(days=1)

    return ahora.strftime("%Y-%m-%d")

def actualizar_dia_trading():

    global resultado_diario

    dia_actual = obtener_dia_trading()

    dia_guardado = resultado_diario.get("dia")

    if dia_guardado is None:

        crear_nuevo_dia(dia_actual)

        return

    if dia_guardado == dia_actual:

        return

    # El día cambió.
    # Si hay posición abierta, NO cambiamos todavía.
    if posiciones:

        print(
            f"⏳ Nuevo día detectado, pero existe "
            f"una posición abierta."
        )

        print(
            f"Día anterior: {dia_guardado}"
        )

        print(
            f"Nuevo día: {dia_actual}"
        )

        return

    # No hay posición abierta.
    # Podemos comenzar el nuevo día.

    print(
        f"🌅 Comenzando nuevo día de trading: "
        f"{dia_actual}"
    )

    crear_nuevo_dia(dia_actual)


def crear_nuevo_dia(dia):

    global resultado_diario

    balance_actual = obtener_balance()

    resultado_diario = {
        "dia": dia,
        "balance_inicial": balance_actual,
        "ganancia_realizada": 0.0,
        "ganancia_porcentaje": 0.0,
        "objetivo_porcentaje": GANANCIA_DIARIA_OBJETIVO * 100,
        "objetivo_alcanzado": False,
        "operaciones_cerradas": 0
    }

    guardar_resultado_diario()

    print(
        f"🆕 Nuevo día de trading: {dia}"
    )

    print(
        f"💰 Balance inicial: "
        f"{balance_actual:.8f} USDC"
    )

    print(
        f"🎯 Objetivo: "
        f"{balance_actual * GANANCIA_DIARIA_OBJETIVO:.8f} USDC"
    )

    enviar_mensaje_telegram(
                f"🆕 Nuevo día de trading: {dia}\n\n"
                f"💰 Balance inicial: {balance_actual:.8f} {USD}\n"
                f"🎯 Objetivo: {balance_actual * GANANCIA_DIARIA_OBJETIVO:.8f} USDC"
            )

def guardar_resultado_diario():

    global resultado_diario

    try:

        archivo_temporal = (
            ARCHIVO_RESULTADO_DIARIO + ".tmp"
        )

        with open(
            archivo_temporal,
            "w",
            encoding="utf-8"
        ) as f:

            json.dump(
                resultado_diario,
                f,
                indent=4,
                ensure_ascii=False
            )

        os.replace(
            archivo_temporal,
            ARCHIVO_RESULTADO_DIARIO
        )

        print(
            f"💾 Resultado diario guardado en "
            f"{ARCHIVO_RESULTADO_DIARIO}"
        )

    except Exception as e:

        print(
            f"❌ Error guardando resultado diario: {e}"
        )

        enviar_mensaje_telegram(
            f"Error guardando resultado diario:\n{e}"
        )

def cargar_resultado_diario():

    global resultado_diario

    dia_actual = obtener_dia_trading()

    try:

        if not os.path.exists(
            ARCHIVO_RESULTADO_DIARIO
        ):

            print(
                "ℹ️ No existe resultado diario."
            )

            crear_nuevo_dia(dia_actual)

            return

        with open(
            ARCHIVO_RESULTADO_DIARIO,
            "r",
            encoding="utf-8"
        ) as f:

            datos = json.load(f)

        dia_guardado = datos.get("dia")

        if dia_guardado != dia_actual:

            print(
                f"🔄 Nuevo día de trading.\n"
                f"Anterior: {dia_guardado}\n"
                f"Actual: {dia_actual}"
            )

            crear_nuevo_dia(dia_actual)

            return

        resultado_diario = datos

        print(
            "♻️ Resultado diario restaurado:"
        )

        print(
            resultado_diario
        )
        
        if resultado_diario.get(
            "objetivo_alcanzado",
            False
        ):

            enviar_mensaje_telegram(
                "♻️ BOT REINICIADO\n\n"
                f"📅 Día de trading: "
                f"{resultado_diario.get('dia')}\n"
                f"💰 Ganancia acumulada: "
                f"{resultado_diario.get('ganancia_realizada', 0):.8f} USDC\n"
                f"📈 Rendimiento: "
                f"{resultado_diario.get('ganancia_porcentaje', 0):.4f}%\n\n"
                "🎯 El objetivo diario YA FUE ALCANZADO.\n"
                "🛑 No se realizarán nuevas compras.\n"
                "⏳ El bot esperará hasta el siguiente día de trading."
            )

        else:
            enviar_mensaje_telegram(
                "♻️ BOT REINICIADO\n\n"
                f"📅 Día de trading: "
                f"{resultado_diario.get('dia')}\n"
                f"💰 Ganancia acumulada: "
                f"{resultado_diario.get('ganancia_realizada', 0):.8f} USDC\n"
                f"📈 Rendimiento: "
                f"{resultado_diario.get('ganancia_porcentaje', 0):.4f}%"
            )

    except json.JSONDecodeError as e:

        print(
            f"❌ Archivo resultado diario corrupto: {e}"
        )

        enviar_mensaje_telegram(
            f"Archivo resultado diario corrupto:\n{e}"
        )

        crear_nuevo_dia(dia_actual)

    except Exception as e:

        print(
            f"❌ Error cargando resultado diario: {e}"
        )

        enviar_mensaje_telegram(
            f"Error cargando resultado diario:\n{e}"
        )

        crear_nuevo_dia(dia_actual)

def objetivo_diario_alcanzado():

    global resultado_diario

    dia_actual = obtener_dia_trading()

    # Seguridad:
    # si cambió el día, crear nuevo registro.
    if resultado_diario.get("dia") != dia_actual:

        #crear_nuevo_dia(dia_actual)

        return False

    return resultado_diario.get(
        "objetivo_alcanzado",
        False
    )

def registrar_ganancia_diaria(
    ganancia,
    dia_operacion
):

    global resultado_diario

    try:

        # La ganancia pertenece al día
        # en que se abrió la operación.
        if dia_operacion != resultado_diario.get("dia"):

            print(
                f"ℹ️ Ganancia de operación perteneciente "
                f"al día {dia_operacion}."
            )

            print(
                f"ℹ️ Día actualmente activo: "
                f"{resultado_diario.get('dia')}"
            )

        resultado_diario["ganancia_realizada"] += (
            float(ganancia)
        )

        balance_inicial = float(
            resultado_diario["balance_inicial"]
        )

        if balance_inicial > 0:

            resultado_diario[
                "ganancia_porcentaje"
            ] = (
                resultado_diario[
                    "ganancia_realizada"
                ]
                / balance_inicial
            ) * 100

        resultado_diario[
            "operaciones_cerradas"
        ] += 1

        objetivo = (
            balance_inicial
            * GANANCIA_DIARIA_OBJETIVO
        )

        objetivo_previamente_alcanzado = (
            resultado_diario.get(
                "objetivo_alcanzado",
                False
            )
        )

        if (
            resultado_diario["ganancia_realizada"]
            >= objetivo
        ):

            resultado_diario[
                "objetivo_alcanzado"
            ] = True

        guardar_resultado_diario()

        print(
            f"📊 Resultado diario\n"
            f"Ganancia: "
            f"{resultado_diario['ganancia_realizada']:.8f} USDC\n"
            f"Porcentaje: "
            f"{resultado_diario['ganancia_porcentaje']:.4f}%\n"
            f"Objetivo alcanzado: "
            f"{resultado_diario['objetivo_alcanzado']}"
        )

        # ==========================================
        # NOTIFICAR SOLO LA PRIMERA VEZ
        # ==========================================

        if (
            resultado_diario["objetivo_alcanzado"]
            and not objetivo_previamente_alcanzado
        ):

            notificar_objetivo_diario_alcanzado()

    except Exception as e:

        print(
            f"❌ Error registrando ganancia diaria: {e}"
        )

        enviar_mensaje_telegram(
            f"Error registrando ganancia diaria:\n{e}"
        )


def notificar_objetivo_diario_alcanzado():
    
    global resultado_diario

    try:
        dia = resultado_diario.get("dia")
        ganancia = resultado_diario.get(
            "ganancia_realizada",
            0.0
        )
        porcentaje = resultado_diario.get(
            "ganancia_porcentaje",
            0.0
        )
        operaciones = resultado_diario.get(
            "operaciones_cerradas",
            0
        )

        mensaje = (
            "🎯 OBJETIVO DIARIO ALCANZADO\n\n"
            f"📅 Día de trading: {dia}\n"
            f"💰 Ganancia: {ganancia:.8f} USDC\n"
            f"📈 Rendimiento: {porcentaje:.4f}%\n"
            f"🔄 Operaciones cerradas: {operaciones}\n\n"
            "🛑 El bot dejará de realizar nuevas compras.\n"
            "⏳ Esperará hasta el siguiente día de trading."
        )

        enviar_mensaje_telegram(mensaje)

    except Exception as e:

        print(
            f"❌ Error notificando objetivo diario: {e}"
        )


def esperar_hasta_siguiente_intervalo(intervalo_minutos):
    try:
        if not isinstance(intervalo_minutos, int):
            raise TypeError("❌ El intervalo debe ser un número.")

        if intervalo_minutos <= 0:
            raise ValueError("❌ El intervalo debe ser mayor que 0.")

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

    except TypeError as e:
        print(f"❌ Error de tipo: {e}")

    except ValueError as e:
        print(f"❌ Valor inválido: {e}")

    except OverflowError as e:
        print(f"❌ El intervalo es demasiado grande: {e}")

    except KeyboardInterrupt:
        print("\n❌ Espera interrumpida por el usuario.")

    except Exception as e:
        print(f"❌ Error inesperado en esperar_hasta_siguiente_intervalo({intervalo_minutos}): {e}")
        enviar_mensaje_telegram(f"Error inesperado en esperar_hasta_siguiente_intervalo({intervalo_minutos}): {e}")
        
def guardar_posicion():
    """
    Guarda la posición actualmente abierta.

    Si no hay posiciones, conserva el archivo
    y lo deja vacío como objeto JSON: {}.
    """

    try:

        archivo_temporal = ARCHIVO_POSICION + ".tmp"

        # ==========================================
        # NO HAY POSICIONES
        # ==========================================

        if not posiciones:

            datos = {}

            with open(
                archivo_temporal,
                "w",
                encoding="utf-8"
            ) as f:

                json.dump(
                    datos,
                    f,
                    indent=4,
                    ensure_ascii=False
                )

            # Reemplazo atómico
            os.replace(
                archivo_temporal,
                ARCHIVO_POSICION
            )

            print(
                f"💾 No hay posiciones. "
                f"Archivo {ARCHIVO_POSICION} vacío."
            )

            return

        # ==========================================
        # EXISTE UNA POSICIÓN
        # ==========================================

        # Como MAX_POSICIONES = 1,
        # solamente esperamos una posición.
        symbol, posicion = next(
            iter(posiciones.items())
        )

        datos = {
            "symbol": symbol,
            "posicion": posicion.copy()
        }

        with open(
            archivo_temporal,
            "w",
            encoding="utf-8"
        ) as f:

            json.dump(
                datos,
                f,
                indent=4,
                ensure_ascii=False
            )

        # Reemplazo atómico del archivo
        os.replace(
            archivo_temporal,
            ARCHIVO_POSICION
        )

        print(
            f"💾 Posición guardada en "
            f"{ARCHIVO_POSICION}"
        )

    except Exception as e:

        print(
            f"❌ Error guardando posición: {e}"
        )

        enviar_mensaje_telegram(
            f"Error guardando posición:\n{e}"
        )


def cargar_posicion():

    try:

        if not os.path.exists(ARCHIVO_POSICION):

            print(
                "ℹ️ No existe posición persistida."
            )

            return False

        with open(
            ARCHIVO_POSICION,
            "r",
            encoding="utf-8"
        ) as f:

            datos = json.load(f)

        symbol = datos.get("symbol")
        posicion = datos.get("posicion")

        """
        Si posteriormente quieres obtener la fecha legible:
        fecha = datetime.fromtimestamp(
            posicion["fecha_compra"] / 1000
        )

        print(fecha)
        Y si quieres saber cuánto tiempo lleva abierta:
        tiempo_abierta = (
            int(time.time() * 1000)
            - posicion["fecha_compra"]
        ) / 1000
        """

        if not symbol or not posicion:

            print(
                "⚠️ Archivo de posición vacío o inválido."
            )

            return False

        posiciones[symbol] = posicion

        # Importante:
        # restauramos también el símbolo como posición abierta.
        with symbols_lock:
            posiciones_abiertas.add(symbol)

        print(
            f"♻️ Posición restaurada: {symbol}"
        )

        print(
            posiciones[symbol]
        )

        enviar_mensaje_telegram(
            f"♻️ Posición restaurada al iniciar el programa:\n"
            f"{symbol}\n"
            f"Precio compra: {posicion['precio_compra']}"
        )
        
        return True

    except json.JSONDecodeError as e:

        print(
            f"❌ Archivo de posición corrupto: {e}"
        )

        enviar_mensaje_telegram(
            f"Archivo de posición corrupto:\n{e}"
        )

        return False

    except Exception as e:

        print(
            f"❌ Error cargando posición: {e}"
        )

        enviar_mensaje_telegram(
            f"Error cargando posición:\n{e}"
        )

        return False
 
def actualizar_exchange_info():
    global ultimo_refresh
    global SIMBOLOS_HABILITADOS
    global INFO_SIMBOLOS

    if time.time() - ultimo_refresh < 86400:
        return

    try:
        info = client.get_exchange_info()

        if not info or "symbols" not in info:
            raise ValueError("La respuesta de exchange_info no contiene 'symbols'")

        simbolos = set()
        informacion = {}

        for s in info["symbols"]:
            try:
                if (
                    s.get("status") != "TRADING"
                    or "MARKET" not in s.get("orderTypes", [])
                    or not s.get("symbol", "").endswith("USDC")
                ):
                    continue

                simbolos.add(s["symbol"])
                informacion[s["symbol"]] = s
            except BinanceAPIException as e:
                print("❌ Error de la API de Binance")
                print(f"Código: {e.code}")
                print(f"Mensaje: {e.message}")
                
                enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
                
                continue
            except BinanceRequestException as e:
                print(f"❌ Error de conexión con Binance: Symbol {s} Mensaje {e}")
            
                enviar_mensaje_telegram(f"Error de conexión con Binance: Symbol {s} Mensaje {e}")
                
                continue
            except (KeyError, TypeError) as e:
                print(f"❌ Error de datos: Symbol {s} Mensaje {e}")
            
                enviar_mensaje_telegram(f"Error de datos: Symbol {s} Mensaje {e}")
                
                continue

        # Solo actualizamos las variables globales si todo salió bien
        SIMBOLOS_HABILITADOS = simbolos
        INFO_SIMBOLOS = informacion
        ultimo_refresh = time.time()

        print(f"✅ Exchange info actualizado: {len(simbolos)} símbolos")

    except Exception as e:
        print(f"❌ Error inesperado en actualizar_exchange_info(): {e}")
        
        enviar_mensaje_telegram(f"Error inesperado en actualizar_exchange_info(): {e}")

def cargar_velas_iniciales(symbols):
    for symbol in symbols:
        try:
            klines = client.get_klines(
                symbol=symbol,
                interval=INTERVAL,
                limit=VELAS_MEMORIA + 1
            )

            if not klines:                
                print(f"⚠️ Error Binance no devolvió velas para {symbol}")
                
                enviar_mensaje_telegram(f"Error Binance no devolvió velas para {symbol}")
                
                continue

            # Eliminamos la última vela porque puede estar todavía abierta
            klines.pop()

            if len(klines) < VELAS_MEMORIA:                
                print(f"⚠️ Error No hay suficientes velas para {symbol}")
                
                enviar_mensaje_telegram(f"Error No hay suficientes velas para {symbol}")
                
                continue

            velas = deque(maxlen=VELAS_MEMORIA)

            for k in klines:
                velas.append({
                    "open_time": k[0],
                    "open": float(k[1]),
                    "high": float(k[2]),
                    "low": float(k[3]),
                    "close": float(k[4]),
                    "volume": float(k[5])
                })
                
            valores_atr = calcular_ultimos_atr(
                list(velas),
                ATR_PERIODO
            )

            pendiente = calcular_pendiente_valores(valores_atr)

            with symbols_lock:

                velas_memoria[symbol] = velas

                atr_memoria[symbol] = deque(
                    valores_atr,
                    maxlen=ATR_VALORES_MEMORIA
                )

                if pendiente is not None:
                    pendiente_atr_memoria[symbol] = pendiente

            print(
                f"✅ {symbol}\n"
                f"Velas: {len(velas)}\n{list(velas_memoria[symbol])}\n"
                f"ATR: {list(atr_memoria[symbol])}\n"
                f"Pendiente ATR: {pendiente_atr_memoria.get(symbol)}"
            )

        except BinanceAPIException as e:
            print("❌ Error de la API de Binance")
            print(f"Código: {e.code}")
            print(f"Mensaje: {e.message}")
            
            enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
            
            continue

        except BinanceRequestException as e:
            print(f"❌ Error de conexión con Binance: Symbol {symbol} Mensaje {e}")
            
            enviar_mensaje_telegram(f"Error de conexión con Binance: Symbol {symbol} Mensaje {e}")
            
            continue

        except (ValueError, TypeError, IndexError) as e:
            print(f"❌ Error de datos: Symbol {symbol} Mensaje {e}")
            
            enviar_mensaje_telegram(f"Error de datos: Symbol {symbol} Mensaje {e}")
            
            continue

        except Exception as e:
            print(f"❌ Error inesperado en cargar_velas_iniciales({symbol}): {e}")
            
            enviar_mensaje_telegram(f"Error inesperado en cargar_velas_iniciales({symbol}): {e}")
            
            continue

def actualizar_vela(symbol, kline):
    try:
        campos_requeridos = ["t", "o", "h", "l", "c", "v"]

        # Validar campos
        for campo in campos_requeridos:
            if campo not in kline:
                
                print(f"❌ Kline inválida para {symbol}: falta '{campo}'")
                
                enviar_mensaje_telegram(f"Kline inválida para {symbol}: falta '{campo}'")
                
                return

        # Preparar la vela
        try:
            vela = {
                "open_time": kline["t"],
                "open": float(kline["o"]),
                "high": float(kline["h"]),
                "low": float(kline["l"]),
                "close": float(kline["c"]),
                "volume": float(kline["v"])
            }
        except (TypeError, ValueError) as e:
            
            print(f"❌ Datos numéricos inválidos para {symbol}: {e}")
            
            enviar_mensaje_telegram(f"Datos numéricos inválidos para {symbol}: {e}")
            
            return

        # Modificar memoria de forma segura
        with symbols_lock:
            if symbol not in velas_memoria:
                
                print(f"❌ Símbolo no encontrado en velas_memoria: {symbol}")
                
                enviar_mensaje_telegram(f"Símbolo no encontrado en velas_memoria: {symbol}")
                
                return

            velas_memoria[symbol].append(vela)

    except Exception as e:
        print(f"❌ Error inesperado en actualizar_vela({symbol}): {e}")
        enviar_mensaje_telegram(f"Error inesperado en actualizar_vela({symbol}): {e}")

def obtener_top20_monedas():
    try:
        tickers = client.get_ticker()
    except Exception as e:
        
        print(f"❌ Error obteniendo tickers: {e}")
        
        enviar_mensaje_telegram(f"Error obteniendo tickers: {e}")
        
        return []

    monedas = []

    for t in tickers:
        try:
            symbol = t["symbol"]

            if symbol not in SIMBOLOS_HABILITADOS:
                continue

            # Solo monedas USDC
            if not symbol.endswith("USDC"):
                continue
            
            # Solo sobreviven las que negociaron más de 1 millón de USDC
            quote_volume = float(t["quoteVolume"])
            if quote_volume < 1_00_000:
                continue

            # Elimina monedas prácticamente planas
            price_change = float(t["priceChangePercent"])
            if price_change < 3:
                continue
            
            monedas.append({
                "symbol": symbol,
                "change": price_change,
                "volume": quote_volume
            })

        except KeyError as e:
            
            print(f"❌ Ticker con campo faltante: {e}. Ticker: {t}")
            
            enviar_mensaje_telegram(f"Ticker con campo faltante: {e}. Ticker: {t}")
            
            continue

        except (TypeError, ValueError) as e:
            
            print(f"❌ Ticker con datos inválidos: {e}. Ticker: {t}")
            
            enviar_mensaje_telegram(f"Ticker con datos inválidos: {e}. Ticker: {t}")
            
            continue

        except Exception as e:
            
            print(f"❌ Error procesando ticker {t}: {e}")
            
            enviar_mensaje_telegram(f"Error procesando ticker {t}: {e}")
            
            continue

    monedas.sort(
        key=lambda x: x["change"],
        reverse=True
    )

    return monedas[:20]

def actualizar_top20():
    global symbols_socket

    try:
        monedas = obtener_top20_monedas()

        if not monedas:
            imprimir("No se pudo obtener el TOP 20 de monedas.")
            return

        imprimir(monedas)

        nuevo_top20 = {
            moneda["symbol"]
            for moneda in monedas
            if "symbol" in moneda
        }

        nuevos_symbols = nuevo_top20 | posiciones_abiertas

        agregados = nuevos_symbols - symbols_socket
        eliminados = symbols_socket - nuevos_symbols

        if agregados or eliminados:

            if agregados:
                cargar_velas_iniciales(agregados)

            with symbols_lock:
                for symbol in eliminados:
                    velas_memoria.pop(symbol, None)

                symbols_socket = nuevos_symbols

            restart_socket()

    except KeyError as e:
        print(f"❌ Error: falta una clave esperada en los datos: {e}")
        
        enviar_mensaje_telegram(f"Error: falta una clave esperada en los datos: {e}")

    except Exception as e:
        print(f"❌ Error inesperado en actualizar_top20(): {e}")
        
        enviar_mensaje_telegram(f"Error inesperado en actualizar_top20(): {e}")

#Paso 1. Crear una función que analice un símbolo
def calcular_atr(velas, periodo=14):

    if len(velas) < periodo + 1:
        return None

    true_ranges = []

    for i in range(1, len(velas)):

        vela_actual = velas[i]
        vela_anterior = velas[i - 1]

        tr = max(
            vela_actual["high"] - vela_actual["low"],
            abs(
                vela_actual["high"]
                - vela_anterior["close"]
            ),
            abs(
                vela_actual["low"]
                - vela_anterior["close"]
            )
        )

        true_ranges.append(tr)
        """
        print(
            f"TR {i}: "
            f"{tr:.10f}"
        )
        """

    if len(true_ranges) < periodo:
        return None

    """
    print("Últimos 14 TR:")
    print(true_ranges[-14:])

    print(
        "ATR:",
        sum(true_ranges[-periodo:]) / periodo
    )
    """
    return sum(true_ranges[-periodo:]) / periodo

def calcular_ultimos_atr(velas, periodo=ATR_PERIODO):

    if len(velas) < periodo + 4:
        return []

    valores = []

    for i in range(4):

        final = len(velas) - 4 + i + 1

        segmento = velas[:final]

        atr = calcular_atr(
            segmento,
            periodo
        )

        if atr is None:
            continue

        # La última vela del segmento
        # corresponde al ATR que acabamos de calcular
        precio_cierre = segmento[-1]["close"]

        if precio_cierre <= 0:
            continue

        # ATR normalizado respecto al precio
        atr_normalizado = (
            atr / precio_cierre
        ) * 100

        valores.append(atr_normalizado)

    return valores

def actualizar_atr(symbol):

    try:

        with symbols_lock:
            velas = list(
                velas_memoria.get(symbol, [])
            )

        if len(velas) < VELAS_MEMORIA:
            return

        valores_atr = calcular_ultimos_atr(
            velas,
            ATR_PERIODO
        )

        if len(valores_atr) != ATR_VALORES_MEMORIA:
            return

        # Calculamos la pendiente usando los ATR recién obtenidos
        pendiente = calcular_pendiente_valores(valores_atr)

        if pendiente is None:
            return

        with symbols_lock:

            # Guardamos solamente la pendiente ACTUAL
            atr_memoria[symbol] = deque(
                valores_atr,
                maxlen=ATR_VALORES_MEMORIA
            )

            pendiente_atr_memoria[symbol] = pendiente

        print(
            f"📊 {symbol} ATR normalizado: {valores_atr}"
        )

        print(
            f"📈 {symbol} Pendiente ATR actual: {pendiente}"
        )

    except Exception as e:

        print(
            f"❌ Error actualizando ATR "
            f"{symbol}: {e}"
        )

def calcular_pendiente_valores(valores):

    try:

        if len(valores) != ATR_VALORES_MEMORIA:
            return None

        x = [1, 2, 3, 4]
        y = valores

        n = len(x)

        promedio_x = sum(x) / n
        promedio_y = sum(y) / n

        numerador = sum(
            (x[i] - promedio_x)
            * (y[i] - promedio_y)
            for i in range(n)
        )

        denominador = sum(
            (x[i] - promedio_x) ** 2
            for i in range(n)
        )

        if denominador == 0:
            return None

        pendiente = numerador / denominador

        return pendiente

    except Exception as e:

        print(
            f"❌ Error calculando pendiente ATR: {e}"
        )

        return None

def obtener_pendiente_atr(symbol):

    with symbols_lock:
        return pendiente_atr_memoria.get(symbol)

def estructura_alcista(velas):
    if len(velas) < 9:
        return False
    anteriores = velas[-9:-3]
    mitad = len(anteriores) // 2
    grupo_1 = anteriores[:mitad]
    grupo_2 = anteriores[mitad:]
    max_1 = max(v["high"] for v in grupo_1)
    max_2 = max(v["high"] for v in grupo_2)
    min_1 = min(v["low"] for v in grupo_1)
    min_2 = min(v["low"] for v in grupo_2)

    return (
        max_2 > max_1
        and
        min_2 > min_1
    )

def martillo(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # Necesitamos al menos algunas velas anteriores
    if len(velas) < 3:
        return False

    # ==========================================
    # VELA ANTERIOR AL MARTILLO
    # ==========================================

    vela_anterior = velas[-2]

    vela_roja = (
        vela_anterior["close"] < vela_anterior["open"]
    )

    # ==========================================
    # ÚLTIMA VELA CERRADA = MARTILLO
    # ==========================================
    vela = velas[-1]

    apertura = vela["open"]
    cierre = vela["close"]
    maximo = vela["high"]
    minimo = vela["low"]

    # ==========================================
    # TAMAÑOS DE LA VELA
    # ==========================================

    cuerpo = abs(cierre - apertura)

    mecha_superior = (
        maximo - max(apertura, cierre)
    )

    mecha_inferior = (
        min(apertura, cierre) - minimo
    )

    rango = maximo - minimo

    # Evitar divisiones por cero
    if rango <= 0 or cuerpo <= 0:
        return False

    # ==========================================
    # CONDICIONES DEL MARTILLO
    # ==========================================

    # La mecha inferior debe ser al menos
    # 2 veces el tamaño del cuerpo.
    mecha_inferior_larga = (
        mecha_inferior >= cuerpo * 2
    )

    # La mecha superior debe ser pequeña.
    mecha_superior_pequena = (
        mecha_superior <= cuerpo * 0.5
    )

    # El cuerpo debe ser relativamente pequeño
    # respecto al rango total.
    cuerpo_pequeno = (
        cuerpo <= rango * 0.40
    )
    
    #La vela debe ser verde
    vela_verde = (
        cierre > apertura
    )

    # ==========================================
    # MARTILLO ALCISTA
    # ==========================================

    es_martillo = (
        vela_verde
        and
        mecha_inferior_larga
        and
        mecha_superior_pequena
        and
        cuerpo_pequeno
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_martillo:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    if es_martillo:

        print(f"🔨 MARTILLO DETECTADO: {symbol}")

        print(
            f"Open: {apertura}\n"
            f"Close: {cierre}\n"
            f"High: {maximo}\n"
            f"Low: {minimo}"
        )

        print(
            f"Cuerpo: {cuerpo}\n"
            f"Mecha superior: {mecha_superior}\n"
            f"Mecha inferior: {mecha_inferior}\n"
            f"Vela anterior roja: {vela_roja}"
        )

        print(
            f"Confirmación: {close > maximo}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    # El precio actual debe superar el máximo
    # de la vela martillo.
    confirmacion = close > maximo

    return (
        es_martillo
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def martillo_invertido(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # Necesitamos suficientes velas
    if len(velas) < 3:
        return False

    # ==========================================
    # VELA ANTERIOR
    # ==========================================

    vela_anterior = velas[-2]

    vela_roja = (
        vela_anterior["close"] < vela_anterior["open"]
    )

    # ==========================================
    # ÚLTIMA VELA CERRADA
    # = MARTILLO INVERTIDO
    # ==========================================

    vela = velas[-1]

    apertura = vela["open"]
    cierre = vela["close"]
    maximo = vela["high"]
    minimo = vela["low"]

    # ==========================================
    # TAMAÑOS DE LA VELA
    # ==========================================

    cuerpo = abs(cierre - apertura)

    mecha_superior = (
        maximo - max(apertura, cierre)
    )

    mecha_inferior = (
        min(apertura, cierre) - minimo
    )

    rango = maximo - minimo

    # Evitar divisiones o cálculos inválidos
    if rango <= 0 or cuerpo <= 0:
        return False

    # ==========================================
    # CONDICIONES DEL MARTILLO INVERTIDO
    # ==========================================

    # La mecha superior debe ser al menos
    # 2 veces el tamaño del cuerpo.
    mecha_superior_larga = (
        mecha_superior >= cuerpo * 2
    )

    # La mecha inferior debe ser pequeña.
    mecha_inferior_pequena = (
        mecha_inferior <= cuerpo * 0.5
    )

    # El cuerpo debe ser relativamente pequeño
    # respecto al rango total.
    cuerpo_pequeno = (
        cuerpo <= rango * 0.40
    )

    # La vela debe ser verde
    vela_verde = (
        cierre > apertura
    )

    # ==========================================
    # MARTILLO INVERTIDO ALCISTA
    # ==========================================

    es_martillo_invertido = (
        vela_verde
        and
        mecha_superior_larga
        and
        mecha_inferior_pequena
        and
        cuerpo_pequeno
    )

    if es_martillo_invertido:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_martillo_invertido:

        print(
            f"🔨⬆️ MARTILLO INVERTIDO DETECTADO: "
            f"{symbol}"
        )

        print(
            f"Open: {apertura}\n"
            f"Close: {cierre}\n"
            f"High: {maximo}\n"
            f"Low: {minimo}"
        )

        print(
            f"Cuerpo: {cuerpo}\n"
            f"Mecha superior: {mecha_superior}\n"
            f"Mecha inferior: {mecha_inferior}\n"
            f"Vela anterior roja: {vela_roja}"
        )

        print(
            f"Confirmación: {close > maximo}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = close > maximo

    return (
        es_martillo_invertido
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def doji_libelula(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # Necesitamos suficientes velas
    if len(velas) < 3:
        return False

    # ==========================================
    # VELA ANTERIOR
    # ==========================================

    vela_anterior = velas[-2]

    vela_roja = (
        vela_anterior["close"] < vela_anterior["open"]
    )

    # ==========================================
    # ÚLTIMA VELA CERRADA
    # = DOJI LIBÉLULA
    # ==========================================

    vela = velas[-1]

    apertura = vela["open"]
    cierre = vela["close"]
    maximo = vela["high"]
    minimo = vela["low"]

    # ==========================================
    # TAMAÑOS DE LA VELA
    # ==========================================

    cuerpo = abs(cierre - apertura)

    mecha_superior = (
        maximo - max(apertura, cierre)
    )

    mecha_inferior = (
        min(apertura, cierre) - minimo
    )

    rango = maximo - minimo

    # ==========================================
    # VALIDACIONES
    # ==========================================

    if rango <= 0:
        return False

    # ==========================================
    # CONDICIÓN 1
    # CUERPO MUY PEQUEÑO
    # ==========================================

    cuerpo_pequeno = (
        cuerpo <= rango * 0.10
    )

    # ==========================================
    # CONDICIÓN 2
    # MECHA INFERIOR LARGA
    # ==========================================

    mecha_inferior_larga = (
        mecha_inferior >= rango * 0.60
    )

    # ==========================================
    # CONDICIÓN 3
    # MECHA SUPERIOR MUY PEQUEÑA
    # ==========================================

    mecha_superior_pequena = (
        mecha_superior <= rango * 0.10
    )

    # ==========================================
    # DOJI LIBÉLULA
    # ==========================================

    es_doji_libelula = (
        cuerpo_pequeno
        and
        mecha_inferior_larga
        and
        mecha_superior_pequena
    )

    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_doji_libelula:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)
    
    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_doji_libelula:

        print(
            f"🪁 DOJI LIBÉLULA DETECTADO: {symbol}"
        )

        print(
            f"Open: {apertura}\n"
            f"Close: {cierre}\n"
            f"High: {maximo}\n"
            f"Low: {minimo}"
        )

        print(
            f"Cuerpo: {cuerpo}\n"
            f"Mecha superior: {mecha_superior}\n"
            f"Mecha inferior: {mecha_inferior}\n"
            f"Rango: {rango}\n"
            f"Vela anterior roja: {vela_roja}"
        )

        print(
            f"Confirmación: {close > maximo}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo
    )

    return (
        es_doji_libelula
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def doji_piernas_largas(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # Necesitamos suficientes velas
    if len(velas) < 3:
        return False

    # ==========================================
    # VELA ANTERIOR
    # ==========================================

    vela_anterior = velas[-2]

    vela_roja = (
        vela_anterior["close"] < vela_anterior["open"]
    )

    # ==========================================
    # ÚLTIMA VELA CERRADA
    # = DOJI DE PIERNAS LARGAS
    # ==========================================

    vela = velas[-1]

    apertura = vela["open"]
    cierre = vela["close"]
    maximo = vela["high"]
    minimo = vela["low"]

    # ==========================================
    # TAMAÑOS DE LA VELA
    # ==========================================

    cuerpo = abs(cierre - apertura)

    mecha_superior = (
        maximo - max(apertura, cierre)
    )

    mecha_inferior = (
        min(apertura, cierre) - minimo
    )

    rango = maximo - minimo

    # ==========================================
    # VALIDACIONES
    # ==========================================

    if rango <= 0:
        return False

    # ==========================================
    # CONDICIÓN 1
    # CUERPO MUY PEQUEÑO
    # ==========================================

    cuerpo_pequeno = (
        cuerpo <= rango * 0.10
    )

    # ==========================================
    # CONDICIÓN 2
    # MECHA SUPERIOR LARGA
    # ==========================================

    mecha_superior_larga = (
        mecha_superior >= rango * 0.35
    )

    # ==========================================
    # CONDICIÓN 3
    # MECHA INFERIOR LARGA
    # ==========================================

    mecha_inferior_larga = (
        mecha_inferior >= rango * 0.35
    )

    # ==========================================
    # DOJI DE PIERNAS LARGAS
    # ==========================================

    es_doji_piernas_largas = (
        cuerpo_pequeno
        and
        mecha_superior_larga
        and
        mecha_inferior_larga
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_doji_piernas_largas:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_doji_piernas_largas:

        print(
            f"🦵🦵 DOJI DE PIERNAS LARGAS DETECTADO: "
            f"{symbol}"
        )

        print(
            f"Open: {apertura}\n"
            f"Close: {cierre}\n"
            f"High: {maximo}\n"
            f"Low: {minimo}"
        )

        print(
            f"Cuerpo: {cuerpo}\n"
            f"Mecha superior: {mecha_superior}\n"
            f"Mecha inferior: {mecha_inferior}\n"
            f"Rango: {rango}\n"
            f"Vela anterior roja: {vela_roja}"
        )

        print(
            f"Confirmación: {close > maximo}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo
    )

    return (
        es_doji_piernas_largas
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def doji_rickshaw(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # Necesitamos suficientes velas
    if len(velas) < 3:
        return False

    # ==========================================
    # VELA ANTERIOR
    # ==========================================

    vela_anterior = velas[-2]

    vela_roja = (
        vela_anterior["close"] < vela_anterior["open"]
    )

    # ==========================================
    # ÚLTIMA VELA CERRADA
    # = DOJI RICKSHAW
    # ==========================================

    vela = velas[-1]

    apertura = vela["open"]
    cierre = vela["close"]
    maximo = vela["high"]
    minimo = vela["low"]

    # ==========================================
    # TAMAÑOS DE LA VELA
    # ==========================================

    cuerpo = abs(cierre - apertura)

    mecha_superior = (
        maximo - max(apertura, cierre)
    )

    mecha_inferior = (
        min(apertura, cierre) - minimo
    )

    rango = maximo - minimo

    # ==========================================
    # VALIDACIONES
    # ==========================================

    if rango <= 0:
        return False

    # ==========================================
    # CONDICIÓN 1
    # CUERPO MUY PEQUEÑO
    # ==========================================

    cuerpo_pequeno = (
        cuerpo <= rango * 0.10
    )

    # ==========================================
    # CONDICIÓN 2
    # MECHA SUPERIOR LARGA
    # ==========================================

    mecha_superior_larga = (
        mecha_superior >= rango * 0.35
    )

    # ==========================================
    # CONDICIÓN 3
    # MECHA INFERIOR LARGA
    # ==========================================

    mecha_inferior_larga = (
        mecha_inferior >= rango * 0.35
    )

    # ==========================================
    # CONDICIÓN 4
    # MECHAS RELATIVAMENTE EQUILIBRADAS
    # ==========================================

    mecha_mayor = max(
        mecha_superior,
        mecha_inferior
    )

    mecha_menor = min(
        mecha_superior,
        mecha_inferior
    )

    if mecha_mayor > 0:

        mechas_equilibradas = (
            mecha_menor / mecha_mayor >= 0.70
        )

    else:

        mechas_equilibradas = False

    # ==========================================
    # DOJI RICKSHAW
    # ==========================================

    es_doji_rickshaw = (
        cuerpo_pequeno
        and
        mecha_superior_larga
        and
        mecha_inferior_larga
        and
        mechas_equilibradas
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_doji_rickshaw:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_doji_rickshaw:

        print(
            f"🛺 DOJI RICKSHAW DETECTADO: {symbol}"
        )

        print(
            f"Open: {apertura}\n"
            f"Close: {cierre}\n"
            f"High: {maximo}\n"
            f"Low: {minimo}"
        )

        print(
            f"Cuerpo: {cuerpo}\n"
            f"Mecha superior: {mecha_superior}\n"
            f"Mecha inferior: {mecha_inferior}\n"
            f"Rango: {rango}"
        )

        print(
            f"Vela anterior roja: {vela_roja}"
        )

        print(
            f"Mechas equilibradas: "
            f"{mechas_equilibradas}"
        )

        print(
            f"Confirmación: "
            f"{close > maximo}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo
    )

    return (
        es_doji_rickshaw
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def marubozu_alcista(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # Necesitamos suficientes velas
    if len(velas) < 3:
        return False

    # ==========================================
    # VELA ANTERIOR
    # ==========================================

    vela_anterior = velas[-2]

    vela_roja = (
        vela_anterior["close"] < vela_anterior["open"]
    )

    # ==========================================
    # ÚLTIMA VELA CERRADA
    # = MARUBOZU ALCISTA
    # ==========================================

    vela = velas[-1]

    apertura = vela["open"]
    cierre = vela["close"]
    maximo = vela["high"]
    minimo = vela["low"]

    # ==========================================
    # TAMAÑOS DE LA VELA
    # ==========================================

    cuerpo = abs(cierre - apertura)

    mecha_superior = (
        maximo - max(apertura, cierre)
    )

    mecha_inferior = (
        min(apertura, cierre) - minimo
    )

    rango = maximo - minimo
    rango_porcentual = ((maximo - minimo) / minimo) * 100

    # ==========================================
    # VALIDACIONES
    # ==========================================

    if rango <= 0 or cuerpo <= 0:
        return False
    
    # Rango porcentual de la vela
    if rango_porcentual < 0.1:
        return False
    
    # ==========================================
    # CONDICIÓN 1
    # VELA VERDE
    # ==========================================

    vela_verde = (
        cierre > apertura
    )

    # ==========================================
    # CONDICIÓN 2
    # CUERPO MUY GRANDE
    # ==========================================

    cuerpo_grande = (
        cuerpo >= rango * 0.80
    )

    # ==========================================
    # CONDICIÓN 3
    # MECHA SUPERIOR MUY PEQUEÑA
    # ==========================================

    mecha_superior_pequena = (
        mecha_superior <= rango * 0.10
    )

    # ==========================================
    # CONDICIÓN 4
    # MECHA INFERIOR MUY PEQUEÑA
    # ==========================================

    mecha_inferior_pequena = (
        mecha_inferior <= rango * 0.10
    )

    # ==========================================
    # MARUBOZU ALCISTA
    # ==========================================

    es_marubozu_alcista = (
        vela_verde
        and
        cuerpo_grande
        and
        mecha_superior_pequena
        and
        mecha_inferior_pequena
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_marubozu_alcista:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_marubozu_alcista:

        print(
            f"🟢 MARUBOZU ALCISTA DETECTADO: "
            f"{symbol}"
        )

        print(
            f"Open: {apertura}\n"
            f"Close: {cierre}\n"
            f"High: {maximo}\n"
            f"Low: {minimo}"
        )

        print(
            f"Cuerpo: {cuerpo}\n"
            f"Mecha superior: {mecha_superior}\n"
            f"Mecha inferior: {mecha_inferior}\n"
            f"Rango: {rango}\n"
            f"Rango porcentual: {rango_porcentual}\n"
            f"Vela anterior roja: {vela_roja}"
        )

        print(
            f"Confirmación: {close > maximo}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )
    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo
    )

    return (
        es_marubozu_alcista
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )
    
def envolvente_alcista(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # Necesitamos suficientes velas
    if len(velas) < 3:
        return False

    # ==========================================
    # VELA ANTERIOR
    # = VELA ROJA
    # ==========================================

    vela_anterior = velas[-2]

    apertura_anterior = vela_anterior["open"]
    cierre_anterior = vela_anterior["close"]
    maximo_anterior = vela_anterior["high"]
    minimo_anterior = vela_anterior["low"]

    vela_roja = (
        cierre_anterior < apertura_anterior
    )

    # ==========================================
    # ÚLTIMA VELA CERRADA
    # = ENVOLVENTE ALCISTA
    # ==========================================

    vela = velas[-1]

    apertura = vela["open"]
    cierre = vela["close"]
    maximo = vela["high"]
    minimo = vela["low"]

    # ==========================================
    # VELA ACTUAL VERDE
    # ==========================================

    vela_verde = (
        cierre > apertura
    )

    # ==========================================
    # CONDICIONES DEL ENVOLVENTE
    # ==========================================

    # La apertura de la vela verde debe estar
    # en o por debajo del cierre de la vela roja.
    apertura_envuelve = (
        apertura < minimo_anterior
    )

    # El cierre de la vela verde debe estar
    # en o por encima de la apertura de la vela roja.
    cierre_envuelve = (
        cierre > maximo_anterior
    )

    # ==========================================
    # ENVOLVENTE ALCISTA
    # ==========================================

    es_envolvente_alcista = (
        vela_roja
        and
        vela_verde
        and
        apertura_envuelve
        and
        cierre_envuelve
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_envolvente_alcista:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_envolvente_alcista:

        print(
            f"🔴🟢🟢 ENVOLVENTE ALCISTA DETECTADA: "
            f"{symbol}"
        )

        print(
            f"Vela anterior:\n"
            f"Open: {apertura_anterior}\n"
            f"Close: {cierre_anterior}"
        )

        print(
            f"Vela envolvente:\n"
            f"Open: {apertura}\n"
            f"Close: {cierre}\n"
            f"High: {maximo}\n"
            f"Low: {minimo}"
        )

        print(
            f"Apertura envuelve: "
            f"{apertura_envuelve}"
        )

        print(
            f"Cierre envuelve: "
            f"{cierre_envuelve}"
        )

        print(
            f"Confirmación: "
            f"{close > maximo}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo
    )

    return (
        es_envolvente_alcista
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def clara_entre_las_nubes(symbol, close, volume):

    with symbols_lock:

        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS 2 VELAS CERRADAS
    # ==========================================

    if len(velas) < 2:
        return False

    # ==========================================
    # VELA ROJA
    # ==========================================

    vela_roja = velas[-2]

    apertura_roja = vela_roja["open"]
    cierre_roja = vela_roja["close"]
    maximo_roja = vela_roja["high"]
    minimo_roja = vela_roja["low"]

    # ==========================================
    # VELA VERDE
    # ==========================================

    vela_verde = velas[-1]

    apertura_verde = vela_verde["open"]
    cierre_verde = vela_verde["close"]
    maximo_verde = vela_verde["high"]
    minimo_verde = vela_verde["low"]

    # ==========================================
    # CONDICIÓN 1
    # VELA ROJA
    # ==========================================

    es_roja = (
        cierre_roja < apertura_roja
    )

    # ==========================================
    # CONDICIÓN 2
    # VELA VERDE
    # ==========================================

    es_verde = (
        cierre_verde > apertura_verde
    )

    # ==========================================
    # CUERPO DE LA VELA ROJA
    # ==========================================

    cuerpo_rojo = abs(
        apertura_roja - cierre_roja
    )
    
    cuerpo_verde = abs(
        apertura_verde - cierre_verde
    )

    if cuerpo_rojo <= 0 or cuerpo_verde <= 0:
        return False

    # ==========================================
    # CONDICIÓN 3
    # LA VERDE PENETRA EL CUERPO DE LA ROJA
    # ==========================================

    penetracion = (
        maximo_verde < apertura_roja
        and
        cierre_verde > cierre_roja
        and
        apertura_verde < minimo_roja
    )

    # ==========================================
    # PATRÓN
    # ==========================================

    es_clara_entre_las_nubes = (
        es_roja
        and
        es_verde
        and
        penetracion
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_clara_entre_las_nubes:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_clara_entre_las_nubes:

        print(
            f"☀️ CLARA ENTRE LAS NUBES DETECTADA: "
            f"{symbol}"
        )

        print(
            f"VELA ROJA\n"
            f"Open: {apertura_roja}\n"
            f"Close: {cierre_roja}\n"
            f"High: {maximo_roja}\n"
            f"Low: {minimo_roja}"
        )

        print(
            f"VELA VERDE\n"
            f"Open: {apertura_verde}\n"
            f"Close: {cierre_verde}\n"
            f"High: {maximo_verde}\n"
            f"Low: {minimo_verde}"
        )

        print(
            f"Penetración: {penetracion}"
        )

        print(
            f"Confirmación:"
            f" {close > maximo_roja}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo_roja
    )

    return (
        es_clara_entre_las_nubes
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def harami_alcista(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS AL MENOS 2 VELAS CERRADAS
    # ==========================================

    if len(velas) < 2:
        return False

    # ==========================================
    # VELA ANTERIOR
    # = VELA ROJA GRANDE
    # ==========================================

    vela_roja = velas[-2]

    apertura_roja = vela_roja["open"]
    cierre_roja = vela_roja["close"]
    maximo_roja = vela_roja["high"]
    minimo_roja = vela_roja["low"]
    

    # ==========================================
    # VELA ACTUAL CERRADA
    # = VELA VERDE PEQUEÑA
    # ==========================================

    vela_verde = velas[-1]

    apertura_verde = vela_verde["open"]
    cierre_verde = vela_verde["close"]
    maximo_verde = vela_verde["high"]
    minimo_verde = vela_verde["low"]

    # ==========================================
    # CONDICIÓN 1
    # VELA ANTERIOR ROJA
    # ==========================================

    es_roja = (
        cierre_roja < apertura_roja
    )
    
    if es_roja == False:
        return False

    # ==========================================
    # CONDICIÓN 2
    # VELA ACTUAL VERDE
    # ==========================================

    es_verde = (
        cierre_verde > apertura_verde
    )
    
    if es_verde == False:
        return False

    # ==========================================
    # CUERPOS
    # ==========================================

    cuerpo_roja = abs(
        apertura_roja - cierre_roja
    )

    cuerpo_verde = abs(
        apertura_verde - cierre_verde
    )

    if cuerpo_roja <= 0 or cuerpo_verde <= 0:
        return False

    # ==========================================
    # CONDICIÓN 3
    # CUERPO DE LA VELA VERDE
    # COMPLETAMENTE DENTRO DEL CUERPO ROJO
    # ==========================================

    es_envolvente = (
        apertura_roja > maximo_verde
        and
        cierre_roja < minimo_verde
    )

    # ==========================================
    # CONDICIÓN 4
    # LA SEGUNDA VELA DEBE SER PEQUEÑA
    # RESPECTO A LA PRIMERA
    # ==========================================

    #cuerpo_pequeno = (
    #    cuerpo_actual <= cuerpo_anterior * 0.50
    #)

    # ==========================================
    # HARAMI ALCISTA
    # ==========================================

    es_harami_alcista = (
        es_roja
        and
        es_verde
        and
        es_envolvente
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_harami_alcista:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_harami_alcista:

        print(
            f"🔴🔴🟢 HARAMI ALCISTA DETECTADO: "
            f"{symbol}"
        )

        print(
            f"VELA ROJA\n"
            f"Open: {apertura_roja}\n"
            f"Close: {cierre_roja}\n"
            f"High: {maximo_roja}\n"
            f"Low: {minimo_roja}"
        )

        print(
            f"VELA VERDE\n"
            f"Open: {apertura_verde}\n"
            f"Close: {cierre_verde}\n"
            f"High: {maximo_verde}\n"
            f"Low: {minimo_verde}"
        )

        print(
            f"Cuerpo vela roja: "
            f"{cuerpo_roja}"
        )

        print(
            f"Cuerpo vela verde: "
            f"{cuerpo_verde}"
        )

        print(
            f"Cuerpo dentro: "
            f"{es_envolvente}"
        )

        #print(
        #    f"Cuerpo pequeño: "
        #    f"{cuerpo_pequeno}"
        #)

        print(
            f"Confirmación: "
            f"{close > maximo_roja}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo_roja
    )

    return (
        es_harami_alcista
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )
    
def suelo_pinzas(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS AL MENOS 2 VELAS CERRADAS
    # ==========================================

    if len(velas) < 2:
        return False

    # ==========================================
    # PRIMERA VELA
    # = VELA ROJA
    # ==========================================

    vela_roja = velas[-2]

    apertura_roja = vela_roja["open"]
    cierre_roja = vela_roja["close"]
    maximo_roja = vela_roja["high"]
    minimo_roja = vela_roja["low"]

    # ==========================================
    # SEGUNDA VELA
    # = VELA VERDE
    # ==========================================

    vela_verde = velas[-1]

    apertura_verde = vela_verde["open"]
    cierre_verde = vela_verde["close"]
    maximo_verde = vela_verde["high"]
    minimo_verde = vela_verde["low"]

    # ==========================================
    # CONDICIÓN 1
    # PRIMERA VELA ROJA
    # ==========================================

    es_roja = (
        cierre_roja < apertura_roja
    )
    
    if es_roja == False:
        return False
    
    cuerpo_roja = abs(cierre_roja - apertura_roja)
    rango_roja = maximo_roja - minimo_roja

    if cuerpo_roja <= rango_roja * 0.30:
        return False
    # ==========================================
    # CONDICIÓN 2
    # SEGUNDA VELA VERDE
    # ==========================================

    es_verde = (
        cierre_verde > apertura_verde
    )
    
    if es_verde == False:
        return False

    cuerpo_verde = abs(cierre_verde - apertura_verde)
    rango_verde = maximo_verde - minimo_verde
    
    if cuerpo_verde <= rango_verde * 0.30:
        return False

    #Máximo de pinzas
    maximo_pinzas = max(maximo_roja, maximo_verde)

    # ==========================================
    # CONDICIÓN 3
    # MÍNIMOS PRÁCTICAMENTE IGUALES
    # ==========================================

    tolerancia = minimo_roja * 0.0005

    minimos_iguales = (
        abs(minimo_roja - minimo_verde)
        <= tolerancia
    )

    # ==========================================
    # SUELO PINZAS
    # ==========================================

    es_suelo_pinzas = (
        es_roja
        and
        es_verde
        and
        minimos_iguales
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_suelo_pinzas:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_suelo_pinzas:

        print(
            f"📌 SUELO PINZAS DETECTADO: {symbol}"
        )

        print(
            f"VELA ROJA\n"
            f"Open: {apertura_roja}\n"
            f"Close: {cierre_roja}\n"
            f"High: {maximo_roja}\n"
            f"Low: {minimo_roja}"
        )

        print(
            f"VELA VERDE\n"
            f"Open: {apertura_verde}\n"
            f"Close: {cierre_verde}\n"
            f"High: {maximo_verde}\n"
            f"Low: {minimo_verde}"
        )

        print(
            f"Diferencia mínimos: "
            f"{abs(minimo_roja - minimo_verde)}"
        )

        print(
            f"Tolerancia: {tolerancia}"
        )

        print(
            f"Mínimos iguales: "
            f"{minimos_iguales}"
        )

        print(
            f"Confirmación: "
            f"{close > maximo_pinzas}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo_pinzas
    )

    return (
        es_suelo_pinzas
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def contraataque_alcista(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS AL MENOS 2 VELAS CERRADAS
    # ==========================================

    if len(velas) < 2:
        return False

    # ==========================================
    # PRIMERA VELA
    # = VELA BAJISTA
    # ==========================================

    vela_roja = velas[-2]

    apertura_roja = vela_roja["open"]
    cierre_roja = vela_roja["close"]
    maximo_roja = vela_roja["high"]
    minimo_roja = vela_roja["low"]

    # ==========================================
    # SEGUNDA VELA
    # = VELA ALCISTA
    # ==========================================

    vela_verde = velas[-1]

    apertura_verde = vela_verde["open"]
    cierre_verde = vela_verde["close"]
    maximo_verde = vela_verde["high"]
    minimo_verde = vela_verde["low"]

    # ==========================================
    # CONDICIÓN 1
    # PRIMERA VELA ROJA
    # ==========================================

    es_roja = (
        cierre_roja < apertura_roja
    )

    if es_roja == False:
        return False

    # ==========================================
    # CONDICIÓN 2
    # SEGUNDA VELA VERDE
    # ==========================================

    es_verde = (
        cierre_verde > apertura_verde
    )

    if es_verde == False:
        return False

    # ==========================================
    # CUERPOS
    # ==========================================

    cuerpo_roja = abs(
        apertura_roja - cierre_roja
    )

    cuerpo_verde = abs(
        cierre_verde - apertura_verde
    )

    rango_rojo = (
        maximo_roja - minimo_roja
    )

    rango_verde = (
        maximo_verde - minimo_verde
    )

    if (
        cuerpo_roja <= 0
        or
        cuerpo_verde <= 0
        or
        rango_rojo <= 0
        or
        rango_verde <= 0
    ):
        return False

    # ==========================================
    # CONDICIÓN 3
    # CUERPOS IMPORTANTES
    # ==========================================

    cuerpo_rojo_grande = (
        cuerpo_roja >= rango_rojo * 0.30
    )

    cuerpo_verde_grande = (
        cuerpo_verde >= rango_verde * 0.30
    )

    # ==========================================
    # CONDICIÓN 4
    # LA SEGUNDA VELA ABRE POR DEBAJO
    # DEL CIERRE DE LA PRIMERA
    # ==========================================

    apertura_bajista = (
        apertura_verde < minimo_roja
    )

    # ==========================================
    # CONDICIÓN 5
    # CIERRES PRÁCTICAMENTE IGUALES
    # ==========================================

    tolerancia = cierre_roja * 0.0005

    cierres_cercanos = (
        abs(cierre_verde - cierre_roja)
        <= tolerancia
    )

    # ==========================================
    # CONTRAATAQUE ALCISTA
    # ==========================================

    es_contraataque = (
        cuerpo_rojo_grande
        and
        cuerpo_verde_grande
        and
        apertura_bajista
        and
        cierres_cercanos
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_contraataque:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_contraataque:

        print(
            f"⚔️ CONTRAATAQUE ALCISTA DETECTADO: "
            f"{symbol}"
        )

        print(
            f"VELA ROJA\n"
            f"Open: {apertura_roja}\n"
            f"Close: {cierre_roja}\n"
            f"High: {maximo_roja}\n"
            f"Low: {minimo_roja}"
        )

        print(
            f"VELA VERDE\n"
            f"Open: {apertura_verde}\n"
            f"Close: {cierre_verde}\n"
            f"High: {maximo_verde}\n"
            f"Low: {minimo_verde}"
        )

        print(
            f"Cuerpo rojo: "
            f"{cuerpo_roja}"
        )

        print(
            f"Cuerpo verde: "
            f"{cuerpo_verde}"
        )

        print(
            f"Apertura por debajo: "
            f"{apertura_bajista}"
        )

        print(
            f"Diferencia entre cierres: "
            f"{abs(cierre_verde - cierre_roja)}"
        )

        print(
            f"Tolerancia: "
            f"{tolerancia}"
        )

        print(
            f"Cierres cercanos: "
            f"{cierres_cercanos}"
        )

        print(
            f"Confirmación: "
            f"{close > maximo_roja}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo_roja
    )

    return (
        es_contraataque
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def estrella_matutina(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS 3 VELAS CERRADAS
    # ==========================================

    if len(velas) < 3:
        return False

    # ==========================================
    # PRIMERA VELA
    # = VELA BAJISTA GRANDE
    # ==========================================

    vela_1 = velas[-3]

    apertura_1 = vela_1["open"]
    cierre_1 = vela_1["close"]
    maximo_1 = vela_1["high"]
    minimo_1 = vela_1["low"]

    # ==========================================
    # SEGUNDA VELA
    # = VELA PEQUEÑA
    # ==========================================

    vela_2 = velas[-2]

    apertura_2 = vela_2["open"]
    cierre_2 = vela_2["close"]
    maximo_2 = vela_2["high"]
    minimo_2 = vela_2["low"]

    # ==========================================
    # TERCERA VELA
    # = VELA ALCISTA
    # ==========================================

    vela_3 = velas[-1]

    apertura_3 = vela_3["open"]
    cierre_3 = vela_3["close"]
    maximo_3 = vela_3["high"]
    minimo_3 = vela_3["low"]

    # ==========================================
    # RANGOS
    # ==========================================

    rango_1 = maximo_1 - minimo_1
    rango_2 = maximo_2 - minimo_2
    rango_3 = maximo_3 - minimo_3

    # ==========================================
    # CUERPOS
    # ==========================================

    cuerpo_1 = abs(
        cierre_1 - apertura_1
    )

    cuerpo_2 = abs(
        cierre_2 - apertura_2
    )

    cuerpo_3 = abs(
        cierre_3 - apertura_3
    )

    # ==========================================
    # VALIDACIONES
    # ==========================================

    if (
        rango_1 <= 0
        or
        rango_2 <= 0
        or
        rango_3 <= 0
    ):
        return False

    if (
        cuerpo_1 <= 0
        or
        cuerpo_2 <= 0
        or
        cuerpo_3 <= 0
    ):
        return False

    # ==========================================
    # CONDICIÓN 1
    # PRIMERA VELA ROJA
    # ==========================================

    vela_1_roja = (
        cierre_1 < apertura_1
    )
    
    if vela_1_roja == False:
        return False

    # ==========================================
    # CONDICIÓN 2
    # PRIMERA VELA RELATIVAMENTE GRANDE
    # ==========================================

    vela_1_grande = (
        cuerpo_1 >= rango_1 * 0.50
    )

    # ==========================================
    # CONDICIÓN 3
    # SEGUNDA VELA PEQUEÑA
    # ==========================================

    vela_2_pequena = (
        cuerpo_2 <= rango_2 * 0.40
    )
    

    # ==========================================
    # CONDICIÓN 4
    # LA SEGUNDA VELA DEBE SER PEQUEÑA
    # COMPARADA CON LA PRIMERA
    # ==========================================

    cuerpo_2_pequeno = (
        cuerpo_2 <= cuerpo_1 * 0.50
    )
    
    # ==========================================
    # VELA 2 EN LA PARTE INFERIOR DE VELA 1
    # SIN EXIGIR GAP
    # ==========================================

    vela_2_abajo = (
        maximo_2 <= cierre_1
    )

    if vela_2_abajo == False:
        return False

    # ==========================================
    # CONDICIÓN 5
    # TERCERA VELA VERDE
    # ==========================================

    vela_3_verde = (
        cierre_3 > apertura_3
    )
    
    if vela_3_verde == False:
        return False

    # ==========================================
    # CONDICIÓN 6
    # TERCERA VELA RELATIVAMENTE FUERTE
    # ==========================================

    vela_3_grande = (
        cuerpo_3 >= rango_3 * 0.50
    )

    # ==========================================
    # CONDICIÓN 7
    # LA TERCERA VELA SUPERA EL 50%
    # DEL CUERPO DE LA PRIMERA VELA
    # ==========================================

    mitad_cuerpo_primera = (
        cierre_1
        +
        cuerpo_1 / 2
    )

    supera_mitad_primera = (
        cierre_3 > mitad_cuerpo_primera
    )

    # ==========================================
    # CONDICIÓN 8
    # Máximo de las tres velas
    # ==========================================
    maximo_estrella_matutina = max(maximo_1, maximo_2, maximo_3)

    # ==========================================
    # ESTRELLA MATUTINA
    # ==========================================

    es_estrella_matutina = (
        vela_1_roja
        and
        vela_1_grande
        and
        vela_2_pequena
        and
        cuerpo_2_pequeno
        and
        vela_3_verde
        and
        vela_3_grande
        and
        supera_mitad_primera
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_estrella_matutina:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_estrella_matutina:

        print(
            f"🌅 ESTRELLA MATUTINA DETECTADA: "
            f"{symbol}"
        )

        print(
            f"VELA 1 - BAJISTA\n"
            f"Open: {apertura_1}\n"
            f"Close: {cierre_1}\n"
            f"High: {maximo_1}\n"
            f"Low: {minimo_1}"
        )

        print(
            f"VELA 2 - PEQUEÑA\n"
            f"Open: {apertura_2}\n"
            f"Close: {cierre_2}\n"
            f"High: {maximo_2}\n"
            f"Low: {minimo_2}"
        )

        print(
            f"VELA 3 - ALCISTA\n"
            f"Open: {apertura_3}\n"
            f"Close: {cierre_3}\n"
            f"High: {maximo_3}\n"
            f"Low: {minimo_3}"
        )

        print(
            f"Cuerpo vela 1: {cuerpo_1}\n"
            f"Cuerpo vela 2: {cuerpo_2}\n"
            f"Cuerpo vela 3: {cuerpo_3}"
        )

        print(
            f"Vela 1 grande: "
            f"{vela_1_grande}"
        )

        print(
            f"Vela 2 pequeña: "
            f"{vela_2_pequena}"
        )

        print(
            f"Cuerpo 2 pequeño respecto a 1: "
            f"{cuerpo_2_pequeno}"
        )

        print(
            f"Vela 3 grande: "
            f"{vela_3_grande}"
        )

        print(
            f"Mitad cuerpo vela 1: "
            f"{mitad_cuerpo_primera}"
        )

        print(
            f"Cierre vela 3 sobre mitad: "
            f"{supera_mitad_primera}"
        )

        print(
            f"Confirmación: "
            f"{close > maximo_estrella_matutina}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo_estrella_matutina
    )

    return (
        es_estrella_matutina
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def tres_escalones_alcistas(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS 4 VELAS CERRADAS
    # LA QUINTA VELA SE ESTÁ FORMANDO
    # ==========================================

    if len(velas) < 4:
        return False

    # ==========================================
    # PRIMERA VELA
    # = VELA ALCISTA GRANDE
    # ==========================================

    vela_1 = velas[-4]

    apertura_1 = vela_1["open"]
    cierre_1 = vela_1["close"]
    maximo_1 = vela_1["high"]
    minimo_1 = vela_1["low"]

    # ==========================================
    # SEGUNDA VELA
    # = VELA BAJISTA PEQUEÑA
    # ==========================================

    vela_2 = velas[-3]

    apertura_2 = vela_2["open"]
    cierre_2 = vela_2["close"]
    maximo_2 = vela_2["high"]
    minimo_2 = vela_2["low"]

    # ==========================================
    # TERCERA VELA
    # = VELA BAJISTA PEQUEÑA
    # ==========================================

    vela_3 = velas[-2]

    apertura_3 = vela_3["open"]
    cierre_3 = vela_3["close"]
    maximo_3 = vela_3["high"]
    minimo_3 = vela_3["low"]

    # ==========================================
    # CUARTA VELA
    # = VELA BAJISTA PEQUEÑA
    # ==========================================

    vela_4 = velas[-1]

    apertura_4 = vela_4["open"]
    cierre_4 = vela_4["close"]
    maximo_4 = vela_4["high"]
    minimo_4 = vela_4["low"]

    # ==========================================
    # RANGOS
    # ==========================================

    rango_1 = maximo_1 - minimo_1
    rango_2 = maximo_2 - minimo_2
    rango_3 = maximo_3 - minimo_3
    rango_4 = maximo_4 - minimo_4

    # ==========================================
    # CUERPOS
    # ==========================================

    cuerpo_1 = abs(
        cierre_1 - apertura_1
    )

    cuerpo_2 = abs(
        cierre_2 - apertura_2
    )

    cuerpo_3 = abs(
        cierre_3 - apertura_3
    )

    cuerpo_4 = abs(
        cierre_4 - apertura_4
    )

    # ==========================================
    # VALIDACIONES BÁSICAS
    # ==========================================

    if (
        rango_1 <= 0
        or
        rango_2 <= 0
        or
        rango_3 <= 0
        or
        rango_4 <= 0
    ):
        return False

    if (
        cuerpo_1 <= 0
        or
        cuerpo_2 <= 0
        or
        cuerpo_3 <= 0
        or
        cuerpo_4 <= 0
    ):
        return False

    # ==========================================
    # CONDICIÓN 1
    # PRIMERA VELA VERDE
    # ==========================================

    vela_1_verde = (
        cierre_1 > apertura_1
    )

    if vela_1_verde == False:
        return False

    # ==========================================
    # CONDICIÓN 2
    # PRIMERA VELA GRANDE
    # ==========================================

    vela_1_grande = (
        cuerpo_1 >= rango_1 * 0.50
    )

    if vela_1_grande == False:
        return False

    # ==========================================
    # CONDICIÓN 3
    # TRES VELAS BAJISTAS
    # ==========================================

    vela_2_roja = (
        cierre_2 < apertura_2
    )
    
    if vela_2_roja == False:
        return False

    vela_3_roja = (
        cierre_3 < apertura_3
    )
    
    if vela_3_roja == False:
        return False

    vela_4_roja = (
        cierre_4 < apertura_4
    )
    
    if vela_4_roja == False:
        return False

    # ==========================================
    # CONDICIÓN 4
    # LAS TRES VELAS SON PEQUEÑAS
    # ==========================================

    vela_2_pequena = (
        cuerpo_2 <= rango_2 * 0.40
    )
    
    if vela_2_pequena == False:
        return False

    vela_3_pequena = (
        cuerpo_3 <= rango_3 * 0.40
    )
    
    if vela_3_pequena == False:
        return False

    vela_4_pequena = (
        cuerpo_4 <= rango_4 * 0.40
    )
    
    if vela_4_pequena == False:
        return False

    # ==========================================
    # CONDICIÓN 5
    # LAS TRES VELAS ESTÁN DENTRO
    # DEL RANGO DE LA PRIMERA VELA
    # ==========================================

    vela_2_dentro = (
        maximo_2 <= maximo_1
        and
        minimo_2 >= minimo_1
    )
    
    if vela_2_dentro == False:
        return False

    vela_3_dentro = (
        maximo_3 <= maximo_1
        and
        minimo_3 >= minimo_1
    )
    
    if vela_3_dentro == False:
        return False

    vela_4_dentro = (
        maximo_4 <= maximo_1
        and
        minimo_4 >= minimo_1
    )
    
    if vela_4_dentro == False:
        return False

    # ==========================================
    # CONDICIÓN 6
    # LOS CIERRES FORMAN ESCALONES
    # DESCENDENTES
    # ==========================================

    escalones_bajistas = (
        cierre_2 < cierre_1
        and
        cierre_3 < cierre_2
        and
        cierre_4 < cierre_3
    )
    
    if escalones_bajistas == False:
        return False

    # ==========================================
    # MÁXIMO DE LAS 4 VELAS CERRADAS
    # ==========================================

    maximo_tres_escalones = max(
        maximo_1,
        maximo_2,
        maximo_3,
        maximo_4
    )

    # ==========================================
    # PATRÓN TRES ESCALONES ALCISTAS
    # ==========================================

    es_tres_escalones = (
        vela_1_verde
        and
        vela_1_grande
        and
        vela_2_roja
        and
        vela_3_roja
        and
        vela_4_roja
        and
        vela_2_pequena
        and
        vela_3_pequena
        and
        vela_4_pequena
        and
        vela_2_dentro
        and
        vela_3_dentro
        and
        vela_4_dentro
        and
        escalones_bajistas
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_tres_escalones:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_tres_escalones:

        print(
            f"🟢🔴🔴🔴 TRES ESCALONES ALCISTAS DETECTADO: "
            f"{symbol}"
        )

        print(
            f"VELA 1 - ALCISTA GRANDE\n"
            f"Open: {apertura_1}\n"
            f"Close: {cierre_1}\n"
            f"High: {maximo_1}\n"
            f"Low: {minimo_1}\n"
            f"Cuerpo: {cuerpo_1}\n"
            f"Rango: {rango_1}"
        )

        print(
            f"VELA 2 - BAJISTA PEQUEÑA\n"
            f"Open: {apertura_2}\n"
            f"Close: {cierre_2}\n"
            f"High: {maximo_2}\n"
            f"Low: {minimo_2}\n"
            f"Cuerpo: {cuerpo_2}\n"
            f"Dentro: {vela_2_dentro}"
        )

        print(
            f"VELA 3 - BAJISTA PEQUEÑA\n"
            f"Open: {apertura_3}\n"
            f"Close: {cierre_3}\n"
            f"High: {maximo_3}\n"
            f"Low: {minimo_3}\n"
            f"Cuerpo: {cuerpo_3}\n"
            f"Dentro: {vela_3_dentro}"
        )

        print(
            f"VELA 4 - BAJISTA PEQUEÑA\n"
            f"Open: {apertura_4}\n"
            f"Close: {cierre_4}\n"
            f"High: {maximo_4}\n"
            f"Low: {minimo_4}\n"
            f"Cuerpo: {cuerpo_4}\n"
            f"Dentro: {vela_4_dentro}"
        )

        print(
            f"Máximo patrón: "
            f"{maximo_tres_escalones}"
        )

        print(
            f"Precio actual quinta vela: "
            f"{close}"
        )

        print(
            f"Ruptura del máximo: "
            f"{close > maximo_tres_escalones}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    #
    # LA QUINTA VELA TODAVÍA SE ESTÁ FORMANDO
    # ==========================================

    confirmacion = (
        close > maximo_tres_escalones
    )

    # ==========================================
    # COMPRA
    # ==========================================

    return (
        es_tres_escalones
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )
    
def bebe_abandonado_alcista(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS 3 VELAS CERRADAS
    # ==========================================

    if len(velas) < 3:
        return False

    # ==========================================
    # PRIMERA VELA
    # = VELA BAJISTA GRANDE
    # ==========================================

    vela_1 = velas[-3]

    apertura_1 = vela_1["open"]
    cierre_1 = vela_1["close"]
    maximo_1 = vela_1["high"]
    minimo_1 = vela_1["low"]

    # ==========================================
    # SEGUNDA VELA
    # = DOJI / VELA MUY PEQUEÑA
    # ==========================================

    vela_2 = velas[-2]

    apertura_2 = vela_2["open"]
    cierre_2 = vela_2["close"]
    maximo_2 = vela_2["high"]
    minimo_2 = vela_2["low"]

    # ==========================================
    # TERCERA VELA
    # = VELA ALCISTA
    # ==========================================

    vela_3 = velas[-1]

    apertura_3 = vela_3["open"]
    cierre_3 = vela_3["close"]
    maximo_3 = vela_3["high"]
    minimo_3 = vela_3["low"]

    # ==========================================
    # RANGOS
    # ==========================================

    rango_1 = maximo_1 - minimo_1
    rango_2 = maximo_2 - minimo_2
    rango_3 = maximo_3 - minimo_3

    # ==========================================
    # CUERPOS
    # ==========================================

    cuerpo_1 = abs(
        cierre_1 - apertura_1
    )

    cuerpo_2 = abs(
        cierre_2 - apertura_2
    )

    cuerpo_3 = abs(
        cierre_3 - apertura_3
    )

    # ==========================================
    # VALIDACIONES BÁSICAS
    # ==========================================

    if (
        rango_1 <= 0
        or
        rango_2 <= 0
        or
        rango_3 <= 0
    ):
        return False

    if (
        cuerpo_1 <= 0
        or
        cuerpo_2 < 0
        or
        cuerpo_3 <= 0
    ):
        return False

    # ==========================================
    # CONDICIÓN 1
    # PRIMERA VELA ROJA
    # ==========================================

    vela_1_roja = (
        cierre_1 < apertura_1
    )

    if vela_1_roja == False:
        return False

    # ==========================================
    # CONDICIÓN 2
    # PRIMERA VELA RELATIVAMENTE GRANDE
    # ==========================================

    vela_1_grande = (
        cuerpo_1 >= rango_1 * 0.50
    )

    if vela_1_grande == False:
        return False

    # ==========================================
    # CONDICIÓN 3
    # SEGUNDA VELA = DOJI / MUY PEQUEÑA
    # ==========================================

    doji = (
        cuerpo_2 <= rango_2 * 0.10
    )

    if doji == False:
        return False

    # ==========================================
    # CONDICIÓN 4
    # DOJI SEPARADO DE LA PRIMERA VELA
    #
    # EL MÍNIMO DEL DOJI DEBE ESTAR
    # POR DEBAJO DEL MÍNIMO DE LA PRIMERA
    #
    # Para un gap bajista estricto:
    #
    # máximo doji < mínimo primera
    # ==========================================

    gap_bajista = (
        maximo_2 < minimo_1
    )

    if gap_bajista == False:
        return False

    # ==========================================
    # CONDICIÓN 5
    # TERCERA VELA VERDE
    # ==========================================

    vela_3_verde = (
        cierre_3 > apertura_3
    )

    if vela_3_verde == False:
        return False

    # ==========================================
    # CONDICIÓN 6
    # TERCERA VELA RELATIVAMENTE FUERTE
    # ==========================================

    vela_3_grande = (
        cuerpo_3 >= rango_3 * 0.50
    )

    if vela_3_grande == False:
        return False

    # ==========================================
    # CONDICIÓN 7
    # GAP ALCISTA
    #
    # EL MÍNIMO DE LA TERCERA VELA
    # DEBE ESTAR POR ENCIMA DEL MÁXIMO
    # DEL DOJI
    # ==========================================

    gap_alcista = (
        minimo_3 > maximo_2
    )

    if gap_alcista == False:
        return False

    # ==========================================
    # MÁXIMO DEL PATRÓN
    # ==========================================

    maximo_bebe_abandonado = max(
        maximo_1,
        maximo_2,
        maximo_3
    )

    # ==========================================
    # BEBÉ ABANDONADO ALCISTA
    # ==========================================

    es_bebe_abandonado = (
        vela_1_roja
        and
        vela_1_grande
        and
        doji
        and
        gap_bajista
        and
        vela_3_verde
        and
        vela_3_grande
        and
        gap_alcista
    )

     # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_bebe_abandonado:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)
        
    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_bebe_abandonado:

        print(
            f"👶🌅 BEBÉ ABANDONADO ALCISTA DETECTADO: "
            f"{symbol}"
        )

        print(
            f"VELA 1 - BAJISTA\n"
            f"Open: {apertura_1}\n"
            f"Close: {cierre_1}\n"
            f"High: {maximo_1}\n"
            f"Low: {minimo_1}\n"
            f"Cuerpo: {cuerpo_1}\n"
            f"Rango: {rango_1}"
        )

        print(
            f"VELA 2 - DOJI\n"
            f"Open: {apertura_2}\n"
            f"Close: {cierre_2}\n"
            f"High: {maximo_2}\n"
            f"Low: {minimo_2}\n"
            f"Cuerpo: {cuerpo_2}\n"
            f"Rango: {rango_2}"
        )

        print(
            f"VELA 3 - ALCISTA\n"
            f"Open: {apertura_3}\n"
            f"Close: {cierre_3}\n"
            f"High: {maximo_3}\n"
            f"Low: {minimo_3}\n"
            f"Cuerpo: {cuerpo_3}\n"
            f"Rango: {rango_3}"
        )

        print(
            f"Doji: "
            f"{doji}"
        )

        print(
            f"Gap bajista: "
            f"{gap_bajista}"
        )

        print(
            f"Gap alcista: "
            f"{gap_alcista}"
        )

        print(
            f"Máximo patrón: "
            f"{maximo_bebe_abandonado}"
        )

        print(
            f"Close actual: "
            f"{close}"
        )

        print(
            f"Confirmación: "
            f"{close > maximo_bebe_abandonado}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    # ==========================================

    confirmacion = (
        close > maximo_bebe_abandonado
    )

    # ==========================================
    # COMPRA
    # ==========================================

    return (
        es_bebe_abandonado
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )


def tres_soldados_blancos(symbol, close, volume):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)

    # ==========================================
    # NECESITAMOS 3 VELAS CERRADAS
    # LA CUARTA VELA SE ESTÁ FORMANDO
    # ==========================================

    if len(velas) < 3:
        return False

    # ==========================================
    # PRIMERA VELA
    # = SOLDADO 1
    # ==========================================

    vela_1 = velas[-3]

    apertura_1 = vela_1["open"]
    cierre_1 = vela_1["close"]
    maximo_1 = vela_1["high"]
    minimo_1 = vela_1["low"]

    # ==========================================
    # SEGUNDA VELA
    # = SOLDADO 2
    # ==========================================

    vela_2 = velas[-2]

    apertura_2 = vela_2["open"]
    cierre_2 = vela_2["close"]
    maximo_2 = vela_2["high"]
    minimo_2 = vela_2["low"]

    # ==========================================
    # TERCERA VELA
    # = SOLDADO 3
    # ==========================================

    vela_3 = velas[-1]

    apertura_3 = vela_3["open"]
    cierre_3 = vela_3["close"]
    maximo_3 = vela_3["high"]
    minimo_3 = vela_3["low"]

    # ==========================================
    # RANGOS
    # ==========================================

    rango_1 = maximo_1 - minimo_1
    rango_2 = maximo_2 - minimo_2
    rango_3 = maximo_3 - minimo_3

    # ==========================================
    # CUERPOS
    # ==========================================

    cuerpo_1 = abs(
        cierre_1 - apertura_1
    )

    cuerpo_2 = abs(
        cierre_2 - apertura_2
    )

    cuerpo_3 = abs(
        cierre_3 - apertura_3
    )

    # ==========================================
    # VALIDACIONES BÁSICAS
    # ==========================================

    if (
        rango_1 <= 0
        or
        rango_2 <= 0
        or
        rango_3 <= 0
    ):
        return False

    if (
        cuerpo_1 <= 0
        or
        cuerpo_2 <= 0
        or
        cuerpo_3 <= 0
    ):
        return False

    # ==========================================
    # CONDICIÓN 1
    # LAS 3 VELAS SON ALCISTAS
    # ==========================================

    vela_1_verde = (
        cierre_1 > apertura_1
    )

    if vela_1_verde == False:
        return False

    vela_2_verde = (
        cierre_2 > apertura_2
    )

    if vela_2_verde == False:
        return False

    vela_3_verde = (
        cierre_3 > apertura_3
    )

    if vela_3_verde == False:
        return False

    # ==========================================
    # CONDICIÓN 2
    # LAS 3 VELAS TIENEN CUERPOS IMPORTANTES
    # ==========================================

    vela_1_grande = (
        cuerpo_1 >= rango_1 * 0.50
    )

    if vela_1_grande == False:
        return False

    vela_2_grande = (
        cuerpo_2 >= rango_2 * 0.50
    )

    if vela_2_grande == False:
        return False

    vela_3_grande = (
        cuerpo_3 >= rango_3 * 0.50
    )

    if vela_3_grande == False:
        return False

    # ==========================================
    # CONDICIÓN 3
    # CADA CIERRE ES SUPERIOR AL ANTERIOR
    # ==========================================

    escalones_alcistas = (
        cierre_2 > cierre_1
        and
        cierre_3 > cierre_2
    )

    if escalones_alcistas == False:
        return False

    # ==========================================
    # CONDICIÓN 4
    # LAS APERTURAS DE LAS VELAS 2 Y 3
    # DEBEN ESTAR DENTRO DEL CUERPO
    # DE LA VELA ANTERIOR
    # ==========================================

    apertura_2_dentro = (
        apertura_2 >= apertura_1
        and
        apertura_2 <= cierre_1
    )

    if apertura_2_dentro == False:
        return False

    apertura_3_dentro = (
        apertura_3 >= apertura_2
        and
        apertura_3 <= cierre_2
    )

    if apertura_3_dentro == False:
        return False

    # ==========================================
    # CONDICIÓN 5
    # MECHA SUPERIOR PEQUEÑA
    #
    # BUSCAMOS QUE CIERREN CERCA DEL MÁXIMO
    # ==========================================

    mecha_superior_1 = (
        maximo_1 - cierre_1
    )

    mecha_superior_2 = (
        maximo_2 - cierre_2
    )

    mecha_superior_3 = (
        maximo_3 - cierre_3
    )

    mecha_superior_pequena_1 = (
        mecha_superior_1 <= rango_1 * 0.20
    )

    mecha_superior_pequena_2 = (
        mecha_superior_2 <= rango_2 * 0.20
    )

    mecha_superior_pequena_3 = (
        mecha_superior_3 <= rango_3 * 0.20
    )

    if (
        mecha_superior_pequena_1 == False
        or
        mecha_superior_pequena_2 == False
        or
        mecha_superior_pequena_3 == False
    ):
        return False

    # ==========================================
    # CONDICIÓN 6
    # LAS VELAS NO DEBEN SER EXCESIVAMENTE
    # GRANDES RESPECTO A LA ANTERIOR
    #
    # EVITA DETECTAR UNA VELA EXPLOSIVA
    # ==========================================

    segunda_no_exagerada = (
        cuerpo_2 <= cuerpo_1 * 1.50
    )

    tercera_no_exagerada = (
        cuerpo_3 <= cuerpo_2 * 1.50
    )

    if (
        segunda_no_exagerada == False
        or
        tercera_no_exagerada == False
    ):
        return False

    # ==========================================
    # MÁXIMO DEL PATRÓN
    # ==========================================

    maximo_tres_soldados = max(
        maximo_1,
        maximo_2,
        maximo_3
    )

    # ==========================================
    # TRES SOLDADOS BLANCOS
    # ==========================================

    es_tres_soldados = (
        vela_1_verde
        and
        vela_2_verde
        and
        vela_3_verde
        and
        vela_1_grande
        and
        vela_2_grande
        and
        vela_3_grande
        and
        escalones_alcistas
        and
        apertura_2_dentro
        and
        apertura_3_dentro
        and
        mecha_superior_pequena_1
        and
        mecha_superior_pequena_2
        and
        mecha_superior_pequena_3
        and
        segunda_no_exagerada
        and
        tercera_no_exagerada
    )
    
    # ==========================================
    # Calcular el volumen relativo - RVOL
    # ==========================================
    if es_tres_soldados:
        volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    # ==========================================
    # INFORMACIÓN
    # ==========================================

    if es_tres_soldados:

        print(
            f"⚔️🟢 TRES SOLDADOS BLANCOS DETECTADOS: "
            f"{symbol}"
        )

        print(
            f"VELA 1 - SOLDADO 1\n"
            f"Open: {apertura_1}\n"
            f"Close: {cierre_1}\n"
            f"High: {maximo_1}\n"
            f"Low: {minimo_1}\n"
            f"Cuerpo: {cuerpo_1}\n"
            f"Rango: {rango_1}"
        )

        print(
            f"VELA 2 - SOLDADO 2\n"
            f"Open: {apertura_2}\n"
            f"Close: {cierre_2}\n"
            f"High: {maximo_2}\n"
            f"Low: {minimo_2}\n"
            f"Cuerpo: {cuerpo_2}\n"
            f"Rango: {rango_2}"
        )

        print(
            f"VELA 3 - SOLDADO 3\n"
            f"Open: {apertura_3}\n"
            f"Close: {cierre_3}\n"
            f"High: {maximo_3}\n"
            f"Low: {minimo_3}\n"
            f"Cuerpo: {cuerpo_3}\n"
            f"Rango: {rango_3}"
        )

        print(
            f"Cuerpo vela 1: "
            f"{cuerpo_1}"
        )

        print(
            f"Cuerpo vela 2: "
            f"{cuerpo_2}"
        )

        print(
            f"Cuerpo vela 3: "
            f"{cuerpo_3}"
        )

        print(
            f"Escalones alcistas: "
            f"{escalones_alcistas}"
        )

        print(
            f"Apertura vela 2 dentro: "
            f"{apertura_2_dentro}"
        )

        print(
            f"Apertura vela 3 dentro: "
            f"{apertura_3_dentro}"
        )

        print(
            f"Mecha superior vela 1: "
            f"{mecha_superior_1}"
        )

        print(
            f"Mecha superior vela 2: "
            f"{mecha_superior_2}"
        )

        print(
            f"Mecha superior vela 3: "
            f"{mecha_superior_3}"
        )

        print(
            f"Máximo patrón: "
            f"{maximo_tres_soldados}"
        )

        print(
            f"Close actual cuarta vela: "
            f"{close}"
        )

        print(
            f"Confirmación: "
            f"{close > maximo_tres_soldados}\n"
            f"Volumen fuerte - RVOL: {volumen_fuerte_rvol}"
        )

    # ==========================================
    # CONFIRMACIÓN
    #
    # LA CUARTA VELA TODAVÍA SE ESTÁ FORMANDO
    # ==========================================

    confirmacion = (
        close > maximo_tres_soldados
    )

    # ==========================================
    # COMPRA
    # ==========================================

    return (
        es_tres_soldados
        and
        confirmacion
        and
        volumen_fuerte_rvol
    )

def calcular_volumen_relativo_rvol(symbol,volume):
    
    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)
        
    if len(velas) < 20:
        return False
    
    # ==========================================
    # VOLUMEN PROMEDIO DE LAS ÚLTIMAS 20 VELAS
    # ==========================================

    ultimas_20 = velas[-20:]

    volumen_promedio_20 = sum(
        v["volume"]
        for v in ultimas_20
    ) / 20
    
    #if volumen_promedio_20 <= 0:
    #    return False

    # ==========================================
    # RVOL
    # ==========================================
    
    rvol = (volume / volumen_promedio_20)
    
    volumen_fuerte = (
        rvol >= RVOL
    )
    
    print(
        f"CALCULAR EL VOLUMEN RELATIVO - RVOL\n"
        f"Symbol {symbol}\n"
        f"Volumen de referencia: {volume}\n"
        f"Volumen promedio de 20 velas: {volumen_promedio_20}\n"
        f"RVOL: {rvol:.2f}\n"
        f"Volumen fuerte: {volumen_fuerte}"
    )
    
    return volumen_fuerte

def analizar_moneda(symbol,close,open_time,open_price, volume):

    try:
        
        if simbolo_esta_bloqueado(symbol,open_time):
            return False
        
        # ==========================================
        # MARTILLO
        # ==========================================

        if martillo(symbol, close, volume):
            return True
        
        # ==========================================
        # MARUBOZU ALCISTA
        # ==========================================

        if marubozu_alcista(symbol, close, volume):
            return True
        
        # ==========================================
        # ENVOLVENTE ALCISTA
        # ==========================================

        if envolvente_alcista(symbol, close, volume):
            return True
        
        # ==========================================
        # HARAMI ALCISTA
        # ==========================================

        if harami_alcista(symbol, close, volume):
            return True
        
        # ==========================================
        # SUELO PINZAS
        # ==========================================

        if suelo_pinzas(symbol, close, volume):
            return True

        # ==========================================
        # SUELO PINZAS
        # ==========================================

        if contraataque_alcista(symbol, close, volume):
            return True

        # ==========================================
        # CLARA ENTRE LAS NUBES
        # ==========================================

        if clara_entre_las_nubes(symbol, close, volume):
            return True

        # ==========================================
        # MARTILLO INVERTIDO
        # ==========================================

        if martillo_invertido(symbol, close, volume):
            return True

        # ==========================================
        # DOJI LIBÉLULA
        # ==========================================

        if doji_libelula(symbol, close, volume):
            return True
        
        # ==========================================
        # DOJI RICKSHAW
        # ==========================================

        if doji_rickshaw(symbol, close, volume):
            return True
        
        # ==========================================
        # DOJI DE PIERNAS LARGAS
        # ==========================================

        if doji_piernas_largas(symbol, close, volume):
            return True

        # ==========================================
        # TRES SOLDADOS BLANCOS
        # ==========================================

        if tres_soldados_blancos(symbol, close, volume):
            return True
        
        # ==========================================
        # ESTRELLA MATUTINA
        # ==========================================

        if estrella_matutina(symbol, close, volume):
            return True
        
        # ==========================================
        # TRES ESCALONES ALCISTAS
        # ==========================================

        if tres_escalones_alcistas(symbol, close, volume):
            return True
        
        # ==========================================
        # BEBÉ ABANDONADO
        # ==========================================
        if bebe_abandonado_alcista(symbol, close, volume):
            return True
        
        return False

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

def obtener_balance():
    """
    Durante desarrollo utilizamos la variable usdc.

    En producción esta función podrá sustituirse
    por una consulta real a Binance.
    """

    """
    balance = client.get_asset_balance(
        asset="USDC"
    )

    return float(balance["free"])
    """
    
    
    global usdc

    return float(usdc)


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

def ajustar_cantidad_stepSize(symbol, cantidad):

    try:
        # Validar que exista el símbolo
        if symbol not in INFO_SIMBOLOS:
            raise KeyError(
                f"❌ El símbolo '{symbol}' no existe en INFO_SIMBOLOS"
            )

        info = INFO_SIMBOLOS[symbol]

        # Buscar filtro de cantidad
        lot_filter = next(
            (
                f for f in info["filters"]
                if f["filterType"] in ["LOT_SIZE", "MARKET_LOT_SIZE"]
            ),
            None
        )

        if lot_filter is None:
            raise ValueError(
                f"❌ El símbolo '{symbol}' no tiene filtro LOT_SIZE ni MARKET_LOT_SIZE"
            )

        print(f"Filtro {lot_filter}")

        # Obtener parámetros del filtro
        try:
            step = Decimal(lot_filter["stepSize"])
            min_qty = Decimal(lot_filter["minQty"])
            max_qty = Decimal(lot_filter["maxQty"])
        except KeyError as e:
            print(f"❌ El filtro de '{symbol}' no contiene el campo requerido: {e}")
            enviar_mensaje_telegram(f"El filtro de '{symbol}' no contiene el campo requerido: {e}")
        except InvalidOperation as e:
            print(f"❌ Los valores de cantidad del símbolo '{symbol}' no son decimales válidos")
            enviar_mensaje_telegram(f"Los valores de cantidad del símbolo '{symbol}' no son decimales válidos")
        # Convertir cantidad
        try:
            cantidad = Decimal(str(cantidad))
        except (InvalidOperation, ValueError, TypeError) as e:
            print(f"❌ La cantidad '{cantidad}' no es válida")
            enviar_mensaje_telegram(f"La cantidad '{cantidad}' no es válida")

        # Validar cantidad positiva
        if cantidad <= 0:
            raise ValueError(
                f"❌ La cantidad debe ser mayor que 0. Recibido: {cantidad}"
            )

        # Ajustar al múltiplo permitido
        cantidad_ajustada = (
            cantidad // step
        ) * step

        # Normalizar decimales
        cantidad_ajustada = cantidad_ajustada.quantize(
            step,
            rounding=ROUND_DOWN
        )

        print(f"Ajuste {format(cantidad_ajustada, 'f')}")

        # Validar mínimo permitido
        if cantidad_ajustada < min_qty:
            raise ValueError(
                f"❌ Cantidad ajustada {cantidad_ajustada} menor que minQty {min_qty}"
            )

        # Validar máximo permitido
        if cantidad_ajustada > max_qty:
            raise ValueError(
                f"❌ Cantidad ajustada {cantidad_ajustada} mayor que maxQty {max_qty}"
            )

        return format(cantidad_ajustada, "f")

    except (KeyError, ValueError, InvalidOperation) as e:
        print(f"❌ Error ajustando cantidad para {symbol}: {e}")        
        enviar_mensaje_telegram(f"Error ajustando cantidad para {symbol}: {e}")

    except Exception as e:
        print(f"❌ Error inesperado ajustando cantidad ajustar_cantidad_stepSize({symbol}): {e}")        
        enviar_mensaje_telegram(f"Error inesperado ajustando cantidad ajustar_cantidad_stepSize({symbol}): {e}")

def tiempo_maximo_posicion_alcanzado(symbol):

    try:

        if symbol not in posiciones:
            return False

        posicion = posiciones[symbol]

        fecha_compra = posicion.get("fecha_compra")

        if fecha_compra is None:
            print(
                f"⚠️ {symbol} no tiene fecha_compra"
            )
            return False

        tiempo_abierta = (
            time.time() * 1000 - fecha_compra
        ) / 1000

        if tiempo_abierta >= TIEMPO_MAXIMO_POSICION:

            print(
                f"⏰ TIME STOP 24 HORAS: {symbol}\n"
                f"Tiempo abierta: "
                f"{tiempo_abierta / 3600:.2f} horas"
            )

            enviar_mensaje_telegram(
                f"⏰ TIME STOP 24 HORAS\n"
                f"Símbolo: {symbol}\n"
                f"Tiempo abierta: "
                f"{tiempo_abierta / 3600:.2f} horas"
            )

            return True

        return False

    except Exception as e:

        print(
            f"❌ Error comprobando tiempo máximo "
            f"de {symbol}: {e}"
        )

        enviar_mensaje_telegram(
            f"Error comprobando tiempo máximo de {symbol}:\n{e}"
        )

        return False

def comprar(symbol):
    
    try:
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
            "fecha_compra": int(time.time() * 1000),
            "dia_operacion": obtener_dia_trading()
            #"estado": "ABIERTA"
        }
        
        enviar_mensaje_telegram(
            f"===COMPRA REALIZADA=== \n "
            f"Precio de compra: {symbol} \n "
        )
        
        print(order)
        print(posiciones)
        
        guardar_posicion()
        
        return True
    
    except BinanceAPIException as e:
        print("❌ Error de la API de Binance")
        print(f"Código: {e.code}")
        print(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
        
        return False

    except BinanceOrderException as e:
        print("❌ Error al crear la orden")
        print(f"Código: {e.code}")
        print(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error al crear la orden\nCódigo {e.code}\nMensaje {e.message}")
        
        return False

    except Exception as e:
        print("❌ Error inesperado")
        print(f"Tipo: {type(e).__name__}")
        print(f"Mensaje: {e}")
        
        enviar_mensaje_telegram(f"Error inesperado\nTipo {type(e).__name__}\nMensaje {e}")
        
        return False

def vender(symbol, precio,perdida):
    
    try:
        venta_realizada = False
        
        if symbol in posiciones:

            posicion = posiciones[symbol]
            
            
            # ==========================================
            # TAKE PROFIT
            # ==========================================

            if precio >= posicion["take_profit"]:
                
                precio_promedio = estimar_precio_promedio_venta(
                    symbol,
                    float(posicion["cantidad_vendible"])
                )

                print(precio_promedio)

                if (
                    precio_promedio
                    and
                    precio_promedio["precio_promedio"]
                    >= posicion["take_profit"]
                    and
                    precio_promedio["liquidez_completa"]
                ):

                    print("Vender por Take Profit")

                    venta_realizada = True

            # ==========================================
            # TIME STOP DE 24 HORAS
            # ==========================================

            elif tiempo_maximo_posicion_alcanzado(symbol):

                print(
                    f"⏰ Vender {symbol} por superar "
                    f"las 24 horas"
                )

                venta_realizada = True
                
            # ==========================================
            # STOP LOSS POR PRECIO
            # ==========================================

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

            capital_invertido = float(
                posicion["capital_invertido"]
            )

            ganancia = (
                usdc_neto
                - capital_invertido
            )

            dia_operacion = posicion.get(
                "dia_operacion"
            )

            print(order)

            print(
                f"💰 Capital invertido: "
                f"{capital_invertido:.8f}"
            )

            print(
                f"💰 USDC recibido: "
                f"{usdc_neto:.8f}"
            )

            print(
                f"📈 Ganancia operación: "
                f"{ganancia:.8f} USDC"
            )

            usdc = usdc + usdc_neto

            # Registrar la ganancia antes de eliminar
            # la información de la posición.
            registrar_ganancia_diaria(
                ganancia,
                dia_operacion
            )

            del posiciones[symbol]

            remove_symbol(symbol)

            enviar_mensaje_telegram(
                f"===VENTA REALIZADA===\n"
                f"Símbolo: {symbol}\n"
                f"Ganancia: {ganancia:.8f} USDC\n"
                f"Balance: {usdc:.8f} USDC\n"
            )

            guardar_posicion()

            # Ahora que la posición terminó,
            # podemos comprobar si ya cambió el día.
            actualizar_dia_trading()

            return venta_realizada
            
    except BinanceAPIException as e:
        print("❌ Error de la API de Binance")
        print(f"Código: {e.code}")
        print(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
        
        return False

    except BinanceOrderException as e:
        print("❌ Error al crear la orden de venta")
        print(f"Código: {e.code}")
        print(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error al crear la orden de venta\nCódigo {e.code}\nMensaje {e.message}")

        return False

    except Exception as e:
        print("❌ Error inesperado")
        print(f"Tipo: {type(e).__name__}")
        print(f"Mensaje: {e}")
        
        enviar_mensaje_telegram(f"Error inesperado\nTipo {type(e).__name__}\nMensaje {e}")

        return False

def estimar_precio_promedio_venta(symbol, cantidad):
    try:
        cantidad = float(cantidad)

        if cantidad <= 0:
            raise ValueError(
                f"La cantidad debe ser mayor que 0. Recibido: {cantidad}"
            )

        # Obtener order book
        try:
            book = client.get_order_book(
                symbol=symbol,
                limit=100
            )
        except Exception as e:
            
            print(f"❌ Error obteniendo order book de {symbol}: {e}")
            
            enviar_mensaje_telegram(f"Error obteniendo order book de {symbol}\nMensaje {e}")
            
            return None

        # Validar respuesta
        if not book or "bids" not in book:
            print(f"❌ Order book inválido para {symbol}: {book}")
            
            enviar_mensaje_telegram(f"Order book inválido para {symbol}: {book}")
            
            return None

        cantidad_restante = cantidad
        importe_total = 0.0

        for precio, volumen in book["bids"]:

            try:
                precio = float(precio)
                volumen = float(volumen)
            except (ValueError, TypeError) as e:
                print(
                    f"❌ Error convirtiendo bid de {symbol}: "
                    f"precio={precio}, volumen={volumen}, error={e}"
                )
                
                enviar_mensaje_telegram(
                    f"Error convirtiendo bid de {symbol}:\n"
                    f"precio={precio}, volumen={volumen}, error={e}"
                )
                
                continue

            if precio <= 0 or volumen <= 0:
                continue

            vendido = min(
                cantidad_restante,
                volumen
            )

            importe_total += vendido * precio
            cantidad_restante -= vendido

            if cantidad_restante <= 0:
                cantidad_restante = 0.0
                break

        cantidad_vendida = cantidad - cantidad_restante

        # No hubo liquidez
        if cantidad_vendida <= 0:
            return {
                "precio_promedio": None,
                "importe_total": 0.0,
                "cantidad_vendida": 0.0,
                "cantidad_faltante": cantidad,
                "liquidez_completa": False
            }

        precio_promedio = (
            importe_total / cantidad_vendida
        )

        return {
            "precio_promedio": precio_promedio,
            "importe_total": importe_total,
            "cantidad_vendida": cantidad_vendida,
            "cantidad_faltante": cantidad_restante,
            "liquidez_completa": cantidad_restante <= 0
        }

    except ValueError as e:
        print(f"❌ Cantidad inválida para {symbol}: {e}")
        
        enviar_mensaje_telegram(f"Cantidad inválida para {symbol}:\nMensaje {e}")
        
        return None

    except Exception as e:
        print(
            f"❌ Error inesperado en "
            f"estimar_precio_promedio_venta({symbol}): {e}"
        )
        
        enviar_mensaje_telegram(f"Error inesperado en estimar_precio_promedio_venta({symbol}):\nMensaje {e}")
        
        return None
  
def restart_socket():
    global conn_key

    with socket_lock:
        try:
            with symbols_lock:
                symbols = symbols_socket.copy()
                streams = [
                    f"{symbol.lower()}@kline_{INTERVAL}"
                    for symbol in symbols
                ]

            old_conn = conn_key

            # Detener el socket anterior
            if old_conn:
                try:
                    twm.stop_socket(old_conn)
                except Exception as e:
                    print(f"❌ Error al detener el socket anterior:")
                    print(f"Tipo: {type(e).__name__}")
                    print(f"Mensaje: {e}")
                    
                    enviar_mensaje_telegram(f"Error al detener el socket anterior\nTipo {type(e).__name__}\nMensaje {e}")

            # Si no hay streams, no iniciar uno nuevo
            if not streams:
                conn_key = None
                return

            # Crear el nuevo socket
            try:
                conn_key = twm.start_multiplex_socket(
                    callback=recibir_mensaje,
                    streams=streams
                )
            except Exception as e:
                conn_key = None
                print(f"❌ Error al iniciar el socket:")
                print(f"Tipo: {type(e).__name__}")
                print(f"Mensaje: {e}")
                
                enviar_mensaje_telegram(f"Error al iniciar el socket:\nTipo {type(e).__name__}\nMensaje {e}")

        except Exception as e:
            print(f"❌ Error inesperado en restart_socket():")
            print(f"Tipo: {type(e).__name__}")
            print(f"Mensaje: {e}")
            
            enviar_mensaje_telegram(f"Error inesperado en restart_socket():\nTipo {type(e).__name__}\nMensaje {e}")

def recibir_mensaje(msg):
    
    global ultimo_mensaje_ws

    ultimo_mensaje_ws = time.time()
    
    if "data" not in msg:
        print(
            "Mensaje websocket no válido:",
            msg
        )
        
        enviar_mensaje_telegram(f"Mensaje websocket no válido: {msg}")
        
        return
    
    colaMsg.put(msg)

def procesar(msg):
    
    try:
        
        # -----------------------------
        # DATOS DE LA VELA ACTUAL
        # -----------------------------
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
        
        # -----------------------------
        # EVALUAR ENTRADA
        # -----------------------------
        
        if len(posiciones) < MAX_POSICIONES:
            if not objetivo_diario_alcanzado():

                if analizar_moneda(
                    symbol,
                    close,
                    open_time,
                    open_price,
                    volume
                ):

                    actualizar_simbolos(symbol)

                    comprar(symbol)
        
        # -----------------------------
        # GESTIONAR POSICIÓN
        # -----------------------------        
        
        if symbol in posiciones:
            vender(symbol,close,False)
            bloquear_simbolo_hasta_cierre(symbol,open_time)
        
        # Si todavía está abierta,
        # no se actualiza la vela, y tampoco,
        # no recalculamos ATR de vela cerrada
        
        if not kline["x"]:
            return
        
        # -----------------------------
        # ACTUALIZAR MEMORIA
        # -----------------------------
        
        liberar_simbolo_si_cerro(symbol,open_time)
        actualizar_vela(symbol,kline)
        actualizar_atr(symbol)
        
                
        
    except Exception as e:
        
        print(f"❌ Error inesperado en procesar la vela {symbol}")
        print(f"Tipo: {type(e).__name__}")
        print(f"Mensaje: {e}")
        
        enviar_mensaje_telegram("Error inesperado en procesar la vela")
    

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
            print(f"❌ Error procesando mensaje:")
            print(f"Tipo: {type(e).__name__}")
            print(f"Mensaje: {e}")

            enviar_mensaje_telegram(
                f"Error en procesar mensaje:\n{e}"
            )

        finally:
            colaMsg.task_done()

def watchdog_websocket():

    global ultimo_mensaje_ws

    while True:

        try:

            tiempo_sin_mensaje = (
                time.time() - ultimo_mensaje_ws
            )

            if tiempo_sin_mensaje > 60 * 2:

                print(
                    f"⚠️ WebSocket congelado. "
                    f"Sin mensajes durante "
                    f"{tiempo_sin_mensaje:.0f} segundos."
                )

                enviar_mensaje_telegram(
                    "⚠️ WebSocket congelado. Reiniciando socket."
                )

                restart_socket()

                ultimo_mensaje_ws = time.time()

        except Exception as e:

            print(
                f"❌ Error en watchdog WebSocket: "
                f"{type(e).__name__}: {e}"
            )

        time.sleep(10)

Thread(
    target=procesar_cola,
    daemon=True
).start()

Thread(
    target=watchdog_websocket,
    daemon=True
).start()

cargar_posicion()
cargar_resultado_diario()
actualizar_exchange_info()
actualizar_top20()

while True:
    
    try:

        esperar_hasta_siguiente_intervalo(5)
        
        actualizar_dia_trading()

        actualizar_exchange_info()

        actualizar_top20()

    except Exception as e:

        print(f"❌ Error ciclo principal:")
        print(f"Tipo: {type(e).__name__}")
        print(f"Mensaje: {e}")

        enviar_mensaje_telegram(
            f"Error ciclo principal\n{e}"
        )

        time.sleep(10)