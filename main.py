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
from flask import Flask, jsonify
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
TAKE_PROFIT_MIN_PCT = 0.001   # 0.1%
TAKE_PROFIT_MAX_PCT = 0.01    # 1%
MAX_POSICIONES = 1

RSI_PERIODO = 10
RSI_NIVEL_SOBRECOMPRA = 70.0

# Necesitamos el RSI anterior y el actual
RSI_VALORES_MEMORIA = 2

MA_PERIODO = 10

# 14 períodos para calcular el primer RSI,
# más una vela para disponer de 14 cambios
VELAS_MEMORIA = 100

ARCHIVO_POSICION = "posicion_actual.json"

# ==========================================================
# CONTROL DE GANANCIA DIARIA
# ==========================================================

GANANCIA_DIARIA_OBJETIVO = 0.01       # 1%
HORA_INICIO_DIA = 19                  # 19:00 Colombia
ARCHIVO_RESULTADO_DIARIO = "resultado_diario.json"

from zoneinfo import ZoneInfo

ZONA_COLOMBIA = ZoneInfo("America/Bogota")

RVOL = 1.20

CONSOLA = config("CONSOLA", cast=bool)

# ==========================================
# CONTROL DINÁMICO DEL WEBSOCKET
# ==========================================

TIEMPO_SIN_MENSAJES_CON_POSICION = 60

TIEMPO_SIN_MENSAJES_SIN_POSICION = 360

INTERVALO_REINTENTO = 30

TIEMPO_MINIMO_RESTART = 10

# Administrador WebSocket
twm = None

# Identificador de la suscripción
conn_key = None

# Streams actualmente suscritos
streams_actuales = set()

# Control de reinicios
ultimo_restart_socket = 0
ultimo_intento_reconexion = 0

# Control de actividad
ultimo_mensaje_ws = 0
inicio_socket = 0

# Identificador de generación de conexión
socket_generation = 0

resultado_diario = {}


usdc = 20

velas_memoria = {}
# Estado incremental del RSI por símbolo
rsi_estado = {}

# Estado de la MA20 por símbolo
ma_memoria = {}

symbols_lock = Lock()
socket_lock = Lock()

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

app = Flask(__name__)

def imprimir(*mensajes, sep=" ", end="\n"):
    """
    Función centralizada para todos los mensajes
    de consola del bot.
    """
    try:
        
        if CONSOLA:
            print(
                *mensajes,
                sep=sep,
                end=end,
                flush=True
            )

    except Exception as e:
        print(f"Error en imprimir(): {e}")

def obtener_balance_referencia():
    global resultado_diario
    global usdc
    try:
        balance = resultado_diario.get("balance_inicial")
        
        if balance is not None and float(balance) > 0:
            return float(balance)
        
        return float(usdc)
    
    except Exception as e:
        imprimir(f"Error obteniendo balance de referencia: {e}")
    return float(usdc)

def obtener_hora_colombia():
    return datetime.now(ZONA_COLOMBIA)

def obtener_dia_trading():
    """
    Devuelve el día de trading actual.

    El día comienza a las 19:00 hora de Colombia.

    Ejemplo:

    26/08 18:59 -> día de trading 25/08
    26/08 19:00 -> día de trading 26/08
    """

    ahora = obtener_hora_colombia()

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

        imprimir(
            f"⏳ Nuevo día detectado, pero existe "
            f"una posición abierta."
        )

        imprimir(
            f"Día anterior: {dia_guardado}"
        )

        imprimir(
            f"Nuevo día: {dia_actual}"
        )

        return

    # No hay posición abierta.
    # Podemos comenzar el nuevo día.

    imprimir(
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

    imprimir(
        f"🆕 Nuevo día de trading: {dia}"
    )

    imprimir(
        f"💰 Balance inicial: "
        f"{balance_actual:.8f} USDC"
    )

    imprimir(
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

        imprimir(
            f"💾 Resultado diario guardado en "
            f"{ARCHIVO_RESULTADO_DIARIO}"
        )

    except Exception as e:

        imprimir(
            f"❌ Error guardando resultado diario: {e}"
        )

        enviar_mensaje_telegram(
            f"Error guardando resultado diario:\n{e}"
        )

def cargar_resultado_diario():

    global resultado_diario

    dia_actual = obtener_dia_trading()

    imprimir(
        f"Hora Colombia: {obtener_hora_colombia():%Y-%m-%d %H:%M:%S}"
    )
    
    try:

        if not os.path.exists(
            ARCHIVO_RESULTADO_DIARIO
        ):

            imprimir(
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

            imprimir(
                f"🔄 Nuevo día de trading.\n"
                f"Anterior: {dia_guardado}\n"
                f"Actual: {dia_actual}"
            )

            # Si existe una posición restaurada,
            # conservamos el registro anterior.
            if posiciones:

                imprimir(
                    "⏳ Existe una posición abierta.\n"
                    "Se conserva el resultado diario anterior."
                )

                resultado_diario = datos

                return
            
            crear_nuevo_dia(dia_actual)

            return

        resultado_diario = datos

        imprimir(
            "♻️ Resultado diario restaurado:"
        )

        imprimir(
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

        imprimir(
            f"❌ Archivo resultado diario corrupto: {e}"
        )

        enviar_mensaje_telegram(
            f"Archivo resultado diario corrupto:\n{e}"
        )

        crear_nuevo_dia(dia_actual)

    except Exception as e:

        imprimir(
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

            imprimir(
                f"ℹ️ Ganancia de operación perteneciente "
                f"al día {dia_operacion}."
            )

            imprimir(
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

        imprimir(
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

        imprimir(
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

        imprimir(
            f"❌ Error notificando objetivo diario: {e}"
        )


def esperar_hasta_siguiente_intervalo(intervalo_minutos):
    try:
        if not isinstance(intervalo_minutos, int):
            raise TypeError("❌ El intervalo debe ser un número.")

        if intervalo_minutos <= 0:
            raise ValueError("❌ El intervalo debe ser mayor que 0.")

        ahora = obtener_hora_colombia()

        segundos_restantes = (
            (intervalo_minutos - ahora.minute % intervalo_minutos) * 60
            - ahora.second
            - ahora.microsecond / 1_000_000
        )

        if segundos_restantes <= 0:
            segundos_restantes += intervalo_minutos * 60

        imprimir(f"Esperando {segundos_restantes:.2f} segundos...")

        time.sleep(segundos_restantes + 1)

    except TypeError as e:
        imprimir(f"❌ Error de tipo: {e}")

    except ValueError as e:
        imprimir(f"❌ Valor inválido: {e}")

    except OverflowError as e:
        imprimir(f"❌ El intervalo es demasiado grande: {e}")

    except KeyboardInterrupt:
        imprimir("\n❌ Espera interrumpida por el usuario.")

    except Exception as e:
        imprimir(f"❌ Error inesperado en esperar_hasta_siguiente_intervalo({intervalo_minutos}): {e}")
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

            imprimir(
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

        imprimir(
            f"💾 Posición guardada en "
            f"{ARCHIVO_POSICION}"
        )

    except Exception as e:

        imprimir(
            f"❌ Error guardando posición: {e}"
        )

        enviar_mensaje_telegram(
            f"Error guardando posición:\n{e}"
        )


def cargar_posicion():

    try:

        if not os.path.exists(ARCHIVO_POSICION):

            imprimir(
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

        imprimir(fecha)
        Y si quieres saber cuánto tiempo lleva abierta:
        tiempo_abierta = (
            int(time.time() * 1000)
            - posicion["fecha_compra"]
        ) / 1000
        """

        if not symbol or not posicion:

            imprimir(
                "⚠️ Archivo de posición vacío o inválido."
            )

            return False

        posiciones[symbol] = posicion

        # Importante:
        # restauramos también el símbolo como posición abierta.
        with symbols_lock:
            posiciones_abiertas.add(symbol)

        imprimir(
            f"♻️ Posición restaurada: {symbol}"
        )

        imprimir(
            posiciones[symbol]
        )

        enviar_mensaje_telegram(
            f"♻️ Posición restaurada al iniciar el programa:\n"
            f"{symbol}\n"
            f"Precio compra: {posicion['precio_compra']}"
        )
        
        return True

    except json.JSONDecodeError as e:

        imprimir(
            f"❌ Archivo de posición corrupto: {e}"
        )

        enviar_mensaje_telegram(
            f"Archivo de posición corrupto:\n{e}"
        )

        return False

    except Exception as e:

        imprimir(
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
                imprimir("❌ Error de la API de Binance")
                imprimir(f"Código: {e.code}")
                imprimir(f"Mensaje: {e.message}")
                
                enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
                
                continue
            except BinanceRequestException as e:
                imprimir(f"❌ Error de conexión con Binance: Symbol {s} Mensaje {e}")
            
                enviar_mensaje_telegram(f"Error de conexión con Binance: Symbol {s} Mensaje {e}")
                
                continue
            except (KeyError, TypeError) as e:
                imprimir(f"❌ Error de datos: Symbol {s} Mensaje {e}")
            
                enviar_mensaje_telegram(f"Error de datos: Symbol {s} Mensaje {e}")
                
                continue

        # Solo actualizamos las variables globales si todo salió bien
        SIMBOLOS_HABILITADOS = simbolos
        INFO_SIMBOLOS = informacion
        ultimo_refresh = time.time()

        imprimir(f"✅ Exchange info actualizado: {len(simbolos)} símbolos")

    except Exception as e:
        imprimir(f"❌ Error inesperado en actualizar_exchange_info(): {e}")
        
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
                imprimir(f"⚠️ Error Binance no devolvió velas para {symbol}")
                
                enviar_mensaje_telegram(f"Error Binance no devolvió velas para {symbol}")
                
                continue

            # Eliminamos la última vela porque puede estar todavía abierta
            klines.pop()

            if len(klines) < VELAS_MEMORIA:                
                imprimir(f"⚠️ Error No hay suficientes velas para {symbol}")
                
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

            with symbols_lock:

                velas_memoria[symbol] = velas

            # Inicializar el RSI después de guardar las velas.
            # Esta función hace el cálculo completo una sola vez.
            inicializar_rsi(symbol)

        except BinanceAPIException as e:
            imprimir("❌ Error de la API de Binance")
            imprimir(f"Código: {e.code}")
            imprimir(f"Mensaje: {e.message}")
            
            enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
            
            continue

        except BinanceRequestException as e:
            imprimir(f"❌ Error de conexión con Binance: Symbol {symbol} Mensaje {e}")
            
            enviar_mensaje_telegram(f"Error de conexión con Binance: Symbol {symbol} Mensaje {e}")
            
            continue

        except (ValueError, TypeError, IndexError) as e:
            imprimir(f"❌ Error de datos: Symbol {symbol} Mensaje {e}")
            
            enviar_mensaje_telegram(f"Error de datos: Symbol {symbol} Mensaje {e}")
            
            continue

        except Exception as e:
            imprimir(f"❌ Error inesperado en cargar_velas_iniciales({symbol}): {e}")
            
            enviar_mensaje_telegram(f"Error inesperado en cargar_velas_iniciales({symbol}): {e}")
            
            continue

def actualizar_vela(symbol, kline):
    try:
        campos_requeridos = ["t", "o", "h", "l", "c", "v"]

        # Validar campos
        for campo in campos_requeridos:
            if campo not in kline:
                
                imprimir(f"❌ Kline inválida para {symbol}: falta '{campo}'")
                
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
            
            imprimir(f"❌ Datos numéricos inválidos para {symbol}: {e}")
            
            enviar_mensaje_telegram(f"Datos numéricos inválidos para {symbol}: {e}")
            
            return

        # Modificar memoria de forma segura
        with symbols_lock:
            if symbol not in velas_memoria:
                
                imprimir(f"❌ Símbolo no encontrado en velas_memoria: {symbol}")
                
                enviar_mensaje_telegram(f"Símbolo no encontrado en velas_memoria: {symbol}")
                
                return

            velas_memoria[symbol].append(vela)

    except Exception as e:
        imprimir(f"❌ Error inesperado en actualizar_vela({symbol}): {e}")
        enviar_mensaje_telegram(f"Error inesperado en actualizar_vela({symbol}): {e}")

def obtener_top20_monedas():
    try:
        tickers = client.get_ticker()
    except Exception as e:
        
        imprimir(f"❌ Error obteniendo tickers: {e}")
        
        enviar_mensaje_telegram(f"Error obteniendo tickers: {e}")
        
        return []

    monedas = []
    
    # ==========================================
    # BALANCE DE REFERENCIA
    # ==========================================
    balance = obtener_balance_referencia()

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
            if price_change < 5:
                continue
                
            
            # Precio actual
            precio = float(t["lastPrice"])
            if precio <= 0:
                continue
            
            
            # Cantidad comprable
            cantidad_comprable = balance / precio
            
            # Descontar una comisión estimada de compra
            cantidad_neta = (
                cantidad_comprable * (1 - 0.001)
            )
            
            
            # Filtro: mas de 250 unidades
            if cantidad_neta <= 250:
                continue
            
            monedas.append({
                "symbol": symbol,
                "change": price_change,
                "volume": quote_volume,
                "price": precio,
                "cantidad_comprable": cantidad_neta
            })

        except KeyError as e:
            
            imprimir(f"❌ Ticker con campo faltante: {e}. Ticker: {t}")
            
            enviar_mensaje_telegram(f"Ticker con campo faltante: {e}. Ticker: {t}")
            
            continue

        except (TypeError, ValueError) as e:
            
            imprimir(f"❌ Ticker con datos inválidos: {e}. Ticker: {t}")
            
            enviar_mensaje_telegram(f"Ticker con datos inválidos: {e}. Ticker: {t}")
            
            continue

        except Exception as e:
            
            imprimir(f"❌ Error procesando ticker {t}: {e}")
            
            enviar_mensaje_telegram(f"Error procesando ticker {t}: {e}")
            
            continue

    monedas.sort(
        key=lambda x: x["change"],
        reverse=True
    )

    return monedas[:3]

def actualizar_top20():
    global symbols_socket

    try:
        monedas = obtener_top20_monedas()

        if not monedas:
            imprimir("No se pudo obtener el TOP 20 de monedas.")
            return

        for moneda in monedas:
            imprimir(moneda)

        nuevo_top20 = {
            moneda["symbol"]
            for moneda in monedas
            if "symbol" in moneda
        }
        
        with symbols_lock:
            posiciones_actuales = posiciones_abiertas.copy()
            socket_actual = symbols_socket.copy()

        nuevos_symbols = nuevo_top20 | posiciones_actuales

        agregados = nuevos_symbols - socket_actual
        eliminados = socket_actual - nuevos_symbols

        if agregados or eliminados:

            if agregados:
                cargar_velas_iniciales(agregados)

            with symbols_lock:
                for symbol in eliminados:
                    velas_memoria.pop(symbol, None)
                    rsi_estado.pop(symbol, None)

                symbols_socket = nuevos_symbols

            restart_socket()

    except KeyError as e:
        imprimir(f"❌ Error: falta una clave esperada en los datos: {e}")
        
        enviar_mensaje_telegram(f"Error: falta una clave esperada en los datos: {e}")

    except Exception as e:
        imprimir(f"❌ Error inesperado en actualizar_top20(): {e}")
        
        enviar_mensaje_telegram(f"Error inesperado en actualizar_top20(): {e}")

# ==========================================
# CÁLCULO DEL RSI PARA INICIALIZACIÓN
# ==========================================

def calcular_estado_inicial_rsi(
    velas,
    periodo=RSI_PERIODO
):
    cierres = [
        float(v["close"])
        for v in velas
    ]

    if len(cierres) < periodo + 1:
        return None

    if any(
        not math.isfinite(c) or c <= 0
        for c in cierres
    ):
        return None

    cambios = [
        cierres[i] - cierres[i - 1]
        for i in range(1, len(cierres))
    ]

    ganancias = [
        max(cambio, 0.0)
        for cambio in cambios
    ]

    perdidas = [
        max(-cambio, 0.0)
        for cambio in cambios
    ]

    # Promedios iniciales de Wilder
    ganancia_media = sum(ganancias[:periodo]) / periodo
    perdida_media = sum(perdidas[:periodo]) / periodo

    def convertir_a_rsi(ganancia, perdida):

        if ganancia == 0 and perdida == 0:
            return 50.0

        if perdida == 0:
            return 100.0

        if ganancia == 0:
            return 0.0

        rs = ganancia / perdida

        return 100.0 - (100.0 / (1.0 + rs))

    rsi_previo = None
    rsi_actual = convertir_a_rsi(
        ganancia_media,
        perdida_media
    )

    # Suavizado de Wilder sobre el historial restante
    for i in range(periodo, len(cambios)):

        ganancia_media = (
            ganancia_media * (periodo - 1)
            + ganancias[i]
        ) / periodo

        perdida_media = (
            perdida_media * (periodo - 1)
            + perdidas[i]
        ) / periodo

        rsi_previo = rsi_actual

        rsi_actual = convertir_a_rsi(
            ganancia_media,
            perdida_media
        )

    return {
        "ultimo_cierre": cierres[-1],
        "ganancia_media": ganancia_media,
        "perdida_media": perdida_media,
        "rsi_anterior": rsi_previo,
        "rsi_actual": rsi_actual,
        "ultimo_open_time": velas[-1]["open_time"]
    }


# ==========================================
# INICIALIZACIÓN DEL RSI POR SÍMBOLO
# ==========================================

def inicializar_rsi(symbol):

    try:

        with symbols_lock:
            velas = list(
                velas_memoria.get(symbol, [])
            )

        estado = calcular_estado_inicial_rsi(
            velas,
            RSI_PERIODO
        )

        with symbols_lock:

            if estado is None:
                rsi_estado.pop(symbol, None)
                return False

            rsi_estado[symbol] = estado

        imprimir(
            f"📊 {symbol} RSI inicializado: "
            f"{estado['rsi_actual']:.2f}"
        )

        return True

    except Exception as e:

        imprimir(
            f"❌ Error inicializando RSI "
            f"{symbol}: {e}"
        )

        return False


# ==========================================
# ACTUALIZACIÓN INCREMENTAL DEL RSI
# ==========================================

def actualizar_rsi(symbol):

    try:

        # Leer la última vela cerrada y su estado
        with symbols_lock:

            velas = velas_memoria.get(symbol)

            if not velas:
                return

            vela = velas[-1].copy()

            estado = rsi_estado.get(symbol)

            if estado is None:
                return

            # Evitar procesar dos veces la misma vela
            if (
                vela["open_time"]
                <= estado["ultimo_open_time"]
            ):
                return

            estado = estado.copy()

        cierre = float(vela["close"])

        if not math.isfinite(cierre) or cierre <= 0:
            return

        cambio = cierre - estado["ultimo_cierre"]

        ganancia = max(cambio, 0.0)
        perdida = max(-cambio, 0.0)

        periodo = RSI_PERIODO

        # Suavizado de Wilder: O(1)
        ganancia_media = (
            estado["ganancia_media"] * (periodo - 1)
            + ganancia
        ) / periodo

        perdida_media = (
            estado["perdida_media"] * (periodo - 1)
            + perdida
        ) / periodo

        if ganancia_media == 0 and perdida_media == 0:
            rsi_actual = 50.0

        elif perdida_media == 0:
            rsi_actual = 100.0

        elif ganancia_media == 0:
            rsi_actual = 0.0

        else:

            rs = ganancia_media / perdida_media

            rsi_actual = (
                100.0 - (100.0 / (1.0 + rs))
            )

        # Construir el nuevo estado
        nuevo_estado = {
            "ultimo_cierre": cierre,
            "ganancia_media": ganancia_media,
            "perdida_media": perdida_media,
            "rsi_anterior": estado["rsi_actual"],
            "rsi_actual": rsi_actual,
            "ultimo_open_time": vela["open_time"]
        }

        with symbols_lock:

            # Evitar sobrescribir un estado actualizado
            # por otro hilo mientras hacíamos el cálculo.
            estado_actual = rsi_estado.get(symbol)

            if (
                estado_actual is None
                or estado_actual["ultimo_open_time"]
                != estado["ultimo_open_time"]
            ):
                return

            rsi_estado[symbol] = nuevo_estado

        imprimir(
            f"📊 {symbol} "
            f"RSI anterior: "
            f"{nuevo_estado['rsi_anterior']:.2f} | "
            f"RSI actual: "
            f"{nuevo_estado['rsi_actual']:.2f}"
        )

    except Exception as e:

        imprimir(
            f"❌ Error actualizando RSI "
            f"{symbol}: {e}"
        )


# ==========================================
# OBTENER LOS DOS ÚLTIMOS VALORES
# ==========================================

def obtener_rsi(symbol):

    with symbols_lock:

        estado = rsi_estado.get(symbol)

        if estado is None:
            return None, None

        return (
            estado["rsi_anterior"],
            estado["rsi_actual"]
        )

# ==========================================
# SEÑAL DE SALIDA DE SOBREVENTA
# ==========================================

def rsi_ingreso_de_sobrecompra(symbol):

    rsi_anterior, rsi_actual = obtener_rsi(symbol)

    if rsi_anterior is None or rsi_actual is None:
        return False

    
    return (
        rsi_anterior < RSI_NIVEL_SOBRECOMPRA
        and
        rsi_actual >= RSI_NIVEL_SOBRECOMPRA
    )
    
    #return rsi_actual >= RSI_NIVEL_SOBRECOMPRA

def calcular_ma(symbol):

    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return None

        velas = list(velas)

    if len(velas) < MA_PERIODO:
        return None

    ultimas_20 = velas[-MA_PERIODO:]

    ma = sum(
        vela["close"]
        for vela in ultimas_20
    ) / MA_PERIODO

    return ma

# ==========================================
# ACTUALIZACIÓN DE LA MA20
# ==========================================

def actualizar_ma(symbol):

    try:
        with symbols_lock:
            if symbol not in posiciones:
                return False

            velas = velas_memoria.get(symbol)

            if velas is None or len(velas) < MA_PERIODO:
                ma_memoria.pop(symbol, None)
                return False

            ultimas_20 = list(velas)[-MA_PERIODO:]

        ma = sum(
            vela["close"]
            for vela in ultimas_20
        ) / MA_PERIODO

        with symbols_lock:
            # Confirmar que la posición sigue abierta
            if symbol not in posiciones:
                return False

            ma_memoria[symbol] = ma

        imprimir(
            f"📈 {symbol} MA: {ma:.8f}"
        )

        return True

    except Exception as e:
        imprimir(f"Error actualizando MA20 de {symbol}: {e}")
        return False
    
# ==========================================
# OBTENER LA MA20 ALMACENADA
# ==========================================

def obtener_ma(symbol):

    with symbols_lock:
        return ma_memoria.get(symbol)
    

def preparar_indicadores_reconexion(symbols):

    imprimir(
        "🔄 Actualizando historial e indicadores "
        "después de recuperar WebSocket..."
    )

    # ==========================================
    # INVALIDAR INDICADORES ANTERIORES
    # ==========================================

    with symbols_lock:

        for symbol in symbols:

            rsi_estado.pop(symbol, None)
            ma_memoria.pop(symbol, None)

    # ==========================================
    # CARGAR NUEVAMENTE LAS VELAS HISTÓRICAS
    # ==========================================

    cargar_velas_iniciales(symbols)

    # ==========================================
    # ACTUALIZAR MA DE POSICIONES ABIERTAS
    # ==========================================

    with symbols_lock:

        posiciones_actuales = (
            set(posiciones.keys()) & set(symbols)
        )

    for symbol in posiciones_actuales:

        actualizar_ma(symbol)

    # ==========================================
    # VERIFICAR RESULTADOS
    # ==========================================

    with symbols_lock:

        for symbol in symbols:

            estado = rsi_estado.get(symbol)
            ma = ma_memoria.get(symbol)

            if estado is not None:

                imprimir(
                    f"✅ {symbol} RSI recuperado: "
                    f"{estado['rsi_actual']:.2f}"
                )

                imprimir(
                    f"   RSI anterior: "
                    f"{estado['rsi_anterior']}"
                )

            else:

                imprimir(
                    f"⚠️ {symbol} RSI pendiente de inicialización."
                )

            if symbol in posiciones:

                if ma is not None:

                    imprimir(
                        f"✅ {symbol} MA recuperada: {ma:.8f}"
                    )

                else:

                    imprimir(
                        f"⚠️ {symbol} MA pendiente de inicialización."
                    )

    imprimir(
        "✅ Preparación de indicadores finalizada."
    )


def estructura_alcista(symbol, close, volume):
    
    with symbols_lock:
        velas = velas_memoria.get(symbol)

        if velas is None:
            return False

        velas = list(velas)
    
    if len(velas) < 9:
        return False
    
    ultima_vela = velas[-1]
    maximo = ultima_vela["high"]
    
    anteriores = velas[-9:-3]
    mitad = len(anteriores) // 2
    grupo_1 = anteriores[:mitad]
    grupo_2 = anteriores[mitad:]
    max_1 = max(v["high"] for v in grupo_1)
    max_2 = max(v["high"] for v in grupo_2)
    min_1 = min(v["low"] for v in grupo_1)
    min_2 = min(v["low"] for v in grupo_2)


    volumen_fuerte_rvol = calcular_volumen_relativo_rvol(symbol,volume)

    imprimir(
        f"ESTRUCTURA ALCISTA\n"
        f"MAX 2 {max_2}\n"
        f"MAX 1: {max_1}\n"
        f"MAX 2 > MAX 1: {max_2 > max_1}\n"
        f"MIN 2 {min_2}\n"
        f"MIN 1: {min_1}\n"
        f"MIN 2 > MIN 1: {min_2 > min_1}\n"
        f"Close: {close}\n"
        f"Maximo: {maximo}\n"
        f"close > maximo: {close > maximo}"
    )
    
    return (
        max_2 > max_1
        and
        min_2 > min_1
        and
        close > maximo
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
    
    imprimir(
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
        
        if not rsi_ingreso_de_sobrecompra(symbol):
            return False

        imprimir(
            f"✅ RSI confirma salida de sobrecompra: "
            f"{symbol}"
        )
        
        if estructura_alcista(symbol, close, volume):
            return True
        
        # ==========================================
        # MARTILLO
        # ==========================================

        #if martillo(symbol, close, volume):
        #    return True
        
        # ==========================================
        # MARUBOZU ALCISTA
        # ==========================================

        #imprimir("Marubozu inicio")
        
        #if marubozu_alcista(symbol, close, volume):
        #    return True
        #imprimir("Marubozu fin")
        # ==========================================
        # ENVOLVENTE ALCISTA
        # ==========================================

        #if envolvente_alcista(symbol, close, volume):
        #    return True
        
        # ==========================================
        # HARAMI ALCISTA
        # ==========================================

        #if harami_alcista(symbol, close, volume):
        #    return True
        
        # ==========================================
        # SUELO PINZAS
        # ==========================================

        #if suelo_pinzas(symbol, close, volume):
        #    return True

        # ==========================================
        # SUELO PINZAS
        # ==========================================

        #if contraataque_alcista(symbol, close, volume):
        #    return True

        # ==========================================
        # CLARA ENTRE LAS NUBES
        # ==========================================

        #if clara_entre_las_nubes(symbol, close, volume):
        #    return True

        # ==========================================
        # MARTILLO INVERTIDO
        # ==========================================

        #if martillo_invertido(symbol, close, volume):
        #    return True

        # ==========================================
        # DOJI LIBÉLULA
        # ==========================================

        #if doji_libelula(symbol, close, volume):
        #    return True
        
        # ==========================================
        # DOJI RICKSHAW
        # ==========================================

        #if doji_rickshaw(symbol, close, volume):
        #    return True
        
        # ==========================================
        # DOJI DE PIERNAS LARGAS
        # ==========================================

        #if doji_piernas_largas(symbol, close, volume):
        #    return True

        # ==========================================
        # TRES SOLDADOS BLANCOS
        # ==========================================

        #if tres_soldados_blancos(symbol, close, volume):
        #    return True
        
        # ==========================================
        # ESTRELLA MATUTINA
        # ==========================================

        #if estrella_matutina(symbol, close, volume):
        #    return True
        
        # ==========================================
        # TRES ESCALONES ALCISTAS
        # ==========================================

        #if tres_escalones_alcistas(symbol, close, volume):
        #    return True
        
        # ==========================================
        # BEBÉ ABANDONADO
        # ==========================================
        #if bebe_abandonado_alcista(symbol, close, volume):
        #    return True
        
        return False

    except Exception as e:
        imprimir("Error:", e.with_traceback())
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

    imprimir(f"Precisión {precision}")
    
    formato = Decimal(
        "1." + "0"*precision
    )
    
    imprimir(f"Formato {formato}")

    cantidad = Decimal(str(cantidad))

    cantidad = cantidad.quantize(
        formato,
        rounding=ROUND_DOWN
    )
    
    imprimir(f"Cantidad {format(cantidad, 'f')}")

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

        imprimir(f"Filtro {lot_filter}")

        # Obtener parámetros del filtro
        try:
            step = Decimal(lot_filter["stepSize"])
            min_qty = Decimal(lot_filter["minQty"])
            max_qty = Decimal(lot_filter["maxQty"])
        except KeyError as e:
            imprimir(f"❌ El filtro de '{symbol}' no contiene el campo requerido: {e}")
            enviar_mensaje_telegram(f"El filtro de '{symbol}' no contiene el campo requerido: {e}")
        except InvalidOperation as e:
            imprimir(f"❌ Los valores de cantidad del símbolo '{symbol}' no son decimales válidos")
            enviar_mensaje_telegram(f"Los valores de cantidad del símbolo '{symbol}' no son decimales válidos")
        # Convertir cantidad
        try:
            cantidad = Decimal(str(cantidad))
        except (InvalidOperation, ValueError, TypeError) as e:
            imprimir(f"❌ La cantidad '{cantidad}' no es válida")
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

        imprimir(f"Ajuste {format(cantidad_ajustada, 'f')}")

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
        imprimir(f"❌ Error ajustando cantidad para {symbol}: {e}")        
        enviar_mensaje_telegram(f"Error ajustando cantidad para {symbol}: {e}")

    except Exception as e:
        imprimir(f"❌ Error inesperado ajustando cantidad ajustar_cantidad_stepSize({symbol}): {e}")        
        enviar_mensaje_telegram(f"Error inesperado ajustando cantidad ajustar_cantidad_stepSize({symbol}): {e}")

def tiempo_maximo_posicion_alcanzado(symbol):

    try:

        if symbol not in posiciones:
            return False

        posicion = posiciones[symbol]

        fecha_compra = posicion.get("fecha_compra")

        if fecha_compra is None:
            imprimir(
                f"⚠️ {symbol} no tiene fecha_compra"
            )
            return False

        tiempo_abierta = (
            time.time() * 1000 - fecha_compra
        ) / 1000

        if tiempo_abierta >= TIEMPO_MAXIMO_POSICION:

            imprimir(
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

        imprimir(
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
        imprimir(usdc)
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
            "take_profit_minimo": take_profit(capital_gastado=capital_invertido,cantidad_vendible=float(cantidad_vendible)),
            "take_profit_maximo": take_profit(capital_gastado=capital_invertido,cantidad_vendible=float(cantidad_vendible),ganancia=TAKE_PROFIT_MAX_PCT),
            "stop_loss": stop_loss(precio_actual=precio),
            "fecha_compra": int(time.time() * 1000),
            "dia_operacion": obtener_dia_trading(),
            #"estado": "ABIERTA"
            "buscar_ganancia_minima": False
        }
        
        enviar_mensaje_telegram(
            f"===COMPRA REALIZADA=== \n "
            f"Precio de compra: {symbol} \n "
        )
        
        imprimir(order)
        imprimir(posiciones)
        
        # Inicializar MA20 para la moneda comprada
        actualizar_ma(symbol)
        
        guardar_posicion()
        
        return True
    
    except BinanceAPIException as e:
        imprimir("❌ Error de la API de Binance")
        imprimir(f"Código: {e.code}")
        imprimir(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
        
        return False

    except BinanceOrderException as e:
        imprimir("❌ Error al crear la orden")
        imprimir(f"Código: {e.code}")
        imprimir(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error al crear la orden\nCódigo {e.code}\nMensaje {e.message}")
        
        return False

    except Exception as e:
        imprimir("❌ Error inesperado")
        imprimir(f"Tipo: {type(e).__name__}")
        imprimir(f"Mensaje: {e}")
        
        enviar_mensaje_telegram(f"Error inesperado\nTipo {type(e).__name__}\nMensaje {e}")
        
        return False

def vender(symbol, precio,perdida):
    
    try:
        venta_realizada = False
        
        if symbol in posiciones:

            posicion = posiciones[symbol]
            
            # ==========================================
            # STOP LOSS POR PRECIO
            # ==========================================

            if precio <= posicion["stop_loss"] and perdida:

                imprimir("Vender por Stop Loss")

                venta_realizada = True

            # ==========================================
            # TIME STOP DE 24 HORAS
            # ==========================================
            # ==========================================
            
            elif tiempo_maximo_posicion_alcanzado(symbol):

                imprimir(
                    f"⏰ Vender {symbol} por superar "
                    f"las 24 horas"
                )

                venta_realizada = True
                
            else:
                
                # ==========================================
                # TAKE PROFIT MÁXIMO
                # ==========================================
                
                if precio >= posicion["take_profit_maximo"]:
                    
                    precio_promedio = estimar_precio_promedio_venta(
                        symbol,
                        float(posicion["cantidad_vendible"])
                    )

                    imprimir(precio_promedio)

                    if (
                        precio_promedio
                        and
                        precio_promedio["precio_promedio"]
                        >= posicion["take_profit_maximo"]
                        and
                        precio_promedio["liquidez_completa"]
                    ):

                        imprimir("Vender por Take Profit Máximo")

                        venta_realizada = True
                
                buscar_ganancia = posicion.get(
                    "buscar_ganancia_minima",
                    False
                )
                
                if buscar_ganancia:

                    if precio >= posicion["take_profit_minimo"]:
                        
                        precio_promedio = estimar_precio_promedio_venta(
                        symbol,
                        float(posicion["cantidad_vendible"])
                    )

                        imprimir(precio_promedio)

                        if (
                            precio_promedio
                            and
                            precio_promedio["precio_promedio"]
                            >= posicion["take_profit_minimo"]
                            and
                            precio_promedio["liquidez_completa"]
                        ):
                            imprimir(
                                f"✅ Vender {symbol} por ganancia mínima. "
                                f"Precio: {precio:.8f} | "
                                f"Objetivo: "
                                f"{posicion['take_profit_minimo']:.8f}"
                            )

                            venta_realizada = True

                    # No evaluar MA20 ni RSI en esta etapa.
                
                elif condicion_venta_ma(symbol, precio) and buscar_ganancia == False:
                    
                    if precio >= posicion["take_profit_minimo"]:
                    
                        precio_promedio = estimar_precio_promedio_venta(
                            symbol,
                            float(posicion["cantidad_vendible"])
                        )

                        imprimir(precio_promedio)

                        if (
                            precio_promedio
                            and
                            precio_promedio["precio_promedio"]
                            >= posicion["take_profit_minimo"]
                            and
                            precio_promedio["liquidez_completa"]
                        ):

                            imprimir("Vender por Take Profit Mínimo")

                            venta_realizada = True
                            
                        else:
                            # Activar la búsqueda de ganancia mínima.
                            posicion["buscar_ganancia_minima"] = True

                            guardar_posicion()

                            enviar_mensaje_telegram(
                                f"🔄 BÚSQUEDA DE GANANCIA MÍNIMA\n"
                                f"Símbolo: {symbol}\n"
                                f"Precio actual: {precio:.8f}\n"
                                f"Precio objetivo: "
                                f"{posicion['take_profit_minimo']:.8f}\n"
                                f"Se ignoran MA20 y RSI hasta alcanzar "
                                f"el objetivo."
                            )
                    else:
                        # Activar la búsqueda de ganancia mínima.
                        posicion["buscar_ganancia_minima"] = True

                        guardar_posicion()

                        enviar_mensaje_telegram(
                            f"🔄 BÚSQUEDA DE GANANCIA MÍNIMA\n"
                            f"Símbolo: {symbol}\n"
                            f"Precio actual: {precio:.8f}\n"
                            f"Precio objetivo: "
                            f"{posicion['take_profit_minimo']:.8f}\n"
                            f"Se ignoran MA20 y RSI hasta alcanzar "
                            f"el objetivo."
                        )
                    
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

            imprimir(order)

            imprimir(
                f"💰 Capital invertido: "
                f"{capital_invertido:.8f}"
            )

            imprimir(
                f"💰 USDC recibido: "
                f"{usdc_neto:.8f}"
            )

            imprimir(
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
            
            with symbols_lock:
                ma_memoria.pop(symbol, None)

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
        imprimir("❌ Error de la API de Binance")
        imprimir(f"Código: {e.code}")
        imprimir(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error de la API de Binance\nCódigo {e.code}\nMensaje {e.message}")
        
        return False

    except BinanceOrderException as e:
        imprimir("❌ Error al crear la orden de venta")
        imprimir(f"Código: {e.code}")
        imprimir(f"Mensaje: {e.message}")
        
        enviar_mensaje_telegram(f"Error al crear la orden de venta\nCódigo {e.code}\nMensaje {e.message}")

        return False

    except Exception as e:
        imprimir("❌ Error inesperado")
        imprimir(f"Tipo: {type(e).__name__}")
        imprimir(f"Mensaje: {e}")
        
        enviar_mensaje_telegram(f"Error inesperado\nTipo {type(e).__name__}\nMensaje {e}")

        return False

def condicion_venta_ma(symbol, precio):

    ma = obtener_ma(symbol)
    _, rsi_actual = obtener_rsi(symbol)

    if ma is None or rsi_actual is None:
        return False

    return (
        precio < ma
        and rsi_actual < 70
    )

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
            
            imprimir(f"❌ Error obteniendo order book de {symbol}: {e}")
            
            enviar_mensaje_telegram(f"Error obteniendo order book de {symbol}\nMensaje {e}")
            
            return None

        # Validar respuesta
        if not book or "bids" not in book:
            imprimir(f"❌ Order book inválido para {symbol}: {book}")
            
            enviar_mensaje_telegram(f"Order book inválido para {symbol}: {book}")
            
            return None

        cantidad_restante = cantidad
        importe_total = 0.0

        for precio, volumen in book["bids"]:

            try:
                precio = float(precio)
                volumen = float(volumen)
            except (ValueError, TypeError) as e:
                imprimir(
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
        imprimir(f"❌ Cantidad inválida para {symbol}: {e}")
        
        enviar_mensaje_telegram(f"Cantidad inválida para {symbol}:\nMensaje {e}")
        
        return None

    except Exception as e:
        imprimir(
            f"❌ Error inesperado en "
            f"estimar_precio_promedio_venta({symbol}): {e}"
        )
        
        enviar_mensaje_telegram(f"Error inesperado en estimar_precio_promedio_venta({symbol}):\nMensaje {e}")
        
        return None

def restart_socket(force=False):

    global twm
    global conn_key
    global streams_actuales
    global ultimo_restart_socket
    global ultimo_mensaje_ws
    global inicio_socket
    global socket_generation

    with socket_lock:

        nuevo_twm = None

        try:

            # =====================================
            # OBTENER STREAMS DESEADOS
            # =====================================

            with symbols_lock:
                symbols = symbols_socket.copy()

            nuevos_streams = {
                f"{symbol.lower()}@kline_{INTERVAL}"
                for symbol in symbols
            }

            # =====================================
            # COMPROBAR SI ES NECESARIO REINICIAR
            # =====================================

            if not force:

                if (
                    twm is not None
                    and twm.is_alive()
                    and nuevos_streams == streams_actuales
                ):

                    imprimir(
                        "ℹ️ WebSocket sin cambios. "
                        "Se conserva la conexión."
                    )

                    return True

            # =====================================
            # INVALIDAR CALLBACKS ANTERIORES
            # =====================================

            socket_generation += 1

            generacion_actual = socket_generation

            # =====================================
            # DETENER ADMINISTRADOR ANTERIOR
            # =====================================

            old_twm = twm

            twm = None
            conn_key = None
            streams_actuales = set()

            if old_twm is not None:

                imprimir(
                    "🛑 Deteniendo administrador WebSocket anterior..."
                )

                try:

                    old_twm.stop()

                    old_twm.join(timeout=15)

                except Exception as e:

                    imprimir(
                        f"⚠️ Error deteniendo administrador: {e}"
                    )

                if old_twm.is_alive():

                    imprimir(
                        "❌ El administrador anterior "
                        "continúa activo."
                    )

                    enviar_mensaje_telegram(
                        "❌ No se pudo detener el administrador "
                        "WebSocket anterior. No se creará "
                        "otra conexión para evitar duplicados."
                    )

                    return False

            # =====================================
            # COMPROBAR STREAMS
            # =====================================

            if not nuevos_streams:

                imprimir(
                    "ℹ️ No existen streams para conectar."
                )

                return True

            # =====================================
            # RECUPERAR INDICADORES
            # =====================================

            if force:

                preparar_indicadores_reconexion(
                    sorted(symbols)
                )
            
            streams = sorted(nuevos_streams)

            # =====================================
            # CREAR ADMINISTRADOR NUEVO
            # =====================================

            imprimir(
                "🔄 Creando nuevo administrador WebSocket..."
            )

            nuevo_twm = ThreadedWebsocketManager(
                api_key=API_KEY,
                api_secret=API_SECRET
            )

            nuevo_twm.start()

            twm = nuevo_twm

            # =====================================
            # CALLBACK PROTEGIDO POR GENERACIÓN
            # =====================================

            def callback_seguro(msg):

                if generacion_actual != socket_generation:
                    return

                recibir_mensaje(msg)

            # =====================================
            # CREAR SUSCRIPCIÓN MULTIPLEX
            # =====================================

            nueva_conn = twm.start_multiplex_socket(
                callback=callback_seguro,
                streams=streams
            )

            if not nueva_conn:

                raise RuntimeError(
                    "No se obtuvo un identificador de suscripción."
                )

            conn_key = nueva_conn

            streams_actuales = nuevos_streams.copy()

            # =====================================
            # INICIALIZAR CONTROL DE ACTIVIDAD
            # =====================================

            ultimo_mensaje_ws = 0

            inicio_socket = time.time()

            ultimo_restart_socket = time.time()

            # =====================================
            # RESULTADO
            # =====================================

            imprimir(
                "✅ Suscripción WebSocket solicitada."
            )

            imprimir(
                f"📡 Total de streams: {len(streams)}"
            )

            # =====================================
            # NOTIFICAR SOLAMENTE RECUPERACIONES
            # =====================================

            if force:

                enviar_mensaje_telegram(
                    "🔄 RECUPERACIÓN DE WEBSOCKET\n\n"
                    "Se ha reconstruido el administrador "
                    "de conexiones.\n"
                    f"Streams: {len(streams)}\n"
                    "Esperando recepción de datos."
                )

            return True

        except Exception as e:

            imprimir(
                "❌ Error recuperando WebSocket:"
            )

            imprimir(
                f"Tipo: {type(e).__name__}"
            )

            imprimir(
                f"Mensaje: {e}"
            )

            enviar_mensaje_telegram(
                f"❌ Error recuperando WebSocket:\n"
                f"{type(e).__name__}: {e}"
            )

            # Intentar limpiar el administrador fallido
            if nuevo_twm is not None:

                try:

                    nuevo_twm.stop()
                    nuevo_twm.join(timeout=10)

                except Exception:
                    pass

                if not nuevo_twm.is_alive() and twm is nuevo_twm:

                    twm = None
                    conn_key = None
                    streams_actuales = set()

            return False

def recibir_mensaje(msg):

    global ultimo_mensaje_ws

    try:

        if not isinstance(msg, dict):
            return

        if "data" not in msg:
            return

        data = msg["data"]

        if not isinstance(data, dict):
            return

        if "k" not in data:
            return

        # Actualizar únicamente después de recibir
        # un mensaje de mercado válido.
        ultimo_mensaje_ws = time.time()

        colaMsg.put(msg)

    except Exception as e:

        imprimir(
            f"❌ Error en recibir_mensaje(): {e}"
        )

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
            imprimir(
                f"{symbol} "
                f"O:{open_price} "
                f"H:{high} "
                f"L:{low} "
                f"C:{close} "
                f"V:{volume}"
            )
            imprimir(posiciones[symbol])
        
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


                    if comprar(symbol):
                        actualizar_simbolos(symbol)
        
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
        
        # Recalcular RSI cuando cierra la vela
        actualizar_rsi(symbol)
        
        # Solo actualiza la MA20 si el símbolo está comprado
        if symbol in posiciones:
            actualizar_ma(symbol)
                
        
    except Exception as e:
        
        imprimir(f"❌ Error inesperado en procesar la vela {symbol}")
        imprimir(f"Tipo: {type(e).__name__}")
        imprimir(f"Mensaje: {e}")
        
        enviar_mensaje_telegram("Error inesperado en procesar la vela")
    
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
            imprimir(f"❌ Error procesando mensaje:")
            imprimir(f"Tipo: {type(e).__name__}")
            imprimir(f"Mensaje: {e}")

            enviar_mensaje_telegram(
                f"Error en procesar mensaje:\n{e}"
            )

        finally:
            colaMsg.task_done()

def watchdog_websocket():

    global ultimo_mensaje_ws
    global ultimo_intento_reconexion

    while True:

        try:

            ahora = time.time()

            # =====================================
            # COMPROBAR SI EXISTEN STREAMS
            # =====================================

            with symbols_lock:
                hay_streams = bool(symbols_socket)

            if not hay_streams:
                time.sleep(10)
                continue

            # =====================================
            # DETERMINAR ÚLTIMA ACTIVIDAD
            # =====================================

            if ultimo_mensaje_ws > 0:

                referencia = ultimo_mensaje_ws

            else:

                referencia = inicio_socket

            if referencia <= 0:
                time.sleep(10)
                continue

            
            # =====================================
            # TIEMPO DINÁMICO SEGÚN POSICIONES
            # =====================================

            with symbols_lock:

                hay_posiciones = bool(posiciones_abiertas)

            if hay_posiciones:

                tiempo_maximo_sin_mensajes = (
                    TIEMPO_SIN_MENSAJES_CON_POSICION
                )

            else:

                tiempo_maximo_sin_mensajes = (
                    TIEMPO_SIN_MENSAJES_SIN_POSICION
                )

            # =====================================
            # CALCULAR TIEMPOS
            # =====================================

            tiempo_sin_mensaje = (
                ahora - referencia
            )

            tiempo_desde_intento = (
                ahora - ultimo_intento_reconexion
            )

            # =====================================
            # DETECTAR DESCONEXIÓN
            # =====================================

            if (
                tiempo_sin_mensaje > tiempo_maximo_sin_mensajes
                and
                tiempo_desde_intento >= INTERVALO_REINTENTO
            ):

                imprimir(
                    f"⚠️ WebSocket sin mensajes durante "
                    f"{tiempo_sin_mensaje:.0f} segundos."
                )

                enviar_mensaje_telegram(
                    "⚠️ PÉRDIDA DE ACTIVIDAD WEBSOCKET\n\n"
                    f"Tiempo sin mensajes: "
                    f"{tiempo_sin_mensaje:.0f} segundos.\n"
                    f"Tiempo máximo permitido: "
                    f"{tiempo_maximo_sin_mensajes} segundos.\n"
                    f"Posiciones abiertas: "
                    f"{hay_posiciones}\n"
                    "Intentando reconstruir la conexión."
                )

                ultimo_intento_reconexion = ahora

                # Reconstruir el administrador completo
                resultado = restart_socket(force=True)

                if resultado:

                    imprimir(
                        "🔄 Administrador reconstruido. "
                        "Esperando mensajes de Binance."
                    )

                else:

                    imprimir(
                        "❌ No fue posible reconstruir "
                        "el administrador WebSocket."
                    )

        except Exception as e:

            imprimir(
                f"❌ Error en watchdog: "
                f"{type(e).__name__}: {e}"
            )

        time.sleep(10)

@app.route("/")
def home():
    return jsonify({
        "status": "activo",
        "bot": "trading",
        "modo": "DEMO"
    })

@app.route("/health")
def health():
    return jsonify({"status": "ok"})

def ejecutar_bot():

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

            imprimir(f"❌ Error ciclo principal:")
            imprimir(f"Tipo: {type(e).__name__}")
            imprimir(f"Mensaje: {e}")

            enviar_mensaje_telegram(
                f"Error ciclo principal\n{e}"
            )

            time.sleep(10)

if __name__ == "__main__":
    Thread(
        target=ejecutar_bot,
        daemon=True
    ).start()

    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 10000)),
        use_reloader=False
    )