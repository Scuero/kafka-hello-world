"""
💾 STORAGE — Consume datos procesados de Kafka y los almacena en PostgreSQL.

Este servicio combina:
  - Un consumer de Kafka que lee del topic "weather.processed"
  - Una base de datos PostgreSQL donde persiste los datos
  - Una API FastAPI para consultar los datos almacenados

Endpoints:
  GET /weather          → Lista últimos datos del clima
  GET /weather/{city}   → Filtra por ciudad
  GET /stats            → Estadísticas por hemisferio
  GET /status           → Health check
"""

import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime

import psycopg2
import psycopg2.extras
from fastapi import FastAPI
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# ──────────────────────────────────────────────
# Configuración
# ──────────────────────────────────────────────
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
INPUT_TOPIC = "weather.processed"

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "localhost"),
    "port": int(os.environ.get("DB_PORT", 5432)),
    "dbname": os.environ.get("DB_NAME", "weatherdb"),
    "user": os.environ.get("DB_USER", "postgres"),
    "password": os.environ.get("DB_PASS", "postgres"),
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [STORAGE] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ──────────────────────────────────────────────
# Base de datos — Inicialización
# ──────────────────────────────────────────────
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(100),
    continent VARCHAR(50),
    hemisphere VARCHAR(10),
    latitude FLOAT,
    longitude FLOAT,
    temperature_celsius FLOAT,
    temperature_fahrenheit FLOAT,
    temperature_kelvin FLOAT,
    windspeed_kmh FLOAT,
    windspeed_ms FLOAT,
    wind_beaufort INTEGER,
    winddirection INTEGER,
    weathercode INTEGER,
    weather_description VARCHAR(200),
    feels_like_category VARCHAR(50),
    fetched_at VARCHAR(50),
    processed_at TIMESTAMP DEFAULT NOW()
);
"""

INSERT_SQL = """
INSERT INTO weather_data (
    city, country, continent, hemisphere, latitude, longitude,
    temperature_celsius, temperature_fahrenheit, temperature_kelvin,
    windspeed_kmh, windspeed_ms, wind_beaufort, winddirection,
    weathercode, weather_description, feels_like_category, fetched_at
) VALUES (
    %(city)s, %(country)s, %(continent)s, %(hemisphere)s,
    %(latitude)s, %(longitude)s,
    %(temperature_celsius)s, %(temperature_fahrenheit)s, %(temperature_kelvin)s,
    %(windspeed_kmh)s, %(windspeed_ms)s, %(wind_beaufort)s, %(winddirection)s,
    %(weathercode)s, %(weather_description)s, %(feels_like_category)s, %(fetched_at)s
);
"""


def get_db_connection(retries: int = 30, delay: int = 3):
    """Conecta a PostgreSQL con reintentos."""
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(**DB_CONFIG)
            log.info("✅ Conectado a PostgreSQL")
            return conn
        except psycopg2.OperationalError:
            log.warning(f"⏳ PostgreSQL no disponible, reintento {attempt}/{retries}...")
            time.sleep(delay)
    raise RuntimeError("❌ No se pudo conectar a PostgreSQL")


def init_db():
    """Crea la tabla weather_data si no existe."""
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(CREATE_TABLE_SQL)
    conn.commit()
    cur.close()
    conn.close()
    log.info("✅ Tabla weather_data lista")


# ──────────────────────────────────────────────
# Consumer de Kafka — Hilo en background
# ──────────────────────────────────────────────
def consume_and_store():
    """
    Loop infinito que consume mensajes de weather.processed
    y los inserta en PostgreSQL.
    """
    # Conectar a Kafka con reintentos
    consumer = None
    for attempt in range(1, 31):
        try:
            consumer = KafkaConsumer(
                INPUT_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset="earliest",
                group_id="storage-service",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            log.info(f"✅ Consumer Kafka conectado — escuchando: {INPUT_TOPIC}")
            break
        except NoBrokersAvailable:
            log.warning(f"⏳ Kafka no disponible, reintento {attempt}/30...")
            time.sleep(3)

    if consumer is None:
        log.error("❌ No se pudo conectar a Kafka. Consumer no iniciado.")
        return

    # Conectar a PostgreSQL
    conn = get_db_connection()
    stored_count = 0

    log.info("👂 Esperando datos procesados...")

    for message in consumer:
        data = message.value
        try:
            cur = conn.cursor()
            cur.execute(INSERT_SQL, data)
            conn.commit()
            cur.close()

            stored_count += 1
            log.info(
                f"💾 [{stored_count}] Guardado: {data['city']} ({data['country']}) "
                f"| {data['temperature_celsius']}°C "
                f"| {data['weather_description']}"
            )

        except Exception as e:
            conn.rollback()
            log.error(f"❌ Error guardando {data.get('city', '?')}: {e}")
            # Reconectar si se perdió la conexión
            try:
                conn = get_db_connection()
            except Exception:
                pass


# ──────────────────────────────────────────────
# FastAPI — Aplicación con lifespan
# ──────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Inicializa la DB y lanza el consumer en background al arrancar."""
    init_db()

    # Lanzar consumer en hilo daemon
    thread = threading.Thread(target=consume_and_store, daemon=True)
    thread.start()
    log.info("🚀 Consumer lanzado en background")

    yield  # La app corre aquí

    log.info("👋 Apagando storage service...")


app = FastAPI(
    title="💾 Weather Storage",
    description="Almacena y consulta datos meteorológicos procesados",
    lifespan=lifespan,
)


# ──────────────────────────────────────────────
# Endpoints de consulta
# ──────────────────────────────────────────────
@app.get("/status")
def status():
    """Health check del servicio."""
    return {"service": "storage", "status": "ok"}


@app.get("/weather")
def get_weather(limit: int = 50):
    """Lista los últimos datos meteorológicos almacenados."""
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        "SELECT * FROM weather_data ORDER BY processed_at DESC LIMIT %s", (limit,)
    )
    rows = cur.fetchall()
    cur.close()
    conn.close()
    # Convertir datetime a string para serialización JSON
    for row in rows:
        if row.get("processed_at"):
            row["processed_at"] = row["processed_at"].isoformat()
    return {"total": len(rows), "data": rows}


@app.get("/weather/{city}")
def get_weather_by_city(city: str):
    """Filtra datos meteorológicos por nombre de ciudad."""
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        "SELECT * FROM weather_data WHERE LOWER(city) = LOWER(%s) ORDER BY processed_at DESC",
        (city,),
    )
    rows = cur.fetchall()
    cur.close()
    conn.close()
    for row in rows:
        if row.get("processed_at"):
            row["processed_at"] = row["processed_at"].isoformat()
    return {"city": city, "total": len(rows), "data": rows}


@app.get("/stats")
def get_stats():
    """Estadísticas agregadas por hemisferio."""
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute("""
        SELECT
            hemisphere,
            COUNT(*) as total_registros,
            ROUND(AVG(temperature_celsius)::numeric, 2) as promedio_celsius,
            ROUND(AVG(temperature_fahrenheit)::numeric, 2) as promedio_fahrenheit,
            ROUND(MIN(temperature_celsius)::numeric, 2) as min_celsius,
            ROUND(MAX(temperature_celsius)::numeric, 2) as max_celsius,
            ROUND(AVG(windspeed_kmh)::numeric, 2) as promedio_viento_kmh
        FROM weather_data
        GROUP BY hemisphere
        ORDER BY hemisphere;
    """)
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return {"stats": rows}


@app.get("/stats/continents")
def get_stats_by_continent():
    """Estadísticas agregadas por continente."""
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute("""
        SELECT
            continent,
            COUNT(*) as total_registros,
            ROUND(AVG(temperature_celsius)::numeric, 2) as promedio_celsius,
            ROUND(MIN(temperature_celsius)::numeric, 2) as min_celsius,
            ROUND(MAX(temperature_celsius)::numeric, 2) as max_celsius
        FROM weather_data
        GROUP BY continent
        ORDER BY continent;
    """)
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return {"stats": rows}
