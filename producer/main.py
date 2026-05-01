"""
🌤️ PRODUCER — Servicio que obtiene datos del clima y los publica en Kafka.

Flujo:
  1. Se hace GET /fetch-weather
  2. Por cada capital, llama a Open-Meteo API (gratuita, sin API key)
  3. Publica el resultado en el topic correspondiente:
     - weather.hemisphere.north  →  ciudades del hemisferio norte
     - weather.hemisphere.south  →  ciudades del hemisferio sur
"""

import json
import logging
import time
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from cities import CITIES

# ──────────────────────────────────────────────
# Configuración de logging
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ──────────────────────────────────────────────
# Constantes
# ──────────────────────────────────────────────
KAFKA_BROKER = "kafka:9092"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

TOPIC_NORTH = "weather.hemisphere.north"
TOPIC_SOUTH = "weather.hemisphere.south"


# ──────────────────────────────────────────────
# Conexión a Kafka con reintentos
# ──────────────────────────────────────────────
def create_kafka_producer(retries: int = 15, delay: int = 3) -> KafkaProducer:
    """Intenta conectarse a Kafka con reintentos."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            log.info("✅ Conectado a Kafka exitosamente")
            return producer
        except NoBrokersAvailable:
            log.warning(f"⏳ Kafka no disponible, reintento {attempt}/{retries}...")
            time.sleep(delay)
    raise RuntimeError("❌ No se pudo conectar a Kafka después de múltiples intentos")


# ──────────────────────────────────────────────
# Aplicación FastAPI
# ──────────────────────────────────────────────
app = FastAPI(
    title="🌤️ Weather Producer",
    description="Obtiene datos del clima y los publica en Kafka por hemisferio",
)

# Inicializar producer Kafka al arrancar
kafka_producer = create_kafka_producer()


@app.get("/status")
def status():
    """Health check del servicio."""
    return {
        "service": "producer",
        "status": "ok",
        "total_cities": len(CITIES),
        "topics": [TOPIC_NORTH, TOPIC_SOUTH],
    }


@app.get("/fetch-weather")
async def fetch_weather():
    """
    Obtiene el clima actual de las 48 capitales y publica en Kafka.

    Cada mensaje va al topic correspondiente según el hemisferio de la ciudad:
    - weather.hemisphere.north → hemisferio norte
    - weather.hemisphere.south → hemisferio sur
    """
    results = {"north": 0, "south": 0, "errors": 0, "details": []}

    async with httpx.AsyncClient(timeout=10.0) as client:
        for city in CITIES:
            try:
                # 1️⃣ Llamar a Open-Meteo API
                response = await client.get(
                    OPEN_METEO_URL,
                    params={
                        "latitude": city["latitude"],
                        "longitude": city["longitude"],
                        "current_weather": True,
                    },
                )
                response.raise_for_status()
                weather_data = response.json()["current_weather"]

                # 2️⃣ Construir mensaje
                message = {
                    "city": city["city"],
                    "country": city["country"],
                    "continent": city["continent"],
                    "hemisphere": city["hemisphere"],
                    "latitude": city["latitude"],
                    "longitude": city["longitude"],
                    "temperature_celsius": weather_data["temperature"],
                    "windspeed_kmh": weather_data["windspeed"],
                    "winddirection": weather_data["winddirection"],
                    "weathercode": weather_data["weathercode"],
                    "timestamp": weather_data["time"],
                    "fetched_at": datetime.now(timezone.utc).isoformat(),
                }

                # 3️⃣ Determinar topic según hemisferio
                topic = TOPIC_NORTH if city["hemisphere"] == "north" else TOPIC_SOUTH

                # 4️⃣ Publicar en Kafka
                kafka_producer.send(topic, value=message)
                results[city["hemisphere"]] += 1

                log.info(
                    f"📨 {city['city']} ({city['country']}) → {topic} "
                    f"| {weather_data['temperature']}°C"
                )

            except Exception as e:
                results["errors"] += 1
                log.error(f"❌ Error con {city['city']}: {e}")

    # Asegurar que todos los mensajes se enviaron
    kafka_producer.flush()

    log.info(
        f"✅ Completado: {results['north']} norte, "
        f"{results['south']} sur, {results['errors']} errores"
    )
    return results
