"""
⚙️ CONSUMER — Consume datos del clima de un hemisferio, los transforma y reenvía.

Este servicio es genérico: se configura con variables de entorno para
consumir del hemisferio norte o sur.

Flujo:
  1. Lee mensajes del topic weather.hemisphere.{north|south}
  2. Transforma agregando nuevas métricas:
     - temperature_fahrenheit (°C → °F)
     - temperature_kelvin (°C → K)
     - windspeed_ms (km/h → m/s)
     - wind_beaufort (escala Beaufort)
     - weather_description (texto legible del código WMO)
     - feels_like_category (categoría de sensación térmica)
  3. Publica el dato enriquecido en weather.processed
"""

import json
import logging
import os
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

# ──────────────────────────────────────────────
# Configuración
# ──────────────────────────────────────────────
HEMISPHERE = os.environ.get("HEMISPHERE", "north")
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")

INPUT_TOPIC = f"weather.hemisphere.{HEMISPHERE}"
OUTPUT_TOPIC = "weather.processed"

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [CONSUMER-{HEMISPHERE.upper()}] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ──────────────────────────────────────────────
# Funciones de transformación
# ──────────────────────────────────────────────
def celsius_to_fahrenheit(celsius: float) -> float:
    """Convierte grados Celsius a Fahrenheit."""
    return round(celsius * 9 / 5 + 32, 2)


def celsius_to_kelvin(celsius: float) -> float:
    """Convierte grados Celsius a Kelvin."""
    return round(celsius + 273.15, 2)


def kmh_to_ms(kmh: float) -> float:
    """Convierte km/h a m/s."""
    return round(kmh / 3.6, 2)


def windspeed_to_beaufort(kmh: float) -> int:
    """Convierte velocidad del viento (km/h) a escala Beaufort (0-12)."""
    thresholds = [1, 6, 12, 20, 29, 39, 50, 62, 75, 89, 103, 118]
    for level, threshold in enumerate(thresholds):
        if kmh < threshold:
            return level
    return 12


def weather_description(code: int) -> str:
    """Traduce el código WMO del clima a una descripción legible."""
    descriptions = {
        0: "Cielo despejado",
        1: "Principalmente despejado",
        2: "Parcialmente nublado",
        3: "Nublado",
        45: "Niebla",
        48: "Niebla con escarcha",
        51: "Llovizna ligera",
        53: "Llovizna moderada",
        55: "Llovizna intensa",
        61: "Lluvia ligera",
        63: "Lluvia moderada",
        65: "Lluvia intensa",
        71: "Nevada ligera",
        73: "Nevada moderada",
        75: "Nevada intensa",
        80: "Chubascos ligeros",
        81: "Chubascos moderados",
        82: "Chubascos intensos",
        95: "Tormenta eléctrica",
        96: "Tormenta con granizo ligero",
        99: "Tormenta con granizo intenso",
    }
    return descriptions.get(code, f"Código WMO desconocido ({code})")


def feels_like_category(temp_celsius: float) -> str:
    """Clasifica la sensación térmica en categorías."""
    if temp_celsius < 0:
        return "Helado 🥶"
    elif temp_celsius < 10:
        return "Frío 🧥"
    elif temp_celsius < 20:
        return "Templado 🌤️"
    elif temp_celsius < 30:
        return "Cálido ☀️"
    else:
        return "Caluroso 🔥"


def transform(data: dict) -> dict:
    """Enriquece el dato meteorológico con métricas adicionales."""
    data["temperature_fahrenheit"] = celsius_to_fahrenheit(data["temperature_celsius"])
    data["temperature_kelvin"] = celsius_to_kelvin(data["temperature_celsius"])
    data["windspeed_ms"] = kmh_to_ms(data["windspeed_kmh"])
    data["wind_beaufort"] = windspeed_to_beaufort(data["windspeed_kmh"])
    data["weather_description"] = weather_description(data["weathercode"])
    data["feels_like_category"] = feels_like_category(data["temperature_celsius"])
    data["processed_at"] = datetime.now(timezone.utc).isoformat()
    return data


# ──────────────────────────────────────────────
# Conexión a Kafka con reintentos
# ──────────────────────────────────────────────
def create_consumer(retries: int = 30, delay: int = 3) -> KafkaConsumer:
    """Crea un consumer de Kafka con reintentos de conexión."""
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                INPUT_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset="earliest",
                group_id=f"consumer-{HEMISPHERE}",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            log.info(f"✅ Conectado a Kafka — escuchando: {INPUT_TOPIC}")
            return consumer
        except NoBrokersAvailable:
            log.warning(f"⏳ Kafka no disponible, reintento {attempt}/{retries}...")
            time.sleep(delay)
    raise RuntimeError("❌ No se pudo conectar a Kafka")


def create_producer(retries: int = 30, delay: int = 3) -> KafkaProducer:
    """Crea un producer de Kafka con reintentos de conexión."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            log.info("✅ Producer Kafka listo")
            return producer
        except NoBrokersAvailable:
            log.warning(f"⏳ Kafka no disponible, reintento {attempt}/{retries}...")
            time.sleep(delay)
    raise RuntimeError("❌ No se pudo conectar a Kafka")


# ──────────────────────────────────────────────
# Loop principal
# ──────────────────────────────────────────────
def main():
    log.info(f"🚀 Iniciando Consumer para hemisferio: {HEMISPHERE.upper()}")
    log.info(f"   Input:  {INPUT_TOPIC}")
    log.info(f"   Output: {OUTPUT_TOPIC}")

    consumer = create_consumer()
    producer = create_producer()

    log.info("👂 Esperando mensajes...")

    for message in consumer:
        data = message.value

        log.info(f"📩 Recibido: {data['city']} ({data['country']})")

        # Transformar el dato agregando métricas
        enriched = transform(data)

        # Log de la transformación
        log.info(
            f"   🌡️ Temperatura: {enriched['temperature_celsius']}°C "
            f"= {enriched['temperature_fahrenheit']}°F "
            f"= {enriched['temperature_kelvin']}K"
        )
        log.info(
            f"   💨 Viento: {enriched['windspeed_kmh']} km/h "
            f"= {enriched['windspeed_ms']} m/s "
            f"(Beaufort {enriched['wind_beaufort']})"
        )
        log.info(
            f"   🌤️ {enriched['weather_description']} "
            f"| Sensación: {enriched['feels_like_category']}"
        )

        # Enviar dato enriquecido al topic de procesados
        producer.send(OUTPUT_TOPIC, value=enriched)
        producer.flush()

        log.info(f"   ✅ Enviado a {OUTPUT_TOPIC}")


if __name__ == "__main__":
    main()
