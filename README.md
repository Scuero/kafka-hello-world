# 🌍 Kafka Weather Pipeline

Proyecto educativo para entender **Apache Kafka** mediante un pipeline de datos meteorológicos en tiempo real.

## 🏗️ Arquitectura

```
┌─────────────────┐
│  Open-Meteo API │  ← API gratuita (sin API key)
└────────┬────────┘
         │
         ▼
┌─────────────────┐     ┌───────────────────────────┐
│    PRODUCER      │────▶│  weather.hemisphere.north  │ ── Topic Kafka
│   (FastAPI)      │     └───────────────┬───────────┘
│  Puerto 8000     │                     │
│                  │                     ▼
│  Obtiene clima   │     ┌───────────────────────────┐
│  de 48 capitales │     │    CONSUMER NORTE          │
│  y publica por   │     │    Agrega: °F, K, Beaufort │
│  hemisferio      │     │    m/s, descripción WMO    │
│                  │     └───────────────┬───────────┘
│                  │                     │
│                  │     ┌───────────────▼───────────┐
│                  │     │   weather.processed        │ ── Topic Kafka
│                  │     └───────────────┬───────────┘
│                  │                     │
│                  │                     ▼
│                  │     ┌───────────────────────────┐
│                  │────▶│  weather.hemisphere.south  │ ── Topic Kafka
└─────────────────┘     └───────────────┬───────────┘
                                        │
                                        ▼
                        ┌───────────────────────────┐
                        │    CONSUMER SUR            │
                        │    Agrega: °F, K, Beaufort │
                        │    m/s, descripción WMO    │
                        └───────────────┬───────────┘
                                        │
                        ┌───────────────▼───────────┐
                        │   weather.processed        │ ── Topic Kafka
                        └───────────────┬───────────┘
                                        │
                                        ▼
                        ┌───────────────────────────┐
                        │    STORAGE                 │
                        │    (FastAPI + PostgreSQL)   │
                        │    Puerto 8001             │
                        │                            │
                        │  Consume datos procesados  │
                        │  y los guarda en la DB     │
                        └────────────────────────────┘
```

## 📦 Servicios (5 contenedores)

| Servicio | Tecnología | Puerto | Descripción |
|---|---|---|---|
| `kafka` | Apache Kafka 3.7 (KRaft) | 9092 | Broker de mensajes, sin Zookeeper |
| `producer` | FastAPI + Python | 8000 | Obtiene clima y publica en Kafka |
| `consumer-north` | Python | — | Transforma datos del hemisferio norte |
| `consumer-south` | Python | — | Transforma datos del hemisferio sur |
| `storage` | FastAPI + PostgreSQL | 8001 | Almacena y sirve datos procesados |

## 🚀 Cómo usar

### 1. Levantar todos los servicios

```bash
docker compose up --build
```

> Esperar ~30-40 segundos a que Kafka termine de iniciar (modo KRaft).

### 2. Obtener datos del clima

```bash
curl http://localhost:8000/fetch-weather
```

Esto:
1. Llama a Open-Meteo API por cada una de las 48 capitales
2. Publica cada resultado en `weather.hemisphere.north` o `weather.hemisphere.south`
3. Los consumers transforman los datos y los envían a `weather.processed`
4. El storage los guarda en PostgreSQL

### 3. Consultar los datos almacenados

```bash
# Todos los datos
curl http://localhost:8001/weather

# Filtrar por ciudad
curl http://localhost:8001/weather/Londres

# Estadísticas por hemisferio
curl http://localhost:8001/stats

# Estadísticas por continente
curl http://localhost:8001/stats/continents
```

### 4. Ver los logs del pipeline

```bash
# Ver todos los logs en tiempo real
docker compose logs -f

# Solo un servicio específico
docker compose logs -f consumer-north
docker compose logs -f consumer-south
docker compose logs -f storage
```

### 5. Apagar todo

```bash
docker compose down

# Para borrar también los volúmenes (datos de Kafka y PostgreSQL):
docker compose down -v
```

## 📨 Topics de Kafka

| Topic | Contenido |
|---|---|
| `weather.hemisphere.north` | Datos crudos de ciudades del hemisferio norte |
| `weather.hemisphere.south` | Datos crudos de ciudades del hemisferio sur |
| `weather.processed` | Datos transformados con métricas adicionales |

## ⚙️ Transformaciones del Consumer

Los consumers agregan las siguientes métricas a cada dato:

| Métrica | Descripción | Ejemplo |
|---|---|---|
| `temperature_fahrenheit` | Celsius → Fahrenheit | 22.5°C → 72.5°F |
| `temperature_kelvin` | Celsius → Kelvin | 22.5°C → 295.65K |
| `windspeed_ms` | km/h → m/s | 15.0 km/h → 4.17 m/s |
| `wind_beaufort` | Escala Beaufort (0-12) | 15.0 km/h → Beaufort 3 |
| `weather_description` | Código WMO → texto | 1 → "Principalmente despejado" |
| `feels_like_category` | Categoría de sensación | 22.5°C → "Cálido ☀️" |

## 🌍 Ciudades incluidas (48)

Distribuidas equitativamente entre continentes:

- **Europa (9)**: Londres, París, Berlín, Madrid, Roma, Moscú, Estocolmo, Atenas, Lisboa
- **Asia (9)**: Tokio, Pekín, Nueva Delhi, Bangkok, Seúl, Yakarta, Ankara, Riad, Manila
- **África (9)**: El Cairo, Nairobi, Pretoria, Lagos, Addis Abeba, Argel, Acra, Kinshasa, Rabat
- **América del Norte (8)**: Washington, Ottawa, Ciudad de México, La Habana, Guatemala, San José, Panamá, Kingston
- **América del Sur (8)**: Buenos Aires, Brasilia, Lima, Bogotá, Santiago, Montevideo, Quito, Caracas
- **Oceanía (5)**: Canberra, Wellington, Suva, Port Moresby, Apia

## 🔑 Conceptos clave de Kafka demostrados

1. **Producer**: El servicio FastAPI actúa como producer, enviando mensajes a topics específicos
2. **Topics**: Los mensajes se organizan en topics por hemisferio
3. **Consumer Groups**: Cada consumer pertenece a un grupo distinto
4. **Transformación**: Los consumers procesan datos y los republican en otro topic (patrón de pipeline)
5. **KRaft**: Kafka se autogestiona sin necesidad de Zookeeper
6. **Serialización**: Los mensajes se serializan/deserializan como JSON
