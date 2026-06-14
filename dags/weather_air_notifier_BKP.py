"""
Weather + Air Quality Notifier DAG
====================================
Combina datos de Open-Meteo (clima) con OpenAQ (calidad del aire)
y genera un payload de notificación para Puno, Perú.

Arquitectura:
    fetch_weather ──> transform_weather ──┐
                                          ├──> merge ──> notification_preview
    fetch_air ───────> transform_air ─────┘

Frecuencia: cada hora
APIs: Open-Meteo (sin key) + OpenAQ (sin key)
"""

import json
import os
import logging
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

# ── Configuración de ciudad ──────────────────────────────────────────────────

dag_directory = os.path.dirname(os.path.realpath(__file__))

# 2. Une esa ruta con el nombre de tu archivo
json_path = os.path.join(dag_directory, 'city.json')
datos = {}
with open(json_path, 'r', encoding='utf-8') as archivo:
    datos = json.load(archivo)
CITY_CONFIG = datos

# Directorio donde se escriben los archivos de notificación
NOTIFICATIONS_DIR = Path("/opt/airflow/notifications")

# ── Mapa de códigos WMO a descripción legible ────────────────────────────────
WMO_CODES = {
    0: "Despejado",
    1: "Mayormente despejado",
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
    99: "Tormenta con granizo",
}

# ── Mapa de AQI a nivel de riesgo ────────────────────────────────────────────
def aqi_level(aqi_value: float) -> dict:
    if aqi_value <= 50:
        return {"level": "Buena", "emoji": "🟢", "advice": "Condiciones ideales para actividades al aire libre."}
    elif aqi_value <= 100:
        return {"level": "Moderada", "emoji": "🟡", "advice": "Personas sensibles deben limitar esfuerzo intenso."}
    elif aqi_value <= 150:
        return {"level": "Dañina para grupos sensibles", "emoji": "🟠", "advice": "Usa mascarilla si eres parte de un grupo sensible."}
    elif aqi_value <= 200:
        return {"level": "Dañina", "emoji": "🔴", "advice": "Evita actividades prolongadas al aire libre."}
    else:
        return {"level": "Muy dañina", "emoji": "🟣", "advice": "Permanece en interiores. Usa purificador de aire."}


# ── Definición del DAG ────────────────────────────────────────────────────────
default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

@dag(
    dag_id="weather_air_notifier",
    description="Pipeline clima + calidad del aire para Puno, Perú",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["clima", "calidad-aire", "puno", "notificaciones"],
    default_args=default_args,
    doc_md=__doc__,
)
def weather_air_notifier():

    # ── TASK 1A: Extraer clima ────────────────────────────────────────────────
    @task(task_id="fetch_weather")
    def fetch_weather() -> dict:
        """Extrae datos meteorológicos actuales de Open-Meteo."""
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": CITY_CONFIG["latitude"],
            "longitude": CITY_CONFIG["longitude"],
            "current": [
                "temperature_2m",
                "apparent_temperature",
                "relative_humidity_2m",
                "windspeed_10m",
                "winddirection_10m",
                "weathercode",
                "precipitation",
                "cloudcover",
                "surface_pressure",
            ],
            "timezone": CITY_CONFIG["timezone"],
            "forecast_days": 1,
        }

        logger.info("Consultando Open-Meteo para %s...", CITY_CONFIG["name"])
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()
        current = data["current"]

        payload = {
            "source": "open-meteo",
            "fetched_at": datetime.utcnow().isoformat(),
            "city": CITY_CONFIG["name"],
            "latitude": data["latitude"],
            "longitude": data["longitude"],
            "timezone": data["timezone"],
            "raw": {
                "temperature_2m": current["temperature_2m"],
                "apparent_temperature": current["apparent_temperature"],
                "relative_humidity_2m": current["relative_humidity_2m"],
                "windspeed_10m": current["windspeed_10m"],
                "winddirection_10m": current["winddirection_10m"],
                "weathercode": current["weathercode"],
                "precipitation": current["precipitation"],
                "cloudcover": current["cloudcover"],
                "surface_pressure": current["surface_pressure"],
            },
        }

        logger.info("Open-Meteo OK — %.1f°C, código WMO %s",
                    current["temperature_2m"], current["weathercode"])
        return payload

    # ── TASK 1B: Extraer calidad del aire ────────────────────────────────────
    @task(task_id="fetch_air_quality")
    def fetch_air_quality() -> dict:
        """Extrae datos de calidad del aire de OpenAQ."""
        url = "https://api.openaq.org/v3/locations"
        params = {
            "coordinates": f"{CITY_CONFIG['latitude']},{CITY_CONFIG['longitude']}",
            "radius": 100000,   # 50 km alrededor de Puno
            "limit": 5,
            "order_by": "lastUpdated",
            "sort_order": "desc",
        }
        print(params)
        logger.info("Consultando OpenAQ para %s...", CITY_CONFIG["name"])

        try:
            response = requests.get(
                url,
                params=params,
                headers={"accept": "application/json"},
                timeout=30,
            )
            response.raise_for_status()
            data = response.json()
            locations = data.get("results", [])
        except Exception as exc:
            logger.warning("OpenAQ falló: %s — usando valores de fallback.", exc)
            # Si la API falla, retorna un payload vacío con flag de error
            return {
                "source": "openaq",
                "fetched_at": datetime.utcnow().isoformat(),
                "available": False,
                "error": str(exc),
                "raw": {},
            }

        # Recolectar las últimas lecturas de todos los sensores cercanos
        readings: dict[str, list[float]] = {}
        for loc in locations:
            for sensor in loc.get("sensors", []):
                parameter = sensor.get("parameter", {}).get("name", "")
                value = sensor.get("latest", {}).get("value")
                if value is not None and parameter:
                    readings.setdefault(parameter, []).append(float(value))

        # Promediar lecturas por parámetro
        averages = {k: round(sum(v) / len(v), 2) for k, v in readings.items()}

        payload = {
            "source": "openaq",
            "fetched_at": datetime.utcnow().isoformat(),
            "available": True,
            "stations_found": len(locations),
            "raw": averages,
        }

        logger.info("OpenAQ OK — %d estaciones, parámetros: %s",
                    len(locations), list(averages.keys()))
        return payload

    # ── TASK 2A: Transformar clima ────────────────────────────────────────────
    @task(task_id="transform_weather")
    def transform_weather(weather_raw: dict) -> dict:
        """Normaliza y enriquece el payload de clima."""
        raw = weather_raw["raw"]
        code = raw["weathercode"]

        # Dirección del viento en texto
        deg = raw["winddirection_10m"]
        directions = ["N", "NE", "E", "SE", "S", "SO", "O", "NO"]
        wind_dir_text = directions[round(deg / 45) % 8]

        # Descripción del clima según código WMO
        condition = WMO_CODES.get(code, f"Código WMO {code}")

        # Sensación térmica vs temperatura real
        temp_diff = raw["apparent_temperature"] - raw["temperature_2m"]
        if temp_diff <= -3:
            feels_note = "Se siente mucho más frío por el viento."
        elif temp_diff >= 3:
            feels_note = "Se siente más cálido de lo que marca."
        else:
            feels_note = "La sensación térmica es similar a la temperatura real."

        return {
            "source": "open-meteo",
            "city": weather_raw["city"],
            "fetched_at": weather_raw["fetched_at"],
            "temperature_c": raw["temperature_2m"],
            "feels_like_c": raw["apparent_temperature"],
            "feels_note": feels_note,
            "humidity_pct": raw["relative_humidity_2m"],
            "wind_kmh": raw["windspeed_10m"],
            "wind_direction": wind_dir_text,
            "precipitation_mm": raw["precipitation"],
            "cloudcover_pct": raw["cloudcover"],
            "pressure_hpa": raw["surface_pressure"],
            "condition_code": code,
            "condition": condition,
        }

    # ── TASK 2B: Transformar calidad del aire ────────────────────────────────
    @task(task_id="transform_air_quality")
    def transform_air_quality(air_raw: dict) -> dict:
        """Calcula el AQI y clasifica la calidad del aire."""
        if not air_raw.get("available"):
            return {
                "source": "openaq",
                "available": False,
                "aqi": None,
                "level": "Sin datos",
                "advice": "No hay estaciones de monitoreo disponibles en la zona.",
                "pollutants": {},
            }

        raw = air_raw["raw"]

        # Calcular AQI simplificado basado en PM2.5 (estándar EPA)
        pm25 = raw.get("pm25") or raw.get("PM25") or raw.get("pm2.5", 0)
        pm10 = raw.get("pm10") or raw.get("PM10", 0)

        # AQI basado en PM2.5 (breakpoints EPA)
        def pm25_to_aqi(pm: float) -> float:
            breakpoints = [
                (0.0, 12.0, 0, 50),
                (12.1, 35.4, 51, 100),
                (35.5, 55.4, 101, 150),
                (55.5, 150.4, 151, 200),
                (150.5, 250.4, 201, 300),
                (250.5, 350.4, 301, 400),
                (350.5, 500.0, 401, 500),
            ]
            for bp_lo, bp_hi, aqi_lo, aqi_hi in breakpoints:
                if bp_lo <= pm <= bp_hi:
                    return round(
                        ((aqi_hi - aqi_lo) / (bp_hi - bp_lo)) * (pm - bp_lo) + aqi_lo
                    )
            return 500.0

        aqi = pm25_to_aqi(pm25) if pm25 else 0
        risk = aqi_level(aqi)

        pollutants = {}
        for key in ["pm25", "pm10", "no2", "o3", "co", "so2"]:
            val = raw.get(key) or raw.get(key.upper())
            if val is not None:
                pollutants[key] = round(val, 2)

        return {
            "source": "openaq",
            "available": True,
            "fetched_at": air_raw["fetched_at"],
            "stations_found": air_raw.get("stations_found", 0),
            "aqi": aqi,
            "level": risk["level"],
            "emoji": risk["emoji"],
            "advice": risk["advice"],
            "pollutants": pollutants,
            "pm25_ugm3": round(pm25, 2) if pm25 else None,
            "pm10_ugm3": round(pm10, 2) if pm10 else None,
        }

    # ── TASK 3: Combinar payloads ─────────────────────────────────────────────
    @task(task_id="merge_weather_and_air")
    def merge_weather_and_air(weather: dict, air: dict) -> dict:
        """Combina clima + aire en un único payload de notificación."""
        now = datetime.utcnow()

        # Armar título de la notificación
        temp = weather["temperature_c"]
        cond = weather["condition"]
        title = f"{CITY_CONFIG['name']} — {cond}, {temp:.0f}°C"

        # Armar cuerpo
        lines = [
            f"🌡 {temp:.1f}°C (sensación {weather['feels_like_c']:.0f}°C) · {weather['feels_note']}",
            f"💨 Viento {weather['wind_kmh']:.0f} km/h del {weather['wind_direction']} "
            f"· Humedad {weather['humidity_pct']}%",
        ]

        if weather["precipitation_mm"] > 0:
            lines.append(f"🌧 Precipitación: {weather['precipitation_mm']} mm")

        if air["available"] and air["aqi"] is not None:
            lines.append(
                f"{air['emoji']} Calidad del aire: {air['level']} "
                f"(AQI {air['aqi']}) · {air['advice']}"
            )
            if air["pm25_ugm3"]:
                lines.append(f"   PM2.5: {air['pm25_ugm3']} µg/m³  |  "
                             f"PM10: {air.get('pm10_ugm3', 'N/D')} µg/m³")
        else:
            lines.append("⚠️ Calidad del aire: sin datos disponibles en la zona.")

        body = "\n".join(lines)

        merged = {
            "meta": {
                "dag_run": now.isoformat(),
                "city": CITY_CONFIG["name"],
                "country": CITY_CONFIG["country"],
                "latitude": CITY_CONFIG["latitude"],
                "longitude": CITY_CONFIG["longitude"],
            },
            "notification": {
                "title": title,
                "body": body,
            },
            "weather": weather,
            "air_quality": air,
        }

        logger.info("Payload combinado listo:\n%s", json.dumps(merged["notification"], indent=2, ensure_ascii=False))
        return merged

    # ── TASK 4: Vista previa y escritura de archivos ──────────────────────────
    @task(task_id="notification_preview")
    def notification_preview(merged: dict) -> None:
        """Escribe latest_notification.json y muestra la notificación en los logs."""
        NOTIFICATIONS_DIR.mkdir(parents=True, exist_ok=True)
        output_path = NOTIFICATIONS_DIR / "latest_notification.json"

        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(merged, f, indent=2, ensure_ascii=False)

        notif = merged["notification"]
        logger.info(
            "\n\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "🔔 NOTIFICACIÓN GENERADA\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Título : %s\n\n%s\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Archivo: %s\n",
            notif["title"],
            notif["body"],
            output_path,
        )

    # ── Flujo del DAG ─────────────────────────────────────────────────────────
    weather_raw = fetch_weather()
    air_raw = fetch_air_quality()

    weather_clean = transform_weather(weather_raw)
    air_clean = transform_air_quality(air_raw)

    merged = merge_weather_and_air(weather_clean, air_clean)
    notification_preview(merged)


# Instanciar el DAG
weather_air_notifier()
