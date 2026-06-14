"""
test_openaq.py
──────────────
Prueba rápida de la API OpenAQ v3 para Puno, Perú.
No requiere Docker ni Airflow.

Uso:
    python test_openaq.py
    python test_openaq.py --city Cusco --lat -13.53 --lon -71.96
    python test_openaq.py --json
"""

import argparse
import json
import sys

import requests

# Pega aquí tu API Key de OpenAQ
API_KEY = "0573f21f3340e01f536457941e4ae72736988321064dbb080e82afa02b283b8c"


def aqi_level(aqi: float) -> str:
    if aqi <= 50:
        return "🟢 Buena"
    if aqi <= 100:
        return "🟡 Moderada"
    if aqi <= 150:
        return "🟠 Dañina para grupos sensibles"
    if aqi <= 200:
        return "🔴 Dañina"
    return "🟣 Muy dañina"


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


def fetch(lat: float, lon: float) -> dict:
    url = "https://api.openaq.org/v3/locations"

    params = {
        "coordinates": f"{lat},{lon}",
        "radius": 25000,   # máximo permitido actualmente
        "limit": 5,
    }

    headers = {
        "accept": "application/json",
        "X-API-Key": API_KEY,
    }

    r = requests.get(
        url,
        params=params,
        headers=headers,
        timeout=20,
    )

    r.raise_for_status()
    return r.json()


def main():
    parser = argparse.ArgumentParser(description="Test OpenAQ API")
    parser.add_argument("--city", default="Arica")
    parser.add_argument("--lat", type=float, default=-18.47683929771)
    parser.add_argument("--lon", type=float, default=-70.287911433372)
    parser.add_argument("--json", action="store_true")

    args = parser.parse_args()

    print(f"🌐 Consultando OpenAQ para {args.city}...")

    try:
        data = fetch(args.lat, args.lon)

    except requests.RequestException as e:
        print(f"❌ Error al conectar con OpenAQ: {e}", file=sys.stderr)

        try:
            if hasattr(e, "response") and e.response is not None:
                print(e.response.text)
        except Exception:
            pass

        sys.exit(1)

    if args.json:
        print(json.dumps(data, indent=2, ensure_ascii=False))
        return

    locations = data.get("results", [])

    print(f"\n{'─' * 42}")
    print(f"  OpenAQ — {args.city}")
    print(f"{'─' * 42}")
    print(f"  Estaciones encontradas: {len(locations)}")

    if not locations:
        print("\n  ⚠️  Sin estaciones en un radio de 25 km.")
        print("  Esto es normal para ciudades con pocos sensores.")
        return

    readings = {}

    for loc in locations:
        name = loc.get("name", "Desconocida")
        print(f"\n  📍 {name}")

        for sensor in loc.get("sensors", []):
            param = sensor.get("parameter", {}).get("name", "")
            value = sensor.get("latest", {}).get("value")
            unit = sensor.get("parameter", {}).get("units", "")

            if param and value is not None:
                print(f"     {param:8s}: {value:.2f} {unit}")
                readings.setdefault(param, []).append(float(value))

    avgs = {
        k: round(sum(v) / len(v), 2)
        for k, v in readings.items()
    }

    pm25 = avgs.get("pm25", 0)

    if pm25:
        aqi = pm25_to_aqi(pm25)

        print(f"\n{'─' * 42}")
        print(f"  AQI calculado (PM2.5={pm25} µg/m³): {aqi}")
        print(f"  Nivel: {aqi_level(aqi)}")

    print(f"{'─' * 42}\n")
    print("✅ OpenAQ funciona correctamente.")


if __name__ == "__main__":
    main()