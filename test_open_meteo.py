"""
test_open_meteo.py
──────────────────
Prueba rápida de la API Open-Meteo para Puno, Perú.
No requiere Docker ni Airflow.

Uso:
    python test_open_meteo.py
    python test_open_meteo.py --city Cusco --lat -13.53 --lon -71.96
"""

import argparse
import json
import sys

import requests

WMO_CODES = {
    0: "Despejado", 1: "Mayormente despejado", 2: "Parcialmente nublado",
    3: "Nublado", 45: "Niebla", 48: "Niebla con escarcha",
    51: "Llovizna ligera", 53: "Llovizna moderada", 55: "Llovizna intensa",
    61: "Lluvia ligera", 63: "Lluvia moderada", 65: "Lluvia intensa",
    71: "Nevada ligera", 73: "Nevada moderada", 75: "Nevada intensa",
    80: "Chubascos ligeros", 81: "Chubascos moderados", 82: "Chubascos intensos",
    95: "Tormenta eléctrica", 99: "Tormenta con granizo",
}

def fetch(lat: float, lon: float, timezone: str = "America/Lima") -> dict:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": [
            "temperature_2m", "apparent_temperature",
            "relative_humidity_2m", "windspeed_10m",
            "winddirection_10m", "weathercode", "precipitation",
            "cloudcover", "surface_pressure",
        ],
        "timezone": timezone,
        "forecast_days": 1,
    }
    r = requests.get(url, params=params, timeout=15)
    r.raise_for_status()
    return r.json()

def main():
    parser = argparse.ArgumentParser(description="Test Open-Meteo API")
    parser.add_argument("--city", default="Arica")
    parser.add_argument("--lat", type=float, default=-18.47683929771 )
    parser.add_argument("--lon", type=float, default=-70.287911433372)
    parser.add_argument("--timezone", default="America/Santiago")
    parser.add_argument("--json", action="store_true", help="Mostrar JSON crudo")
    args = parser.parse_args()

    print(f"🌐 Consultando Open-Meteo para {args.city}...")

    try:
        data = fetch(args.lat, args.lon, args.timezone)
    except requests.RequestException as e:
        print(f"❌ Error: {e}", file=sys.stderr)
        sys.exit(1)

    if args.json:
        print(json.dumps(data, indent=2))
        return

    c = data["current"]
    code = c["weathercode"]
    directions = ["N", "NE", "E", "SE", "S", "SO", "O", "NO"]
    wind_dir = directions[round(c["winddirection_10m"] / 45) % 8]

    print(f"\n{'─'*42}")
    print(f"  {args.city} — {WMO_CODES.get(code, f'Código {code}')}")
    print(f"{'─'*42}")
    print(f"  🌡  Temperatura      : {c['temperature_2m']} °C")
    print(f"  🤔  Sensación térmica: {c['apparent_temperature']} °C")
    print(f"  💧  Humedad          : {c['relative_humidity_2m']} %")
    print(f"  💨  Viento           : {c['windspeed_10m']} km/h del {wind_dir}")
    print(f"  🌧  Precipitación    : {c['precipitation']} mm")
    print(f"  ☁️   Nubosidad        : {c['cloudcover']} %")
    print(f"  ⏱   Presión          : {c['surface_pressure']} hPa")
    print(f"{'─'*42}\n")
    print("✅ Open-Meteo funciona correctamente. No necesitas API key.")

if __name__ == "__main__":
    main()
