from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from timezonefinder import TimezoneFinder
import requests
import json  # <-- Importamos el módulo para manejar archivos JSON
import os

app = FastAPI(title="Selector de Coordenadas de Clima")

templates = Jinja2Templates(directory="templates")
tf = TimezoneFinder()


@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="index.html"
    )


@app.get("/get-data")
async def get_data(lat: float, lon: float):
    url = f"https://nominatim.openstreetmap.org/reverse?lat={lat}&lon={lon}&format=json&accept-language=es"
    headers = {'User-Agent': 'MonitoreoClimaApp/1.0'}

    name = "Desconocido"
    country = "Desconocido"

    try:
        response = requests.get(url, headers=headers).json()
        address = response.get("address", {})
        name = address.get("city") or address.get("town") or address.get("village") or address.get(
            "county") or "Ubicación seleccionada"
        country = address.get("country_code", "UN").upper()
    except Exception as e:
        print(f"Error en geocoding: {e}")

    try:
        timezone = tf.timezone_at(lng=lon, lat=lat) or "UTC"
    except Exception:
        timezone = "UTC"

    # Estructuramos el diccionario exactamente como lo necesitas
    resultado_json = {
        "name": name,
        "country": country,
        "latitude": round(lat, 6),
        "longitude": round(lon, 6),
        "timezone": timezone
    }

    # --- NUEVA LÓGICA: GUARDAR EL ARCHIVO .JSON ---
    # Creamos un nombre de archivo limpio (ej: "Arica_CH.json").
    # Reemplazamos espacios por guiones bajos para evitar problemas en Linux.
    nombre_limpio = name.replace(" ", "_")
    nombre_archivo = f"city.json"

    # Obtenemos la ruta de la carpeta actual donde se está ejecutando main.py
    carpeta_actual = os.path.dirname(os.path.abspath(__file__))

    carpeta_padre = os.path.dirname(carpeta_actual)
    ruta_completa = os.path.join(carpeta_padre, nombre_archivo)

    try:
        with open(ruta_completa, "w", encoding="utf-8") as archivo:
            # indent=4 lo guarda bien formateado y ordenado para que sea legible
            json.dump(resultado_json, archivo, ensure_ascii=False, indent=4)
        print(f"Archivo guardado con éxito en: {ruta_completa}")
    except Exception as e:
        print(f" Error al guardar el archivo: {e}")
    # ----------------------------------------------

    return resultado_json