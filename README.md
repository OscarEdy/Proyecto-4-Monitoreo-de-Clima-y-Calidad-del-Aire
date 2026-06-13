# Weather Air Notifier

Pipeline de ingeniería de datos usando Docker, Airflow, Open-Meteo y OpenAQ.

Combina datos meteorológicos con calidad del aire para generar notificaciones enriquecidas, inspirado en el patrón del Movie Quote Notifier.

```
Open-Meteo API ──> fetch_weather ──> transform_weather ──┐
                                                          ├──> merge ──> notification_preview
OpenAQ API ──────> fetch_air ────> transform_air ─────────┘
```

---

## Arquitectura del DAG

| Tarea | API | Datos |
|---|---|---|
| `fetch_weather` | open-meteo.com | temperatura, viento, humedad, código WMO |
| `fetch_air_quality` | openaq.org | PM2.5, PM10, NO₂, O₃ |
| `transform_weather` | — | normaliza unidades, traduce código WMO, calcula sensación térmica |
| `transform_air_quality` | — | calcula AQI según estándar EPA, clasifica nivel de riesgo |
| `merge_weather_and_air` | — | combina ambos payloads en uno solo |
| `notification_preview` | — | escribe `latest_notification.json`, imprime en logs |

El flujo de datos entre tareas usa **Airflow XCom** (TaskFlow API). Cada tarea retorna un `dict` que Airflow serializa y pasa automáticamente a la siguiente.

---

## Requisitos

- Docker / Docker Compose
- Python 3.9+ (solo para los scripts de prueba)
- macOS (opcional, para notificaciones nativas)
- `terminal-notifier` (opcional, para notificaciones más ricas)

```bash
brew install terminal-notifier
```

---

## Inicio rápido

### 1. Probar las APIs sin Docker

Antes de levantar Airflow, verifica que las APIs respondan:

```bash
# Probar Open-Meteo (sin API key)
cd open-meteo
pip install requests
python test_open_meteo.py

# Probar OpenAQ (sin API key)
cd ../openaq
python test_openaq.py
```

Salida esperada de Open-Meteo:

```
──────────────────────────────────────────
  Puno — Despejado
──────────────────────────────────────────
  🌡  Temperatura      : 8.2 °C
  🤔  Sensación térmica: 5.1 °C
  💧  Humedad          : 62 %
  💨  Viento           : 14.5 km/h del S
  🌧  Precipitación    : 0.0 mm
  ☁️   Nubosidad        : 12 %
  ⏱   Presión          : 593.1 hPa
──────────────────────────────────────────
✅ Open-Meteo funciona correctamente.
```

> **Nota sobre OpenAQ en Puno:** Si no hay estaciones de calidad del aire en un radio de 50 km, la respuesta estará vacía. El DAG maneja esto con gracia usando valores de fallback.

---

### 2. Levantar Airflow

```bash
cd airflow

# Inicializar la base de datos y crear usuario admin
docker compose --profile setup run --rm airflow-init

# Levantar webserver + scheduler
docker compose up -d
```

Airflow queda disponible en: `http://127.0.0.1:8081`

Credenciales: `admin / admin`

---

### 3. Ejecutar el DAG

En la interfaz de Airflow:

1. Abrir el DAG `weather_air_notifier`
2. Desactivar la pausa (toggle en la esquina superior izquierda)
3. Hacer clic en **Trigger DAG** (botón ▶)
4. Revisar los logs de cada tarea

El payload final se imprime en los logs de `notification_preview` y se escribe en:

```
airflow/notifications/latest_notification.json
```

---

### 4. Ver notificaciones en macOS

Una sola vez:

```bash
cd airflow
bash scripts/show_latest_notification.sh
```

Modo watcher (se activa cada vez que el DAG escribe un nuevo payload):

```bash
bash scripts/watch_notifications.sh
```

Deja esa terminal abierta. El DAG corre cada hora y el watcher mostrará la notificación automáticamente.

---

## Estructura del proyecto

```
weather-air-notifier/
│
├── README.md
│
├── open-meteo/
│   └── test_open_meteo.py          ← prueba rápida de la API
│
├── openaq/
│   └── test_openaq.py              ← prueba rápida de la API
│
└── airflow/
    ├── docker-compose.yml          ← entorno Airflow completo
    ├── dags/
    │   └── weather_air_notifier.py ← DAG principal (TaskFlow API)
    ├── notifications/
    │   └── latest_notification.json← generado por el DAG
    ├── scripts/
    │   ├── show_latest_notification.sh
    │   └── watch_notifications.sh
    ├── logs/                       ← logs de Airflow (auto-generado)
    └── plugins/                    ← vacío, reservado para extensiones
```

---

## Payload de ejemplo

```json
{
  "meta": {
    "dag_run": "2024-11-15T14:00:00",
    "city": "Puno",
    "country": "PE",
    "latitude": -15.8402,
    "longitude": -70.0219
  },
  "notification": {
    "title": "Puno — Despejado, 8°C",
    "body": "🌡 8.2°C (sensación 5°C) · Se siente mucho más frío por el viento.\n💨 Viento 14 km/h del S · Humedad 62%\n🟢 Calidad del aire: Buena (AQI 28) · Condiciones ideales para actividades al aire libre.\n   PM2.5: 4.2 µg/m³  |  PM10: 9.1 µg/m³"
  },
  "weather": { "..." : "..." },
  "air_quality": { "..." : "..." }
}
```

---

## Cambiar de ciudad

Edita `CITY_CONFIG` en el DAG:

```python
CITY_CONFIG = {
    "name": "Cusco",
    "country": "PE",
    "latitude": -13.5319,
    "longitude": -71.9675,
    "timezone": "America/Lima",
}
```

---

## Detener todo

```bash
cd airflow
docker compose down
```

---

## Conceptos de Ingeniería de Datos que practica este proyecto

| Concepto | Dónde se aplica |
|---|---|
| Ingesta de datos | `fetch_weather`, `fetch_air_quality` |
| Transformación | `transform_weather`, `transform_air_quality` |
| Orquestación | Airflow DAG con TaskFlow API |
| Dependencias entre tareas | XCom automático con parámetros de función |
| Políticas de reintento | `retries=2`, `retry_exponential_backoff=True` |
| Tolerancia a fallos | OpenAQ con fallback si no hay estaciones |
| Logging | `logger.info` en cada tarea |
| Programación | `schedule="@hourly"` |
| Modelado de payload | Dict estructurado con secciones `meta` / `notification` / `weather` / `air_quality` |
# Proyecto-4-Monitoreo-de-Clima-y-Calidad-del-Aire
