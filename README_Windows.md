# Weather Air Notifier — Windows

Versión adaptada para Windows del pipeline de datos que combina Open-Meteo y OpenAQ.

---

## Requisitos

- **Docker Desktop para Windows** — [descargar aquí](https://www.docker.com/products/docker-desktop/)
  - Habilitar integración WSL 2 en la configuración de Docker Desktop
- **Python 3.9+** — [descargar aquí](https://www.python.org/downloads/)
  - Marcar "Add Python to PATH" durante la instalación
- **PowerShell 5.1+** — ya incluido en Windows 10/11

---

## Inicio rápido

### 1. Probar las APIs sin Docker

Abre una terminal (PowerShell o CMD) en la carpeta del proyecto:

```powershell
# Instalar dependencias
pip install requests

# Probar Open-Meteo
python open-meteo\test_open_meteo.py

# Probar OpenAQ
python openaq\test_openaq.py
```

### 2. Levantar Airflow con Docker

```powershell
cd airflow

# Primera vez: inicializar la base de datos
docker compose --profile setup run --rm airflow-init

# Levantar webserver + scheduler
docker compose up -d
```

Airflow queda disponible en: http://127.0.0.1:8081

Credenciales: `admin / admin`

### 3. Ejecutar el DAG

1. Abrir http://127.0.0.1:8081
2. Activar el DAG `weather_air_notifier` (toggle arriba a la izquierda)
3. Clic en **Trigger DAG** (botón ▶)

El resultado se guarda en `airflow\notifications\latest_notification.json`

### 4. Ver notificaciones en Windows

Necesitas permitir la ejecución de scripts la primera vez:

```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```

Mostrar la última notificación:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\show_latest_notification.ps1
```

Modo watcher (se activa automáticamente cuando el DAG genera una nueva notificación):

```powershell
powershell -ExecutionPolicy Bypass -File scripts\watch_notifications.ps1
```

Deja esa ventana abierta. El DAG corre cada hora y el watcher mostrará el globo de notificación de Windows automáticamente.

---

## Solución de problemas comunes en Windows

**Docker no arranca:**
Asegúrate de que WSL 2 esté instalado y habilitado:
```powershell
wsl --install
```
Reinicia y vuelve a intentar.

**Error de permisos en PowerShell:**
```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```

**El JSON no se ve con caracteres correctos (tildes/emojis):**
PowerShell por defecto puede no mostrar bien UTF-8. Fuerza la codificación:
```powershell
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
```
O añade esto al inicio de tu perfil (`$PROFILE`).

**Airflow no puede escribir en la carpeta `notifications\`:**
Docker Desktop en Windows monta volúmenes desde tu carpeta de usuario. Asegúrate de que el proyecto esté dentro de `C:\Users\TuNombre\` y no en una unidad de red o carpeta protegida.

---

## Detener todo

```powershell
cd airflow
docker compose down
```
