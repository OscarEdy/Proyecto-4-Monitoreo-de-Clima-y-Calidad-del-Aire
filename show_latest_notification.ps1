# ─────────────────────────────────────────────────────────────────────────────
# show_latest_notification.ps1
# Muestra la última notificación generada por el DAG en Windows.
# ─────────────────────────────────────────────────────────────────────────────

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$NotificationFile = Join-Path $ScriptDir "notifications\latest_notification.json"
if (-not (Test-Path $NotificationFile)) {
    Write-Host "❌ No se encontró $NotificationFile" -ForegroundColor Red
    Write-Host "   Ejecuta el DAG primero desde http://127.0.0.1:8081"
    exit 1
}

# Leer y parsear el JSON
$data = Get-Content $NotificationFile -Raw -Encoding UTF8 | ConvertFrom-Json
$title = $data.notification.title
$body  = $data.notification.body

Write-Host "──────────────────────────────────────" -ForegroundColor Cyan
Write-Host "🔔 $title" -ForegroundColor Yellow
Write-Host "──────────────────────────────────────" -ForegroundColor Cyan
Write-Host $body
Write-Host ""

# Notificación nativa de Windows (Toast Notification)
# Funciona en Windows 10/11 sin instalar nada extra
Add-Type -AssemblyName System.Windows.Forms

$notify = New-Object System.Windows.Forms.NotifyIcon
$notify.Icon = [System.Drawing.SystemIcons]::Information
$notify.Visible = $true
$notify.BalloonTipTitle = $title
$notify.BalloonTipText = $body
$notify.BalloonTipIcon = [System.Windows.Forms.ToolTipIcon]::Info
$notify.ShowBalloonTip(10000)

Start-Sleep -Seconds 2
$notify.Dispose()
