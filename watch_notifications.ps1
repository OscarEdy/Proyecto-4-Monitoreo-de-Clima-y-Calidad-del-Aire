# Monitorea el archivo de notificación y lo muestra cada vez que cambia.

$ScriptDir  = Split-Path -Parent $MyInvocation.MyCommand.Path
$NotifFile  = Join-Path $ScriptDir "notifications\latest_notification.json"
$ShowScript = Join-Path $ScriptDir "show_latest_notification.ps1"

Write-Host "Observando: $NotifFile" -ForegroundColor Cyan
Write-Host "Presiona Ctrl+C para detener."
Write-Host ""

$lastWrite = $null

while ($true) {

    if (Test-Path $NotifFile) {

        $currentWrite = (Get-Item $NotifFile).LastWriteTime

        if ($currentWrite -ne $lastWrite) {

            $timestamp = Get-Date -Format "HH:mm:ss"

            Write-Host "Nueva notificacion detectada - $timestamp" -ForegroundColor Green

            powershell -ExecutionPolicy Bypass -File $ShowScript

            $lastWrite = $currentWrite
        }
    }

    Start-Sleep -Seconds 5
}