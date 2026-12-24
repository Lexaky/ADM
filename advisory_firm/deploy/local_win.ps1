<#
.SYNOPSIS
    Локальный запуск и управление проектом ADM (advisory_firm) на Windows.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action up
    powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action restart
    powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action seed
    powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action status
    powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action test
#>
param(
    [ValidateSet("up", "run", "restart", "stop", "seed", "status", "test", "down")]
    [string]$Action = "run",
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ExtraArgs
)

$ErrorActionPreference = "Stop"

$ProjectDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$ComposeFile = Join-Path $ProjectDir "docker-compose.yml"
$EnvLocal = Join-Path $ProjectDir ".env.local"
$AppScript = Join-Path $ProjectDir "service\app.py"
$LogFile = Join-Path $ProjectDir "service.log"
$ErrLogFile = Join-Path $ProjectDir "service.err.log"

if (Test-Path $EnvLocal) {
    Get-Content $EnvLocal -Encoding UTF8 | ForEach-Object {
        $line = $_.Trim()
        if ($line -and -not $line.StartsWith("#") -and $line.Contains("=")) {
            $k, $v = $line -split "=", 2
            $k = $k.Trim()
            $v = $v.Trim().Trim('"').Trim("'")
            if (-not [Environment]::GetEnvironmentVariable($k, "Process")) {
                [Environment]::SetEnvironmentVariable($k, $v, "Process")
            }
        }
    }
}

$defaults = @{
    "CH_HOST"        = "127.0.0.1"
    "CH_PORT"        = "8124"
    "PG_EXTERNAL"    = "1"
    "PG_DSN"         = "host=127.0.0.1 port=5433 dbname=service user=postgres password=advisory"
    "MINIO_ENDPOINT" = "127.0.0.1:39010"
    "MINIO_USER"     = "testadmin"
    "MINIO_PASSWORD" = "testpass123"
    "SERVICE_PORT"   = "8765"
    "PYTHONPATH"     = $ProjectDir
}
foreach ($kv in $defaults.GetEnumerator()) {
    if (-not [Environment]::GetEnvironmentVariable($kv.Key, "Process")) {
        [Environment]::SetEnvironmentVariable($kv.Key, $kv.Value, "Process")
    }
}

$Port = [int]$env:SERVICE_PORT
$BaseUrl = "http://127.0.0.1:$Port"

function Get-VenvPython {
    if ($env:VENV_PYTHON -and (Test-Path $env:VENV_PYTHON)) {
        return $env:VENV_PYTHON
    }
    $localVenv = Join-Path $ProjectDir ".venv\Scripts\python.exe"
    if (Test-Path $localVenv) {
        return $localVenv
    }
    throw "Не найден Python venv ($localVenv). Создайте его: py -3.12 -m venv advisory_firm\.venv"
}

function Stop-AdvisoryService {
    $conns = Get-NetTCPConnection -LocalAddress "127.0.0.1" -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
    foreach ($c in $conns) {
        $pidToStop = $c.OwningProcess
        if ($pidToStop -and $pidToStop -ne $PID) {
            Stop-Process -Id $pidToStop -Force -ErrorAction SilentlyContinue
            Write-Host "Остановлен процесс на порту $Port (PID $pidToStop)"
        }
    }
}

switch ($Action) {
    "up" {
        docker compose -f $ComposeFile up -d
        docker compose -f $ComposeFile ps
    }
    "down" {
        docker compose -f $ComposeFile down
    }
    "stop" {
        Stop-AdvisoryService
    }
    "run" {
        $py = Get-VenvPython
        Push-Location $ProjectDir
        try {
            & $py $AppScript
        } finally {
            Pop-Location
        }
    }
    "restart" {
        $py = Get-VenvPython
        Stop-AdvisoryService
        Start-Sleep -Milliseconds 500
        $proc = Start-Process -FilePath $py -ArgumentList "service\app.py" `
            -WorkingDirectory $ProjectDir `
            -RedirectStandardOutput $LogFile `
            -RedirectStandardError $ErrLogFile `
            -WindowStyle Hidden -PassThru
        Write-Host "Запущен service/app.py (PID $($proc.Id)), ожидание $BaseUrl/api/status..."
        $ok = $false
        for ($i = 0; $i -lt 30; $i++) {
            Start-Sleep -Milliseconds 500
            try {
                $resp = Invoke-RestMethod -Uri "$BaseUrl/api/status" -TimeoutSec 3
                $ok = $true
                Write-Host "Сервис отвечает на $BaseUrl"
                $resp | ConvertTo-Json -Depth 4
                break
            } catch {
                if ($proc.HasExited) {
                    throw "Процесс завершился с кодом $($proc.ExitCode). См. $ErrLogFile"
                }
            }
        }
        if (-not $ok) {
            throw "Сервис не ответил на $BaseUrl за 15 секунд. См. $LogFile и $ErrLogFile"
        }
    }
    "status" {
        $resp = Invoke-RestMethod -Uri "$BaseUrl/api/status" -TimeoutSec 5
        $resp | ConvertTo-Json -Depth 4
    }
    "seed" {
        $job = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/seed" `
            -ContentType "application/json" -Body '{"live": false, "day": true}' -TimeoutSec 10
        Write-Host "Запущена задача seed: $($job.id)"
        for ($i = 0; $i -lt 120; $i++) {
            Start-Sleep -Seconds 1
            $st = Invoke-RestMethod -Uri "$BaseUrl/api/job/$($job.id)" -TimeoutSec 5
            if ($st.status -ne "running") {
                $st | ConvertTo-Json -Depth 5
                if ($st.status -ne "done") {
                    throw "Seed завершился со статусом $($st.status)"
                }
                break
            }
        }
    }
    "test" {
        $py = Get-VenvPython
        Push-Location $ProjectDir
        try {
            & $py -m pytest -q @ExtraArgs
            exit $LASTEXITCODE
        } finally {
            Pop-Location
        }
    }
}
