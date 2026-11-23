# Gate 0 acceptance check (see PLAN.md). Run after `docker compose up -d`.
# PowerShell equivalent of gate0_check.sh for teammates without Git Bash/WSL.

$ErrorActionPreference = "Continue"
$failed = $false

function Check {
    param([string]$Name, [scriptblock]$Block)
    try {
        $result = & $Block
        if ($LASTEXITCODE -ne 0 -and $null -ne $LASTEXITCODE) { throw "non-zero exit" }
        Write-Host "[PASS] $Name" -ForegroundColor Green
    } catch {
        Write-Host "[FAIL] $Name" -ForegroundColor Red
        Write-Host "       $_"
        $script:failed = $true
    }
}

Write-Host "--- Gate 0: infra up ---"

Check "containers running, no restart loops" {
    $states = docker compose ps --format "{{.Name}} {{.State}}"
    if ($states -match "restarting|exited") { throw "a container is restarting or exited" }
}

Check "kafka round-trip (produce+consume a test message)" {
    $topic = "gate0-test-$(Get-Date -UFormat %s)"
    $msg = "gate0-$(Get-Date -UFormat %s)"
    docker exec -i kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 | Out-Null
    $msg | docker exec -i kafka kafka-console-producer --bootstrap-server localhost:9092 --topic $topic | Out-Null
    $out = docker exec -i kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic $topic --from-beginning --max-messages 1 --timeout-ms 10000
    docker exec -i kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic $topic 2>$null | Out-Null
    if ($out.Trim() -ne $msg) { throw "round-trip mismatch: sent '$msg' got '$out'" }
}

Check "redis ping" {
    $pong = docker exec redis redis-cli ping
    if ($pong.Trim() -ne "PONG") { throw "got '$pong'" }
}

Check "hdfs ls /" {
    docker exec namenode hdfs dfs -ls / | Out-Null
}

Check "spark master UI reachable" {
    Invoke-WebRequest -Uri "http://localhost:8080" -UseBasicParsing -TimeoutSec 5 | Out-Null
}

Write-Host "--- done ---"
if ($failed) { exit 1 } else { exit 0 }
