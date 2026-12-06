$ErrorActionPreference = "Stop"

$python = (Resolve-Path ".\.venv\Scripts\python.exe").Path
$config = "config/cluster.local.json"

$ports = @{
    n1 = 7001
    n2 = 7002
    n3 = 7003
}

$nodes = @("n1", "n2", "n3")
$rng = [System.Random]::new(42)

New-Item -ItemType Directory -Force results | Out-Null

$eventFile = "results/e3-crashes.csv"
"timestamp,node,event,pid" | Set-Content $eventFile

function Record-Event($node, $event, $processId) {
    $timestamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss.fff"
    "$timestamp,$node,$event,$processId" |
        Add-Content $eventFile

    Write-Host "$timestamp $node $event PID=$processId"
}

function Get-NodeStatus($node) {
    $code = @"
import json
from gdis.client import Client
from gdis.config import load_config
c = Client(load_config('$config'), timeout=1, max_retries=0)
print(json.dumps(c.status('$node')))
"@
    $result = & $python -c $code 2>$null
    if ($LASTEXITCODE -ne 0) {
        throw "Cannot contact $node"
    }
    return ($result | ConvertFrom-Json)
}

Start-Sleep -Seconds 5

for ($i = 1; $i -le 5; $i++) {

    # Confirm all three nodes are healthy before crashing one.
    foreach ($n in $nodes) {
        $null = Get-NodeStatus $n
    }

    $node = $nodes[$rng.Next($nodes.Count)]
    $port = $ports[$node]

    $connection = Get-NetTCPConnection `
        -LocalPort $port -State Listen |
        Select-Object -First 1

    $processId = $connection.OwningProcess

    Write-Host "`nCrash cycle $i of 5"

    Record-Event $node "CRASH" $processId
    Stop-Process -Id $processId -Force

    Start-Sleep -Seconds 5

    $process = Start-Process `
        -FilePath $python `
        -ArgumentList @(
            "-m", "gdis.node",
            "--id", $node,
            "--config", $config,
            "--state-dir", "data/raft-local/$node"
        ) `
        -WorkingDirectory (Get-Location).Path `
        -PassThru

    Record-Event $node "RESTART" $process.Id

    $recovered = $false

    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        Start-Sleep -Seconds 1

        try {
            $statuses = @(
                foreach ($n in $nodes) {
                    Get-NodeStatus $n
                }
            )

            $leaders = @(
                $statuses |
                Where-Object { $_.role -eq "leader" }
            )

            $restarted = $statuses |
                Where-Object { $_.node_id -eq $node }

            if (
                $leaders.Count -eq 1 -and
                $restarted -and
                $restarted.last_applied -ge
                    ($leaders[0].commit_index - 2)
            ) {
                $recovered = $true
                break
            }
        }
        catch {
            continue
        }
    }

    if (-not $recovered) {
        throw "$node failed to catch up. Stopping experiment."
    }

    Record-Event $node "RECOVERED" $process.Id

    Start-Sleep -Seconds 3
}

Write-Host "`nAll five crash cycles completed."