# Manage a local raftkv cluster from PowerShell (Windows).
#
#   .\scripts\cluster.ps1 start [-Nodes 3]
#   .\scripts\cluster.ps1 kill -Id 1
#   .\scripts\cluster.ps1 restart -Id 1
#   .\scripts\cluster.ps1 status
#   .\scripts\cluster.ps1 stop
#   .\scripts\cluster.ps1 clean
param(
    [Parameter(Position = 0, Mandatory = $true)]
    [ValidateSet("start", "stop", "kill", "restart", "status", "clean")]
    [string]$Command,
    [int]$Nodes = 3,
    [int]$Id = 0
)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$State = Join-Path $Root ".cluster"
$Bin = Join-Path $Root "bin"

function Get-Size {
    $f = Join-Path $State "size"
    if (Test-Path $f) { return [int](Get-Content $f) }
    return 3
}

function Get-Peers([int]$n) {
    (1..$n | ForEach-Object { "$_=127.0.0.1:$(7000 + $_)" }) -join ","
}

function Get-Servers {
    (1..(Get-Size) | ForEach-Object { "127.0.0.1:$(7000 + $_)" }) -join ","
}

function Start-RaftNode([int]$nodeId) {
    $n = Get-Size
    $log = Join-Path $State "node-$nodeId.log"
    $p = Start-Process -FilePath (Join-Path $Bin "raftkv.exe") -PassThru -WindowStyle Hidden `
        -RedirectStandardError $log -RedirectStandardOutput "$log.out" `
        -ArgumentList "--id", $nodeId, "--peers", (Get-Peers $n), "--data-dir", (Join-Path $State "data\node-$nodeId")
    Set-Content -Path (Join-Path $State "node-$nodeId.pid") -Value $p.Id
    Write-Output "started node $nodeId (pid $($p.Id), log $log)"
}

function Stop-RaftNode([int]$nodeId) {
    $pidFile = Join-Path $State "node-$nodeId.pid"
    if (Test-Path $pidFile) {
        try { Stop-Process -Id ([int](Get-Content $pidFile)) -Force -ErrorAction Stop } catch {}
        Remove-Item $pidFile
        Write-Output "killed node $nodeId"
    }
}

switch ($Command) {
    "start" {
        New-Item -ItemType Directory -Force (Join-Path $State "data") | Out-Null
        Push-Location $Root
        go build -o bin/ ./cmd/raftkv ./cmd/raftkvctl
        Pop-Location
        Set-Content -Path (Join-Path $State "size") -Value $Nodes
        1..$Nodes | ForEach-Object { Start-RaftNode $_ }
        Write-Output "servers: $(Get-Servers)"
    }
    "kill" { Stop-RaftNode $Id }
    "restart" { Start-RaftNode $Id }
    "status" { & (Join-Path $Bin "raftkvctl.exe") --servers (Get-Servers) status }
    "stop" {
        Get-ChildItem -Path $State -Filter "node-*.pid" -ErrorAction SilentlyContinue | ForEach-Object {
            try { Stop-Process -Id ([int](Get-Content $_.FullName)) -Force -ErrorAction Stop } catch {}
            Remove-Item $_.FullName
        }
        Write-Output "stopped"
    }
    "clean" {
        & $PSCommandPath stop
        if (Test-Path $State) { Remove-Item -Recurse -Force $State }
    }
}
