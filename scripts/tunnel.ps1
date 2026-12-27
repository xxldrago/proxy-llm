# SSH tunnel to the proxy-llm VPS plus the local agent bridge (Windows).
#
#   powershell -ExecutionPolicy Bypass -File scripts\tunnel.ps1 install
#   powershell -ExecutionPolicy Bypass -File scripts\tunnel.ps1 uninstall
#   powershell -ExecutionPolicy Bypass -File scripts\tunnel.ps1 status
#   powershell -ExecutionPolicy Bypass -File scripts\tunnel.ps1 run
#
# Ports on this computer:
#   127.0.0.1:8081 -> VPS 127.0.0.1:8081  WebUI (open http://127.0.0.1:8081)
#   127.0.0.1:8080 -> VPS 127.0.0.1:8080  Gateway API (OpenAI / Anthropic)
#   127.0.0.1:8082                        Agent bridge for one-click configs
param([Parameter(Position = 0)][string]$Action = "install")

$ErrorActionPreference = "Stop"

$AppDir = Join-Path $env:LOCALAPPDATA "proxy-llm"
$StateDir = Join-Path $AppDir "state"
$SettingsPath = Join-Path $AppDir "settings.json"
$TaskName = "proxy-llm-tunnel"

$VpsHostName = if ($env:VPS_HOST) { $env:VPS_HOST } else { "179.198.51.38" }
$VpsUser = if ($env:VPS_USER) { $env:VPS_USER } else { "root" }
$PublicBaseUrl = if ($env:PUBLIC_BASE_URL) { $env:PUBLIC_BASE_URL } else { "https://179-198-51-38.sslip.io" }
$LocalApiPort = if ($env:LOCAL_API_PORT) { $env:LOCAL_API_PORT } else { "8080" }
$LocalWebPort = if ($env:LOCAL_WEB_PORT) { $env:LOCAL_WEB_PORT } else { "8081" }
$BridgePort = if ($env:BRIDGE_PORT) { $env:BRIDGE_PORT } else { "8082" }
$SshKey = if ($env:SSH_KEY) { $env:SSH_KEY } else { Join-Path $HOME ".ssh\proxy_llm_tunnel" }
$KnownHosts = if ($env:KNOWN_HOSTS) { $env:KNOWN_HOSTS } else { Join-Path $HOME ".ssh\known_hosts_proxy_llm" }
$ClientConfig = Join-Path $HOME ".config\proxy-llm\client.json"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path

if (Test-Path $SettingsPath) {
  try {
    $saved = Get-Content $SettingsPath -Raw | ConvertFrom-Json
    if (-not $env:VPS_HOST -and $saved.vps_host) { $VpsHostName = $saved.vps_host }
    if (-not $env:VPS_USER -and $saved.vps_user) { $VpsUser = $saved.vps_user }
    if (-not $env:SSH_KEY -and $saved.ssh_key) { $SshKey = $saved.ssh_key }
    if (-not $env:KNOWN_HOSTS -and $saved.known_hosts) { $KnownHosts = $saved.known_hosts }
    if (-not $env:LOCAL_API_PORT -and $saved.local_api_port) { $LocalApiPort = $saved.local_api_port }
    if (-not $env:LOCAL_WEB_PORT -and $saved.local_web_port) { $LocalWebPort = $saved.local_web_port }
    if (-not $env:BRIDGE_PORT -and $saved.bridge_port) { $BridgePort = $saved.bridge_port }
  } catch { }
}

function Log([string]$message) { [Console]::Error.WriteLine("[proxy-llm tunnel] $message") }

function Find-Ssh([string]$name) {
  $cmd = Get-Command "$name.exe" -ErrorAction SilentlyContinue
  if ($cmd) { return $cmd.Source }
  $fallback = Join-Path $env:WINDIR "System32\OpenSSH\$name.exe"
  if (Test-Path $fallback) { return $fallback }
  return $null
}

$Ssh = Find-Ssh "ssh"
$KeyGen = Find-Ssh "ssh-keygen"

function Require-Ssh {
  if (-not $Ssh) {
    throw "OpenSSH client not found. Install it: Add-WindowsCapability -Online -Name OpenSSH.Client~~~~0.0.1.0 (or Settings > System > Optional features > OpenSSH Client)."
  }
}

function Test-KeyAuth {
  & $Ssh -i $SshKey -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=accept-new `
    -o UserKnownHostsFile=$KnownHosts -o ConnectTimeout=10 "$VpsUser@$VpsHostName" "exit 0" 2>$null | Out-Null
  return ($LASTEXITCODE -eq 0)
}

function Ensure-Key {
  Require-Ssh
  if (-not (Test-Path $SshKey)) {
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $SshKey) | Out-Null
    if (-not $KeyGen) { throw "ssh-keygen.exe not found next to ssh.exe" }
    & $KeyGen -q -t ed25519 -N '""' -C "proxy-llm-tunnel" -f $SshKey
    Log "created SSH key $SshKey"
  }
  if (Test-KeyAuth) { return }
  Log "installing SSH public key on $VpsHostName (enter the $VpsUser password once)"
  $pub = Get-Content "$SshKey.pub" -Raw
  $remoteCmd = 'mkdir -p /root/.ssh && chmod 700 /root/.ssh && touch /root/.ssh/authorized_keys && chmod 600 /root/.ssh/authorized_keys && cat >> /root/.ssh/authorized_keys'
  $pub | & $Ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=NUL -o PreferredAuthentications=password `
    -o PubkeyAuthentication=no -o NumberOfPasswordPrompts=1 -o ConnectTimeout=15 `
    "$VpsUser@$VpsHostName" $remoteCmd
  if ($LASTEXITCODE -ne 0) { throw "could not install the SSH key" }
  if (-not (Test-KeyAuth)) { throw "SSH key authentication to $VpsUser@$VpsHostName failed" }
}

function Write-ClientConfig {
  $key = $env:API_KEY
  if (-not $key -and (Test-Path $ClientConfig)) {
    try { $key = (Get-Content $ClientConfig -Raw | ConvertFrom-Json).api_key } catch { }
  }
  if (-not $key) { throw "API_KEY is empty and no existing client.json was found; pass API_KEY=<gateway key>" }
  New-Item -ItemType Directory -Force -Path (Split-Path -Parent $ClientConfig) | Out-Null
  $base = $PublicBaseUrl.TrimEnd('/')
  $data = [ordered]@{ base_url = "$base/v1"; api_key = $key; anthropic_base_url = $base }
  $json = $data | ConvertTo-Json
  [IO.File]::WriteAllText($ClientConfig, $json, (New-Object System.Text.UTF8Encoding($false)))
}

function Install-Service {
  New-Item -ItemType Directory -Force -Path $AppDir, $StateDir | Out-Null
  Copy-Item (Join-Path $ScriptDir "tunnel.ps1") (Join-Path $AppDir "tunnel.ps1") -Force
  Copy-Item (Join-Path $ScriptDir "agent-bridge.py") (Join-Path $AppDir "agent-bridge.py") -Force
  $settings = [ordered]@{
    vps_host = $VpsHostName; vps_user = $VpsUser; ssh_key = $SshKey; known_hosts = $KnownHosts
    local_api_port = $LocalApiPort; local_web_port = $LocalWebPort; bridge_port = $BridgePort
  }
  [IO.File]::WriteAllText($SettingsPath, ($settings | ConvertTo-Json), (New-Object System.Text.UTF8Encoding($false)))
  $ps = (Get-Command "powershell.exe" -ErrorAction SilentlyContinue).Source
  if (-not $ps) { $ps = Join-Path $env:WINDIR "System32\WindowsPowerShell\v1.0\powershell.exe" }
  $runner = Join-Path $AppDir "tunnel-run.cmd"
  $cmdText = "@echo off`r`n`"$ps`" -NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File `"%~dp0tunnel.ps1`" run`r`n"
  [IO.File]::WriteAllText($runner, $cmdText, (New-Object System.Text.UTF8Encoding($false)))
  & schtasks.exe /Create /TN $TaskName /SC ONLOGON /TR "`"$runner`"" /F | Out-Null
  if ($LASTEXITCODE -ne 0) { throw "schtasks /Create failed" }
  & schtasks.exe /Run /TN $TaskName | Out-Null
  Log "scheduled task $TaskName installed (starts at logon) and started"
}

function Start-Bridge {
  if ($script:BridgeProc -and -not $script:BridgeProc.HasExited) { return }
  $python = $null
  foreach ($name in @("python", "python3", "py")) {
    $c = Get-Command $name -ErrorAction SilentlyContinue
    if ($c) { $python = $c.Source; break }
  }
  $bridge = Join-Path $AppDir "agent-bridge.py"
  if (-not $python -or -not (Test-Path $bridge)) {
    Log "python or agent-bridge.py not found; the agent bridge is not started (tunnel still works)"
    return
  }
  $env:PROXY_LLM_BRIDGE_PORT = $BridgePort
  try {
    $script:BridgeProc = Start-Process -FilePath $python -ArgumentList @("`"$bridge`"") -WindowStyle Hidden -PassThru `
      -RedirectStandardOutput (Join-Path $StateDir "bridge.log") -RedirectStandardError (Join-Path $StateDir "bridge.err.log")
    Log "agent bridge started (pid $($script:BridgeProc.Id)) on 127.0.0.1:$BridgePort"
  } catch {
    Log "could not start the agent bridge: $($_.Exception.Message)"
  }
}

function Run-Loop {
  Require-Ssh
  New-Item -ItemType Directory -Force -Path $StateDir | Out-Null
  Start-Bridge
  while ($true) {
    Log "connecting to $VpsUser@$VpsHostName"
    & $Ssh -N -T -i $SshKey -o IdentitiesOnly=yes -o BatchMode=yes -o UserKnownHostsFile=$KnownHosts `
      -o StrictHostKeyChecking=accept-new -o ExitOnForwardFailure=yes `
      -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -o ConnectTimeout=10 `
      -L "127.0.0.1:${LocalApiPort}:127.0.0.1:8080" `
      -L "127.0.0.1:${LocalWebPort}:127.0.0.1:8081" `
      "$VpsUser@$VpsHostName"
    Log "tunnel closed; reconnecting in 3s"
    Start-Bridge
    Start-Sleep -Seconds 3
  }
}

function Get-LocalStatus([string]$url) {
  try {
    $response = Invoke-WebRequest -UseBasicParsing -Uri $url -TimeoutSec 3
    return ($response.StatusCode -ge 200 -and $response.StatusCode -lt 400)
  } catch {
    if ($_.Exception.Response -and [int]$_.Exception.Response.StatusCode -ge 200 -and [int]$_.Exception.Response.StatusCode -lt 400) { return $true }
    return $false
  }
}

function Show-Status {
  $ok = 0
  if (Get-LocalStatus "http://127.0.0.1:${LocalWebPort}/") {
    Write-Output "tunnel WebUI : OK  http://127.0.0.1:${LocalWebPort}"
  } else {
    Write-Output "tunnel WebUI : DOWN"
    $ok = 1
  }
  if (Get-LocalStatus "http://127.0.0.1:${BridgePort}/health") {
    Write-Output "agent bridge : OK  http://127.0.0.1:${BridgePort}"
  } else {
    Write-Output "agent bridge : DOWN"
    $ok = 1
  }
  & schtasks.exe /Query /TN $TaskName *> $null
  if ($LASTEXITCODE -eq 0) {
    Write-Output "Task         : installed ($TaskName)"
  } else {
    Write-Output "Task         : not installed"
  }
  return $ok
}

function Stop-Processes {
  Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | Where-Object {
    ($_.Name -like "ssh*.exe" -and $_.CommandLine -like "*proxy_llm_tunnel*") -or
    ($_.Name -like "python*.exe" -and $_.CommandLine -like "*agent-bridge.py*")
  } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
}

switch ($Action) {
  "install" {
    Ensure-Key
    Write-ClientConfig
    Install-Service
    Start-Sleep -Seconds 4
    Show-Status | Out-Null
    Write-Output ""
    Write-Output "Open the WebUI: http://127.0.0.1:${LocalWebPort}"
    Write-Output "Logs: $StateDir"
  }
  "uninstall" {
    & schtasks.exe /End /TN $TaskName *> $null
    & schtasks.exe /Delete /TN $TaskName /F *> $null
    Stop-Processes
    Log "scheduled task $TaskName removed"
  }
  "status" {
    Show-Status | Out-Null
  }
  "run" {
    Run-Loop
  }
  default {
    Write-Error "usage: tunnel.ps1 {install|uninstall|status|run}"
    exit 2
  }
}
