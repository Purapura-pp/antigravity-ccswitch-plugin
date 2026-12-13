$ErrorActionPreference = "Stop"

$SourceDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$TargetDir = Join-Path $HOME ".gemini\config\plugins\ccswitch"

$PythonCmd = (Get-Command python -ErrorAction SilentlyContinue)
if (-not $PythonCmd) {
    $PythonCmd = (Get-Command python3 -ErrorAction SilentlyContinue)
}
if (-not $PythonCmd) {
    throw "Python 3 not found in PATH. Please install Python 3.9+ first."
}
$PythonExe = $PythonCmd.Source

New-Item -ItemType Directory -Force -Path $TargetDir | Out-Null
foreach ($item in @("plugin.json", "README.md", "LICENSE", "assets", "server", "ui", "skills")) {
    $src = Join-Path $SourceDir $item
    if (Test-Path $src) {
        Copy-Item -Path $src -Destination $TargetDir -Recurse -Force
    }
}

$ServerScript = Join-Path $TargetDir "server\ccswitch_mcp.py"
$McpConfig = @{
    mcpServers = @{
        ccswitch = @{
            command = $PythonExe
            args    = @($ServerScript)
            env     = @{
                PYTHONUTF8        = "1"
                PYTHONIOENCODING  = "utf-8"
                CCSWITCH_BASE_URL = "http://127.0.0.1:15721/v1"
                NO_PROXY          = "127.0.0.1,localhost"
                no_proxy          = "127.0.0.1,localhost"
            }
        }
    }
}
$McpJsonPath = Join-Path $TargetDir "mcp_config.json"
$McpConfig | ConvertTo-Json -Depth 6 | Set-Content -Path $McpJsonPath -Encoding UTF8

Write-Host "Installed CC Switch Router plugin to: $TargetDir" -ForegroundColor Green
Write-Host "Using Python interpreter: $PythonExe"
Write-Host "Restart 'ccswitch' in Antigravity (... -> MCP Servers) to apply updates."
