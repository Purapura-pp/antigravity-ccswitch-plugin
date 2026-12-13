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
$EnvDict = New-Object 'System.Collections.Generic.Dictionary[string,string]' ([System.StringComparer]::Ordinal)
$EnvDict["PYTHONUTF8"]        = "1"
$EnvDict["PYTHONIOENCODING"]  = "utf-8"
$EnvDict["CCSWITCH_BASE_URL"] = "http://127.0.0.1:15721/v1"
$EnvDict["NO_PROXY"]          = "127.0.0.1,localhost"
$EnvDict["no_proxy"]          = "127.0.0.1,localhost"

$McpConfig = @{
    mcpServers = @{
        ccswitch = @{
            command = $PythonExe
            args    = @($ServerScript)
            env     = $EnvDict
        }
    }
}
$McpJsonPath = Join-Path $TargetDir "mcp_config.json"
$JsonContent = $McpConfig | ConvertTo-Json -Depth 6
[System.IO.File]::WriteAllText($McpJsonPath, $JsonContent + "`n", (New-Object System.Text.UTF8Encoding($false)))

Write-Host "Installed CC Switch Router plugin to: $TargetDir" -ForegroundColor Green
Write-Host "Using Python interpreter: $PythonExe"
Write-Host "Restart 'ccswitch' in Antigravity (... -> MCP Servers) to apply updates."
