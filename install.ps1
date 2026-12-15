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
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)

New-Item -ItemType Directory -Force -Path $TargetDir | Out-Null
$BundleItems = @(
    "plugin.json",
    "README.md",
    "LICENSE",
    "assets",
    "server",
    "ui",
    "skills",
    "rules",
    "agents",
    "hooks"
)
foreach ($item in $BundleItems) {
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
            args    = @($ServerScript, '--data-dir=${PLUGIN_DATA}')
            env     = $EnvDict
        }
    }
}
$McpJsonPath = Join-Path $TargetDir "mcp_config.json"
$McpJsonContent = $McpConfig | ConvertTo-Json -Depth 6
[System.IO.File]::WriteAllText($McpJsonPath, $McpJsonContent + "`n", $Utf8NoBom)

$HookPython = $PythonExe
if ($HookPython -match "\s") {
    try {
        $Fso = New-Object -ComObject Scripting.FileSystemObject
        $Short = $Fso.GetFile($HookPython).ShortPath
        if ($Short -and ($Short -notmatch "\s")) {
            $HookPython = $Short
        }
    } catch {}
}

$HooksConfig = @{
    "ccswitch-hashtag-status" = @{
        PreInvocation = @(
            @{
                type    = "command"
                command = "$HookPython hooks/ccswitch_hook.py"
                timeout = 5
            }
        )
    }
}
$HooksJsonPath = Join-Path $TargetDir "hooks.json"
$HooksJsonContent = $HooksConfig | ConvertTo-Json -Depth 6
[System.IO.File]::WriteAllText($HooksJsonPath, $HooksJsonContent + "`n", $Utf8NoBom)

Write-Host "Installed CC Switch Router 5-piece plugin bundle (v1.5.0) to: $TargetDir" -ForegroundColor Green
Write-Host "Using Python interpreter: $PythonExe"
Write-Host "Restart 'ccswitch' in Antigravity (... -> MCP Servers) to apply updates."
