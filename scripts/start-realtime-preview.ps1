# Run from a separate, configured Preview directory. Does not install or replace Core.
$ErrorActionPreference = 'Stop'
if (-not (Test-Path -LiteralPath (Join-Path $PSScriptRoot 'config.yaml') -PathType Leaf)) {
    throw 'Missing config.yaml in this Preview directory. See core-realtime-preview.md.'
}
$previous = $env:HARBOR_REALTIME_PREVIEW
Push-Location -LiteralPath $PSScriptRoot
try {
    $env:HARBOR_REALTIME_PREVIEW = '1'
    & (Join-Path $PSScriptRoot 'free-agent-gateway.exe')
    if ($LASTEXITCODE -ne 0) { throw "Harbor Core exited with status $LASTEXITCODE" }
} finally {
    $env:HARBOR_REALTIME_PREVIEW = $previous
    Pop-Location
}
