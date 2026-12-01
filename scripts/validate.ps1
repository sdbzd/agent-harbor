$ErrorActionPreference = 'Stop'
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) { throw 'Install stable Rust via rustup first.' }
    foreach ($step in @('check','test','build')) {
        if ($step -eq 'build') { & cargo build --release --locked }
        else { & cargo $step --locked --all-targets }
        if ($LASTEXITCODE -ne 0) { throw "cargo $step failed ($LASTEXITCODE)" }
    }
} finally { Pop-Location }
