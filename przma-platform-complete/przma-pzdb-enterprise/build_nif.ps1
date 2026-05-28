# build_nif.ps1 — Build the przma-nif-enterprise Rust NIF and install it into priv/
#
# Usage:
#   .\build_nif.ps1                # release build (default)
#   .\build_nif.ps1 -DebugBuild   # debug build (faster compile, not for production)
#   .\build_nif.ps1 -Check        # verify cargo is available without building
#
# After a successful build, the NIF DLL is placed at:
#   przma-phoenix/priv/przma_nif_enterprise.dll   (Windows)
#
# Erlang's load_nif appends the platform extension automatically, so the
# Elixir module loads from  :code.priv_dir(:przma) |> Path.join("przma_nif_enterprise").

[CmdletBinding()]
param(
    [switch]$DebugBuild,
    [switch]$Check
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ScriptDir   = Split-Path -Parent $MyInvocation.MyCommand.Path
$NifDir      = Join-Path $ScriptDir "przma-vault\przma-nif"
$PhoenixDir  = Join-Path $ScriptDir "przma-phoenix"
$PrivDir     = Join-Path $PhoenixDir "priv"

# ── Preflight checks ─────────────────────────────────────────────────────────

Write-Host "[przma-nif] Checking prerequisites..." -ForegroundColor Cyan

if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) {
    Write-Error "cargo not found. Install Rust from https://rustup.rs and ensure it is on PATH."
    exit 1
}

$cargoVersion = cargo --version
Write-Host "  cargo : $cargoVersion"

if (-not (Test-Path $NifDir)) {
    Write-Error "Rust NIF source not found at: $NifDir"
    exit 1
}

if ($Check) {
    Write-Host "[przma-nif] Check complete — cargo is available." -ForegroundColor Green
    exit 0
}

# ── Build ────────────────────────────────────────────────────────────────────

$Profile     = if ($DebugBuild) { "debug" }   else { "release" }
$CargoFlag   = if ($DebugBuild) { @() }       else { @("--release") }
$DllName     = "przma_nif_enterprise.dll"
$BuildOutput = Join-Path $NifDir "target\$Profile\$DllName"

Write-Host ""
Write-Host "[przma-nif] Building ($Profile)..." -ForegroundColor Cyan
Write-Host "  source : $NifDir"
Write-Host "  output : $BuildOutput"
Write-Host ""

Push-Location $NifDir
try {
    & cargo build @CargoFlag
    if ($LASTEXITCODE -ne 0) {
        Write-Error "cargo build failed (exit code $LASTEXITCODE)."
        exit $LASTEXITCODE
    }
} finally {
    Pop-Location
}

# ── Install ──────────────────────────────────────────────────────────────────

if (-not (Test-Path $PrivDir)) {
    New-Item -ItemType Directory -Path $PrivDir | Out-Null
    Write-Host "[przma-nif] Created priv/ directory."
}

$Dest = Join-Path $PrivDir $DllName
Copy-Item -Path $BuildOutput -Destination $Dest -Force
Write-Host ""
Write-Host "[przma-nif] Installed: $Dest" -ForegroundColor Green

# ── Summary ──────────────────────────────────────────────────────────────────

Write-Host ""
Write-Host "Build complete. Run integration tests with:" -ForegroundColor Yellow
Write-Host ""
Write-Host "  cd przma-pzdb-enterprise\przma-phoenix"
Write-Host "  # Load credentials (copy .env.test.example -> .env.test first):"
Write-Host "  Get-Content .env.test | ForEach-Object {"
Write-Host "    if (`$_ -match '^([^#=]+)=(.+)`$') {"
Write-Host "      [System.Environment]::SetEnvironmentVariable(`$Matches[1], `$Matches[2])"
Write-Host "    }"
Write-Host "  }"
Write-Host "  mix test.integration"
Write-Host ""
Write-Host "  # Or with explicit env vars (no .env.test file needed):"
Write-Host "  `$env:PRZMA_REMOTE_BASE = 's3://perkeep/przma-test-vaults'"
Write-Host "  `$env:PZDB_S3_ENDPOINT  = 'https://in-maa-1.linodeobjects.com'"
Write-Host "  `$env:AWS_DEFAULT_REGION = 'in-maa-1'"
Write-Host "  `$env:AWS_ACCESS_KEY_ID     = '<key>'"
Write-Host "  `$env:AWS_SECRET_ACCESS_KEY = '<secret>'"
Write-Host "  mix test --include integration --include s3"
