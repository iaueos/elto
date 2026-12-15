$ErrorActionPreference = "Stop"

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$rootDir = Resolve-Path (Join-Path $scriptDir "..")
Set-Location $rootDir

cargo build --release --workspace
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$distDir = Join-Path $rootDir "dist\elto"
$driversDir = Join-Path $distDir "drivers"
if (Test-Path $distDir) { Remove-Item -Recurse -Force $distDir }
New-Item -ItemType Directory -Force -Path $driversDir | Out-Null

$exeCandidates = @("target\release\elto.exe", "target\release\aelt.exe")
$exe = $exeCandidates | Where-Object { Test-Path $_ } | Select-Object -First 1
if (-not $exe) {
    throw "main executable not found in target\release"
}
Copy-Item $exe $distDir

Get-ChildItem "target\release" -Filter "*.dll" | Where-Object {
    ($_.Name -like "elto_*.dll" -or $_.Name -like "aelt_*.dll") -and ($_.Name -notlike "*template*")
} | ForEach-Object {
    Copy-Item $_.FullName $driversDir
}

$sharedDirs = @(
    "drivers\elto-duckdb\shared-lib",
    "drivers\aelt-duckdb\shared-lib",
    $env:DUCKDB_LIB_DIR,
    $env:SQLITE3_LIB_DIR
) | Where-Object { $_ -and (Test-Path $_) }

foreach ($dir in $sharedDirs) {
    Get-ChildItem $dir -Filter "*.dll" | ForEach-Object {
        Copy-Item $_.FullName $distDir
    }
}

Write-Host "packaged x-copy bundle at $distDir"
