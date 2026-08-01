param(
    [ValidateSet('Debug', 'Release')]
    [string]$Configuration = 'Debug'
)

$ErrorActionPreference = 'Stop'
if (-not $IsWindows) {
    throw 'This helper is for Windows functional verification only.'
}

$cargoArgs = if ($Configuration -eq 'Release') { @('--release') } else { @() }
cargo build --workspace @cargoArgs
if ($LASTEXITCODE -ne 0) { throw 'Workspace build failed.' }
cargo test --workspace @cargoArgs
if ($LASTEXITCODE -ne 0) { throw 'Workspace tests failed.' }

Write-Host 'Windows functional verification passed. Performance conclusions require Linux.'
